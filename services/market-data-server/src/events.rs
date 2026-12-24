use crate::EventsConfig;
use market_protocol::{TradeRecord, candle_json};
use market_storage::{
    StorageError,
    engine::candles::{Change, EventSink},
};
use market_types::InstrumentId;
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
#[derive(Default)]
pub(crate) struct EventMetrics {
    bytes: Arc<AtomicUsize>,
    messages: Arc<AtomicUsize>,
    high_water: AtomicUsize,
    peak_bytes: AtomicUsize,
    accepted: [AtomicUsize; 3],
    sent: [AtomicUsize; 3],
    sent_bytes: AtomicUsize,
    retries: AtomicUsize,
    rejected: AtomicUsize,
    errors: AtomicUsize,
}
impl EventMetrics {
    pub fn render(&self) -> String {
        let mut output = String::new();
        for (name, value) in [
            ("pending", self.messages.as_ref()),
            ("pending_bytes", self.bytes.as_ref()),
            ("peak_pending", &self.high_water),
            ("peak_bytes", &self.peak_bytes),
            ("retries_total", &self.retries),
            ("errors_total", &self.errors),
            ("sent_bytes_total", &self.sent_bytes),
            ("rejected_batches_total", &self.rejected),
        ] {
            output.push_str(&format!(
                "mdse_events_{name} {}\n",
                value.load(Ordering::Relaxed)
            ));
        }
        for (i, event) in ["trade.accepted", "candle.received", "candle.aggregated"]
            .iter()
            .enumerate()
        {
            for (name, values) in [("accepted", &self.accepted), ("sent", &self.sent)] {
                output.push_str(&format!(
                    "mdse_events_{name}_total{{event=\"{event}\"}} {}\n",
                    values[i].load(Ordering::Relaxed)
                ));
            }
        }
        output
    }
}
struct Frame {
    kind: usize,
    data: Vec<u8>,
    bytes: Arc<AtomicUsize>,
    messages: Arc<AtomicUsize>,
    queued: Instant,
}
impl Drop for Frame {
    fn drop(&mut self) {
        self.bytes.fetch_sub(self.data.len(), Ordering::Release);
        self.messages.fetch_sub(1, Ordering::Release);
    }
}
pub struct Publisher {
    config: EventsConfig,
    metrics: Arc<EventMetrics>,
    sender: mpsc::SyncSender<Frame>,
    stop: mpsc::SyncSender<()>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Publisher {
    pub fn start(
        config: EventsConfig,
        metrics: Arc<EventMetrics>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let socket = zmq::Context::new().socket(zmq::PUSH)?;
        socket.set_linger(0)?;
        socket.set_sndhwm(config.send_hwm)?;
        socket.set_immediate(true)?;
        socket.set_sndtimeo((config.send_timeout.get() / 1000000).try_into()?)?;
        socket.bind(&config.bind)?;
        let (sender, rx) = mpsc::sync_channel::<Frame>(config.max_queue_messages);
        let (stop, shutdown) = mpsc::sync_channel(1);
        let timeout = Duration::from_nanos(config.shutdown_timeout.get());
        let counters = metrics.clone();
        let worker = thread::Builder::new()
            .name("mdse-events".into())
            .spawn(move || {
                let mut draining = None;
                loop {
                    if shutdown.try_recv().is_ok() {
                        draining = Some(Instant::now())
                    }
                    let frame = match rx.recv_timeout(Duration::from_millis(10)) {
                        Ok(f) => f,
                        Err(mpsc::RecvTimeoutError::Timeout) if draining.is_none() => continue,
                        _ => break,
                    };
                    loop {
                        if shutdown.try_recv().is_ok() {
                            draining = Some(Instant::now())
                        }
                        if draining.is_some_and(|t| t.elapsed() >= timeout) {
                            tracing::warn!(
                                unsent = frame.messages.load(Ordering::Acquire),
                                "event drain timeout"
                            );
                            return;
                        }
                        match socket.send(&frame.data[..], 0) {
                            Ok(()) => {
                                counters.sent[frame.kind].fetch_add(1, Ordering::Relaxed);
                                counters
                                    .sent_bytes
                                    .fetch_add(frame.data.len(), Ordering::Relaxed);
                                tracing::trace!(
                                    lag_us = frame.queued.elapsed().as_micros(),
                                    "event sent"
                                );
                                break;
                            }
                            Err(zmq::Error::EAGAIN) => {
                                counters.retries.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            Err(e) => {
                                counters.errors.fetch_add(1, Ordering::Relaxed);
                                tracing::error!(error=%e,"event send failed");
                                thread::sleep(Duration::from_millis(50))
                            }
                        }
                    }
                }
            })?;
        Ok(Self {
            config,
            metrics,
            sender,
            stop,
            worker: Some(worker),
        })
    }
}
impl Drop for Publisher {
    fn drop(&mut self) {
        let _ = self.stop.try_send(());
        if let Some(h) = self.worker.take() {
            let _ = h.join();
        }
    }
}
impl EventSink for Publisher {
    fn prepare(
        &mut self,
        id: InstrumentId,
        events: Vec<(usize, Change)>,
    ) -> market_storage::Result<Box<dyn FnOnce(usize) + Send>> {
        let metrics = self.metrics.clone();
        let big = || {
            metrics.rejected.fetch_add(1, Ordering::Relaxed);
            StorageError::Limit("event batch too large")
        };
        if events.len() > self.config.max_queue_messages {
            return Err(big());
        }
        let mut frames = vec![];
        let mut total = 0usize;
        for (i, e) in events {
            let (event, data) = match e {
                Change::Trade(t) => {
                    let mut v = json!(TradeRecord::from(&t));
                    v["sequence_id"] = json!(t.execution.sequence_id.map(|x| x.to_string()));
                    ("trade.accepted", v)
                }
                Change::Direct(c, outcome) => {
                    let mut v = candle_json(&c);
                    v["outcome"] = json!(outcome);
                    ("candle.received", v)
                }
                Change::Derived(c) => ("candle.aggregated", candle_json(&c)),
            };
            let data=serde_json::to_vec(&json!({"event":event,"schema_version":1,"instrument_id":id.to_string(),"data":data})).map_err(|_|StorageError::Unavailable)?;
            total = total.checked_add(data.len()).ok_or_else(big)?;
            if data.len() > self.config.max_frame_bytes || total > self.config.max_queue_bytes {
                return Err(big());
            }
            if metrics.messages.load(Ordering::Acquire) >= self.config.max_queue_messages
                || metrics.bytes.load(Ordering::Acquire) > self.config.max_queue_bytes - data.len()
            {
                metrics.rejected.fetch_add(1, Ordering::Relaxed);
                return Err(StorageError::Limit("event backlog"));
            }
            let bytes = metrics.bytes.fetch_add(data.len(), Ordering::Release) + data.len();
            let count = metrics.messages.fetch_add(1, Ordering::Release) + 1;
            metrics.high_water.fetch_max(count, Ordering::Relaxed);
            metrics.peak_bytes.fetch_max(bytes, Ordering::Relaxed);
            frames.push((
                i,
                Frame {
                    data,
                    kind: match event {
                        "trade.accepted" => 0,
                        "candle.received" => 1,
                        _ => 2,
                    },
                    bytes: metrics.bytes.clone(),
                    messages: metrics.messages.clone(),
                    queued: Instant::now(),
                },
            ))
        }
        let tx = self.sender.clone();
        Ok(Box::new(move |accepted| {
            for (i, f) in frames {
                if i < accepted {
                    metrics.accepted[f.kind].fetch_add(1, Ordering::Relaxed);
                    if tx.try_send(f).is_err() {
                        metrics.errors.fetch_add(1, Ordering::Relaxed);
                        tracing::error!("event worker unavailable")
                    }
                }
            }
        }))
    }
}
