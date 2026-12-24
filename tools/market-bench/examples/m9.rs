//! Reproducible, bounded candle workload. One line of JSON per measured case.
use market_storage::{EngineConfig, StorageEngine, engine::candles::Scan};
use market_types::*;
use serde_json::json;
use std::time::Instant;
type Error = Box<dyn std::error::Error>;
const A: i64 = 1797465600000000000;
const INTERVALS: [&str; 9] = ["1m", "1h", "4h", "5m", "15m", "30m", "12h", "1d", "1w"];
fn id(n: usize) -> Result<InstrumentId, Error> {
    Ok(format!("019b2a1c-7f10-7000-8000-{n:012x}").parse()?)
}
fn open(path: &std::path::Path, mb: u64) -> Result<StorageEngine, Error> {
    let mut cfg = market_data_server::Config::from_toml("", [])?;
    cfg.storage.data_dir = path.to_str().ok_or("invalid path")?.to_owned();
    cfg.storage.memory_budget_mb = mb;
    cfg.storage.shutdown_timeout = "10m".to_owned().try_into()?;
    cfg.datasets.trades.buffer.max_size_mb = 1;
    cfg.datasets.trades.retention.enabled = false;
    cfg.datasets.trades.compression.enabled = false;
    cfg.datasets.trades.buffer.flush_interval = "1h".to_owned().try_into()?;
    cfg.datasets.candles.compression_delay = "0s".to_owned().try_into()?;
    Ok(StorageEngine::open_with_candles(
        EngineConfig {
            storage: cfg.storage,
            trades: cfg.datasets.trades,
            max_batch_rows: 8192,
            queue_capacity: 8,
        },
        cfg.maintenance,
        cfg.datasets.candles,
        Some(std::sync::Arc::new(|| A + 10_000_000_000)),
    )?)
}
fn register(e: &StorageEngine, n: usize, k: usize, mode: Mode) -> Result<InstrumentId, Error> {
    let id = id(n)?;
    e.register_instrument(InstrumentMetadata {
        uuid: id,
        price_scale: Scale::new(2)?,
        quantity_scale: Scale::new(0)?,
    })?;
    if k > 0 {
        e.configure_candles(
            id,
            0,
            Settings {
                mode,
                intervals: INTERVALS[..k].iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            },
        )?;
    }
    Ok(id)
}
fn scan(e: &StorageEngine, id: InstrumentId, d: &str) -> Result<Vec<Candle>, Error> {
    Ok(e.scan_candles(
        id,
        Scan {
            interval: Interval::parse(d).ok_or("interval")?,
            from: i64::MIN,
            to: i64::MAX,
            source: None,
            include_open: true,
            strict: false,
            limit: 1000,
            after: None,
            revision: None,
        },
    )?
    .rows)
}
fn run(k: usize, batch: usize, instruments: usize, late: bool) -> Result<(), Error> {
    let temp = tempfile::tempdir()?;
    let e = open(temp.path(), 1024)?;
    let ids = (0..instruments)
        .map(|i| register(&e, i, k, Mode::Derived))
        .collect::<Result<Vec<_>, _>>()?;
    let mut samples = vec![];
    let mut total = 0f64;
    let mut count = 0;
    let batches = instruments.max(8192usize.div_ceil(batch));
    for j in 0..batches {
        let rows = (0..batch)
            .map(|i| {
                let n = j * batch + i;
                let ts = A + (if late && n % 100 == 99 { n - 50 } else { n }) as i64;
                Trade::new(
                    Timestamp(ts),
                    Timestamp(A + 10_000_000_000),
                    FixedPoint(10000 + (n % 97) as i64),
                    FixedPoint(1),
                    TradeSide::Buy,
                    n.to_string(),
                    256,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let start = Instant::now();
        let accepted = e.append_trades(ids[j % instruments], &rows)?;
        let elapsed = start.elapsed();
        samples.push(elapsed.as_secs_f64() * 1e6);
        total += elapsed.as_secs_f64();
        count += accepted;
    }
    for &interval in &INTERVALS[..k] {
        let mut volume = 0i128;
        for &uid in &ids {
            volume += scan(&e, uid, interval)?
                .iter()
                .map(|c| c.volume)
                .sum::<i128>();
        }
        if volume != count as i128 {
            return Err("volume mismatch".into());
        }
    }
    samples.sort_by(f64::total_cmp);
    let pct = |p: usize| samples[(samples.len() - 1) * p / 100];
    let stats = e.stats()?;
    println!(
        "{}",
        json!({"interface":"library","intervals":k,"instruments":instruments,"batch":batch,"late":late,"trades":count,"samples":batches,"trades_s":count as f64/total,"p50_us":pct(50),"p95_us":pct(95),"p99_us":pct(99),"managed":stats.managed_memory_bytes})
    );
    e.shutdown()?;
    Ok(())
}
fn direct(n: usize) -> Result<(), Error> {
    let temp = tempfile::tempdir()?;
    let e = open(temp.path(), 4096)?;
    let uid = register(&e, 0, 1, Mode::Direct)?;
    let d = Interval::parse("1m").ok_or("interval")?;
    let start = Instant::now();
    for begin in (0..n).step_by(8192) {
        let rows = (begin..n.min(begin + 8192))
            .map(|i| {
                let start = A - (n - i) as i64 * d.0;
                Candle {
                    interval: d,
                    start,
                    end: start + d.0,
                    source: CandleSource::Direct,
                    revision: 1,
                    state: State::Closed,
                    coverage: CandleCoverage::Unverified,
                    reason: None,
                    stale: false,
                    open: 10000,
                    high: 10100,
                    low: 9900,
                    close: 9999,
                    volume: 10,
                    count: None,
                    volumes: None,
                    counts: None,
                    matrix: None,
                }
            })
            .collect();
        e.import_candles(uid, rows)?;
    }
    let seconds = start.elapsed().as_secs_f64();
    let t = Instant::now();
    e.flush()?;
    let flush = t.elapsed().as_secs_f64();
    e.shutdown()?;
    let t = Instant::now();
    let e = open(temp.path(), 4096)?;
    let restart = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let page = e.scan_candles(
        uid,
        Scan {
            interval: d,
            from: A - 1000 * d.0,
            to: A,
            source: None,
            include_open: true,
            strict: false,
            limit: 1000,
            after: None,
            revision: None,
        },
    )?;
    let read = t.elapsed().as_secs_f64();
    if page.rows.len() != n.min(1000) || page.rows.iter().any(|c| c.volume != 10) {
        return Err("read mismatch".into());
    }
    println!(
        "{}",
        json!({"interface":"library","direct":n,"import_s":seconds,"candles_s":n as f64/seconds,"flush_s":flush,"restart_s":restart,"last_1000_s":read})
    );
    e.shutdown()?;
    Ok(())
}
#[derive(Default)]
struct Count(std::sync::Arc<std::sync::atomic::AtomicUsize>);
impl market_storage::engine::candles::EventSink for Count {
    fn prepare(
        &mut self,
        _: InstrumentId,
        updates: Vec<(usize, market_storage::engine::candles::Change)>,
    ) -> market_storage::Result<Box<dyn FnOnce(usize) + Send>> {
        let n = self.0.clone();
        Ok(Box::new(move |accepted| {
            n.fetch_add(
                updates.iter().filter(|(i, _)| *i < accepted).count(),
                std::sync::atomic::Ordering::Relaxed,
            );
        }))
    }
}

fn sizes(root: &std::path::Path) -> Result<(u64, u64, u64), Error> {
    let mut total = (0, 0, 0);
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() {
            let (n, b, i) = sizes(&path)?;
            total.0 += n;
            total.1 += b;
            total.2 += i;
        } else {
            let bytes = path.metadata()?.len();
            total.0 += 1;
            total.1 += bytes;
            if path.extension().is_some_and(|x| x == "idx") {
                total.2 += bytes;
            }
        }
    }
    Ok(total)
}
fn extras() -> Result<(), Error> {
    let temp = tempfile::tempdir()?;
    let e = open(temp.path(), 1024)?;
    let uid = register(&e, 0, 0, Mode::Off)?;
    let d = Interval::parse("1m").ok_or("interval")?;
    let n = 8192i64;
    let rows = (0..n)
        .map(|i| {
            Trade::new(
                Timestamp(A - (n - i) * d.0),
                Timestamp(A),
                FixedPoint(100),
                FixedPoint(1),
                TradeSide::Buy,
                i.to_string(),
                256,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    e.append_trades(uid, &rows)?;
    e.configure_candles(
        uid,
        0,
        Settings {
            mode: Mode::Derived,
            intervals: vec!["1m".into()],
            ..Default::default()
        },
    )?;
    let start = Instant::now();
    let report = e.rebuild_candles(uid, d, A - n * d.0, A, false)?;
    let elapsed = start.elapsed().as_secs_f64();
    if report.changed != n as usize {
        return Err("rebuild mismatch".into());
    }
    e.flush()?;
    let (files, bytes, index_bytes) = sizes(temp.path())?;
    println!(
        "{}",
        json!({"rebuild_windows":n,"rebuild_s":elapsed,"candles_s":n as f64/elapsed,"files":files,"bytes":bytes,"index_bytes":index_bytes,"managed":e.stats()?.managed_memory_bytes,"needs_backfill":e.candle_stats(uid,None,None)?.needs_backfill})
    );
    e.shutdown()?;
    for capture in [false, true] {
        let temp = tempfile::tempdir()?;
        let e = open(temp.path(), 1024)?;
        let uid = register(&e, 0, 3, Mode::Derived)?;
        let count = Count::default();
        let observed = count.0.clone();
        if capture {
            e.event_sink(Box::new(count))?;
        }
        let mut elapsed = 0.;
        let mut times = vec![];
        for j in 0..32 {
            let rows = (0..256)
                .map(|i| {
                    Trade::new(
                        Timestamp(A + j * 256 + i),
                        Timestamp(A),
                        FixedPoint(100),
                        FixedPoint(1),
                        TradeSide::Buy,
                        (j * 256 + i).to_string(),
                        256,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            let start = Instant::now();
            e.append_trades(uid, &rows)?;
            elapsed += start.elapsed().as_secs_f64();
            let c = scan(&e, uid, "1m")?;
            times.push(start.elapsed().as_secs_f64() * 1e6);
            if c[0].volume != i128::from((j + 1) * 256) {
                return Err("visibility mismatch".into());
            }
        }
        times.sort_by(f64::total_cmp);
        let events = observed.load(std::sync::atomic::Ordering::Relaxed);
        if events != if capture { 32768 } else { 0 } {
            return Err("event count mismatch".into());
        }
        println!(
            "{}",
            json!({"capture":capture,"events":events,"trades_s":8192./elapsed,"to_read_p50_us":times[15],"to_read_p95_us":times[29],"to_read_p99_us":times[30]})
        );
        e.shutdown()?;
    }
    Ok(())
}
fn main() -> Result<(), Error> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.first().is_some_and(|s| s == "extras") {
        return extras();
    }
    if let [mode, n] = &args[..]
        && mode == "direct"
    {
        return direct(n.parse::<usize>()?.clamp(1, 1000000));
    }
    let instruments = args
        .first()
        .map(|v| v.parse::<usize>())
        .transpose()?
        .unwrap_or(1);
    if !matches!(instruments, 1 | 100) {
        return Err("use 1 or 100".into());
    }
    let mut skip = args
        .get(1)
        .map(|s| s.parse::<usize>())
        .transpose()?
        .unwrap_or(0);
    for batch in [1, 1000, 8192] {
        for late in [false, true] {
            for k in [0, 1, 3, 9] {
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                run(k, batch, instruments, late)?
            }
        }
    }
    Ok(())
}
