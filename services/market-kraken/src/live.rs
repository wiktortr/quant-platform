use super::*;
use market_protocol::IngestAck;
use std::collections::{BTreeMap, HashSet};
use std::time::Instant;
use tungstenite::{Message, protocol::WebSocketConfig, stream::MaybeTlsStream};
type Socket = tungstenite::WebSocket<MaybeTlsStream<std::net::TcpStream>>;
fn send(
    c: &Config,
    s: &zmq::Socket,
    h: &Health,
    i: &Instrument,
    rows: &[TradeRecord],
) -> Result<()> {
    let mut offset = 0;
    let mut cap = c.batch_rows;
    while offset < rows.len() {
        let n = cap.min(rows.len() - offset);
        let batch = i.batch(rows[offset..offset + n].to_vec());
        let data = serde_json::to_vec(&batch)?;
        if data.len() > c.max_frame_bytes {
            ensure!(cap > 1, "frame too large");
            cap = cap.div_ceil(2);
            continue;
        }
        let mut progress = false;
        for attempt in 0..=c.max_retries {
            let start = Instant::now();
            if attempt > 0 {
                h.retries.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(20 << attempt.min(6)))
            }
            if s.send(&data[..], 0).is_err() {
                continue;
            }
            let Ok(bytes) = s.recv_bytes(0) else { continue };
            let ack: IngestAck = serde_json::from_slice(&bytes)?;
            if ack.batch_id != Some(batch.batch_id.clone()) {
                continue;
            }
            ensure!(ack.matches(&batch.batch_id, n), "invalid ACK");
            h.ack_us
                .store(start.elapsed().as_micros() as u64, Ordering::Relaxed);
            if ack.processed > 0 {
                offset += ack.processed;
                progress = true;
                h.received
                    .fetch_add(ack.processed as u64, Ordering::Relaxed);
                if !ack.retryable && ack.error.is_some() {
                    bail!("partial conflict")
                }
                break;
            }
            if ack.error.is_some_and(|e| e.code == "BATCH_TOO_LARGE") && cap > 1 {
                cap = cap.div_ceil(2);
                progress = true;
                break;
            }
            ensure!(ack.retryable, "ingest rejected")
        }
        ensure!(progress, "ingest retries exhausted")
    }
    Ok(())
}
fn subscribe(ws: &mut Socket, sym: &str, on: bool) -> Result<()> {
    let mut params = json!({"asset_class":"derivatives","channel":"trade","symbol":[sym]});
    if on {
        params["snapshot"] = json!(true);
    }
    ws.send(Message::text(
        json!({"method":if on{"subscribe"}else{"unsubscribe"},"params":params}).to_string(),
    ))?;
    Ok(())
}
fn session(
    c: &Config,
    stop: &AtomicBool,
    h: &Health,
    targets: &mut BTreeMap<String, Instrument>,
) -> Result<()> {
    let s = zmq::Context::new().socket(zmq::DEALER)?;
    s.set_linger(0)?;
    s.set_immediate(true)?;
    s.set_sndhwm(c.hwm)?;
    s.set_rcvhwm(c.hwm)?;
    s.set_rcvtimeo(c.ack_ms)?;
    s.set_sndtimeo(c.ack_ms)?;
    s.set_maxmsgsize(65536)?;
    s.connect(&c.connect)?;
    let mut ws: Option<Socket> = None;
    let mut ack = HashSet::<String>::new();
    let mut removing = HashSet::new();
    let mut requested = HashSet::new();
    let mut pairs = BTreeMap::<String, Value>::new();
    let mut catalog_ack = false;
    let mut last = Instant::now();
    let mut poll = last;
    let mut heartbeat = last;
    let mut ping_sent = false;
    let mut pending = last;
    while !stop.load(Ordering::Acquire) {
        if Instant::now() >= poll {
            let res = db(true).and_then(|mut db| {
                let blocked: i64 = db
                    .query_one(
                        "SELECT count(*) FROM subscriptions WHERE spot_live_unavailable",
                        &[],
                    )?
                    .get(0);
                h.blocked_spot.store(blocked as u64, Ordering::Relaxed);
                selected(&mut db, true, c.max_active)
            });
            poll = Instant::now() + Duration::from_secs(c.policy_seconds);
            match res {
                Ok(items) => {
                    last = Instant::now();
                    h.desired.store(items.len() as u64, Ordering::Relaxed);
                    h.revision.store(
                        items.iter().map(|i| i.policy as u64).max().unwrap_or(0),
                        Ordering::Relaxed,
                    );
                    let next = items
                        .into_iter()
                        .map(|i| (i.ws.clone(), i))
                        .collect::<BTreeMap<_, _>>();
                    if !next.is_empty() && ws.is_none() {
                        let opts = WebSocketConfig::default()
                            .max_message_size(Some(c.max_page_bytes))
                            .max_frame_size(Some(c.max_page_bytes));
                        *targets = next.clone();
                        let (mut sock, _) = tungstenite::client::connect_with_config(
                            &c.derivatives_ws,
                            Some(opts),
                            0,
                        )?;
                        let tcp = match sock.get_ref() {
                            MaybeTlsStream::Rustls(x) => &x.sock,
                            MaybeTlsStream::Plain(x) => x,
                            _ => bail!("transport"),
                        };
                        tcp.set_read_timeout(Some(Duration::from_millis(250)))?;
                        tcp.set_write_timeout(Some(Duration::from_secs(3)))?;
                        sock.send(Message::text(json!({"method":"subscribe","params":{"asset_class":"derivatives","channel":"instrument"}}).to_string()))?;
                        pending = Instant::now();
                        ws = Some(sock);
                        heartbeat = Instant::now();
                    }
                    if let Some(sock) = ws.as_mut() {
                        for (sym, old) in targets.iter() {
                            if let Some(new) = next.get(sym) {
                                ensure!(old.id == new.id, "alias reassigned")
                            } else {
                                if requested.remove(sym) {
                                    subscribe(sock, sym, false)?;
                                    removing.insert(sym.clone());
                                    pending = Instant::now();
                                }
                                ack.remove(sym);
                            }
                        }
                    }
                    if next.keys().any(|sym| !targets.contains_key(sym)) {
                        // A new selection gets its own ACK deadline, even on an old socket.
                        pending = Instant::now();
                    }
                    *targets = next;
                    h.ready.store(
                        ack.len() == targets.len() && removing.is_empty(),
                        Ordering::Release,
                    );
                }
                Err(e) => {
                    h.ready.store(false, Ordering::Release);
                    h.errors.fetch_add(1, Ordering::Relaxed);
                    if targets.is_empty() || last.elapsed().as_secs() >= c.policy_ttl_seconds {
                        return Err(e);
                    }
                }
            }
        }
        h.active.store(ack.len() as u64, Ordering::Relaxed);
        if targets.is_empty() && removing.is_empty() {
            if let Some(mut sock) = ws.take() {
                let _ = sock.close(None);
            }
            pairs.clear();
            catalog_ack = false;
            std::thread::sleep(Duration::from_millis(100));
            continue;
        }
        let sock = ws.as_mut().context("missing session")?;
        ensure!(heartbeat.elapsed().as_secs() < 30, "heartbeat timeout");
        ensure!(
            ack.len() == targets.len() && removing.is_empty() || pending.elapsed().as_secs() < 15,
            "subscription timeout"
        );
        if catalog_ack {
            for (sym, i) in targets.iter() {
                if removing.contains(sym) {
                    continue;
                }
                if let Some(pair) = pairs.get(sym) {
                    ensure!(
                        pair["status"] == "online"
                            && pair["price_precision"] == i.ps
                            && pair["qty_precision"] == i.qs,
                        "Unified instrument mismatch"
                    );
                    if requested.insert(sym.clone()) {
                        subscribe(sock, sym, true)?;
                        pending = Instant::now();
                    }
                }
            }
        }
        let msg = match sock.read() {
            Ok(msg) => msg,
            Err(tungstenite::Error::Io(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if !ping_sent && heartbeat.elapsed().as_secs() >= 15 {
                    ping_sent = true;
                    sock.send(Message::Ping(Vec::new().into()))?
                }
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        let received_at = Instant::now();
        if msg.is_close() {
            bail!("closed")
        }
        if !msg.is_text() {
            sock.flush()?;
            continue;
        }
        // A protocol pong alone doesn't prove the Unified feed is healthy.
        heartbeat = received_at;
        ping_sent = false;
        h.last_ns.store(now() as u64, Ordering::Relaxed);
        let v: Value = serde_json::from_str(msg.to_text()?)?;
        if v["method"] == "subscribe" || v["method"] == "unsubscribe" {
            ensure!(v["success"] == true, "subscription rejected");
            let sym = v["result"]["symbol"]
                .as_str()
                .context("missing ACK symbol")?;
            if v["result"]["channel"] == "instrument" {
                catalog_ack = true;
                continue;
            }
            ensure!(v["result"]["channel"] == "trade", "unexpected subscription");
            if v["method"] == "unsubscribe" {
                removing.remove(sym);
            }
            if v["method"] == "subscribe" && requested.contains(sym) && targets.contains_key(sym) {
                ack.insert(sym.into());
            }
            h.ready.store(
                ack.len() == targets.len() && removing.is_empty(),
                Ordering::Release,
            );
            continue;
        }
        if v["channel"] == "instrument" {
            if v["type"] == "snapshot" {
                pairs.clear();
            }
            if let Some(list) = v["data"]["pairs"].as_array() {
                for pair in list {
                    let sym = pair["symbol"]
                        .as_str()
                        .context("missing instrument symbol")?;
                    ensure!(
                        pairs.len() < 10000 || pairs.contains_key(sym),
                        "instrument limit"
                    );
                    let item = pairs.entry(sym.into()).or_insert_with(|| json!({}));
                    for k in ["status", "price_precision", "qty_precision"] {
                        if !pair[k].is_null() {
                            item[k] = pair[k].clone();
                        }
                    }
                }
            }
            continue;
        }
        if v["channel"] != "trade" {
            continue;
        }
        let mut grouped = BTreeMap::new();
        for t in v["data"].as_array().context("trade data")? {
            let sym = t["symbol"].as_str().context("symbol")?;
            if removing.contains(sym) {
                continue;
            }
            if let Some(i) = targets.get(sym) {
                ensure!(ack.contains(sym), "unacknowledged stream");
                grouped
                    .entry(sym)
                    .or_insert_with(Vec::new)
                    .push(trade(i, t, true)?);
            }
        }
        for (sym, rows) in grouped {
            send(c, &s, h, targets.get(sym).context("policy")?, &rows)?;
            h.ws_ack_us
                .store(received_at.elapsed().as_micros() as u64, Ordering::Release);
        }
    }
    if let Some(mut sock) = ws {
        let _ = sock.close(None);
    }
    Ok(())
}
// Keep only ranges, never trades. A failed sync endpoint must not block WS reads.
type Pending = Arc<std::sync::Mutex<BTreeMap<String, (i64, i64)>>>;
fn report_ranges(c: Config, pending: Pending, stop: Arc<AtomicBool>, h: Arc<Health>, http: Client) {
    let url = format!("{}/internal/v1/gaps", c.sync_url);
    let mut backoff = 1;
    loop {
        let snapshot = match pending.lock() {
            Ok(p) => p.clone(),
            Err(_) => return,
        };
        let mut failed = false;
        for (id, (a, b)) in snapshot {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let gap = json!({"instrument_id":id,"session_id":uuid::Uuid::now_v7().to_string(),
                "from":a.to_string(),"to":b.to_string(),"reason":"disconnect"});
            let response = http
                .post(&url)
                .timeout(Duration::from_secs(2))
                .json(&gap)
                .send();
            if response.is_ok_and(|r| r.status().as_u16() == 202) {
                if let Ok(mut p) = pending.lock()
                    && p.get(&id) == Some(&(a, b))
                {
                    p.remove(&id);
                    h.pending_gaps.store(p.len() as u64, Ordering::Relaxed);
                }
            } else {
                h.retries.fetch_add(1, Ordering::Relaxed);
                failed = true;
            }
        }
        backoff = if failed { (backoff * 2).min(50) } else { 1 };
        for _ in 0..backoff {
            if stop.load(Ordering::Acquire) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

pub fn serve(c: Config) -> Result<()> {
    let (stop, h) = lifecycle(&c, true)?;
    let client = client()?;
    let pending = Pending::default();
    let worker = {
        let args = (c.clone(), pending.clone(), stop.clone(), h.clone());
        std::thread::Builder::new()
            .name("gap-reporter".into())
            .spawn(move || report_ranges(args.0, args.1, args.2, args.3, client))?
    };
    let mut delay = 1;
    while !stop.load(Ordering::Acquire) {
        let mut targets = BTreeMap::new();
        let begin = now();
        if let Err(e) = session(&c, &stop, &h, &mut targets) {
            h.ready.store(false, Ordering::Release);
            h.active.store(0, Ordering::Relaxed);
            h.errors.fetch_add(1, Ordering::Relaxed);
            h.reconnects.fetch_add(1, Ordering::Relaxed);
            eprintln!("live {e}");
            let end = now();
            for i in targets.values() {
                let a = (h.last_ns.load(Ordering::Relaxed) as i64)
                    .max(begin)
                    .saturating_sub(c.overlap_seconds * 1000000000);
                let mut p = pending
                    .lock()
                    .map_err(|_| anyhow::anyhow!("gap reporter failed"))?;
                if let Some((lo, hi)) = p.get_mut(&i.id) {
                    *lo = (*lo).min(a);
                    *hi = (*hi).max(end);
                } else if p.len() < c.max_active {
                    p.insert(i.id.clone(), (a, end));
                } else {
                    eprintln!("unreported gap {} {a} {end}", i.id);
                }
                h.pending_gaps.store(p.len() as u64, Ordering::Relaxed);
                h.gaps.fetch_add(1, Ordering::Relaxed);
            }
            if end.saturating_sub(begin) > 60000000000 {
                delay = 1
            }
            let jitter = (end.unsigned_abs() % 500) / 100;
            for _ in 0..delay * 10 + jitter {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100))
            }
            delay = (delay * 2).min(60);
        }
    }
    worker
        .join()
        .map_err(|_| anyhow::anyhow!("gap worker failed"))?;
    if let Ok(p) = pending.lock() {
        for (id, (a, b)) in p.iter() {
            eprintln!("unreported gap {id} {a} {b}");
        }
    }
    Ok(())
}
