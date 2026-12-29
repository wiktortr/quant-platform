//! Shared public market data normalization. No exchange credentials.
use anyhow::{Context, Result, bail, ensure};
use market_protocol::{IngestBatch, TradeRecord};
use reqwest::blocking::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    env,
    io::{Read, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
pub mod catalog;
pub mod history;
pub mod live;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(skip)]
    stopping: Arc<AtomicBool>,
    pub spot_rest: String,
    pub derivatives_rest: String,
    pub charts: String,
    pub derivatives_ws: String,
    pub mdse_url: String,
    pub connect: String,
    pub sync_url: String,
    pub sync_bind: String,
    pub live_bind: String,
    pub catalog_seconds: u64,
    pub history_seconds: u64,
    pub policy_seconds: u64,
    pub policy_ttl_seconds: u64,
    pub lookback_seconds: i64,
    pub overlap_seconds: i64,
    pub max_page_bytes: usize,
    pub max_frame_bytes: usize,
    pub batch_rows: usize,
    pub ack_ms: i32,
    pub max_retries: usize,
    pub hwm: i32,
    pub max_pages: usize,
    pub max_active: usize,
}
impl Config {
    pub fn load() -> Result<Self> {
        let mut v: toml::Table = toml::from_str(include_str!("../../../configs/kraken.toml"))?;
        if let Ok(path) = env::var("KRAKEN_CONFIG_PATH") {
            let mut s = String::new();
            std::fs::File::open(path)?
                .take(1048577)
                .read_to_string(&mut s)?;
            ensure!(s.len() <= 1048576);
            v.extend(toml::from_str::<toml::Table>(&s)?);
        }
        for (k, x) in v.iter_mut() {
            if let Ok(txt) = env::var(format!("KRAKEN_{}", k.to_uppercase())) {
                *x = if x.is_integer() {
                    toml::Value::Integer(txt.parse()?)
                } else {
                    toml::Value::String(txt)
                };
            }
        }
        let c: Self = toml::Value::Table(v).try_into()?;
        ensure!(
            (1..=10000).contains(&c.max_active)
                && (1..=10000).contains(&c.max_pages)
                && (1..=8192).contains(&c.batch_rows)
                && (1024..=16777216).contains(&c.max_frame_bytes)
                && (1024..=67108864).contains(&c.max_page_bytes)
                && (1..=65536).contains(&c.hwm)
                && (1..=30000).contains(&c.ack_ms)
                && c.max_retries <= 10
        );
        ensure!(
            [
                c.catalog_seconds,
                c.history_seconds,
                c.policy_seconds,
                c.policy_ttl_seconds
            ]
            .iter()
            .all(|n| (1..=31536000).contains(n))
                && (1..=315360000).contains(&c.lookback_seconds)
                && (1..=31536000).contains(&c.overlap_seconds)
        );
        Ok(c)
    }
}
pub fn now() -> i64 {
    chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX)
}
pub fn db(live: bool) -> Result<postgres::Client> {
    let key = if live {
        "KRAKEN_LIVE_DATABASE_URL"
    } else {
        "KRAKEN_SYNC_DATABASE_URL"
    };
    let mut cfg = env::var(key)?
        .parse::<postgres::Config>()
        .map_err(|_| anyhow::anyhow!("invalid database configuration"))?;
    let mut db = cfg
        .connect_timeout(Duration::from_secs(3))
        .connect(postgres::NoTls)?;
    db.batch_execute("SET statement_timeout='15s'; SET lock_timeout='5s'")?;
    Ok(db)
}
#[derive(Clone, Debug)]
pub struct Instrument {
    pub id: String,
    pub market: String,
    pub ws: String,
    pub rest: String,
    pub ps: u8,
    pub qs: u8,
    pub revision: u64,
    pub policy: i64,
    pub intervals: Vec<String>,
    pub mode: String,
    pub start: Option<i64>,
}
impl Instrument {
    pub fn spot(&self) -> bool {
        self.market == "spot"
    }
    pub fn batch(&self, rows: Vec<TradeRecord>) -> IngestBatch {
        IngestBatch {
            schema_version: 1,
            operation: "ingest.trades".into(),
            batch_id: uuid::Uuid::now_v7().to_string(),
            instrument_id: self.id.clone(),
            price_scale: self.ps,
            quantity_scale: self.qs,
            settings_revision: self.revision,
            trades: rows,
        }
    }
}
pub fn selected(db: &mut postgres::Client, live: bool, max: usize) -> Result<Vec<Instrument>> {
    let rows=db.query("SELECT * FROM subscriptions WHERE CASE WHEN $1 THEN live ELSE sync END ORDER BY id LIMIT $2",&[&live,&(max as i64+1)])?;
    ensure!(rows.len() <= max, "active limit exceeded");
    rows.into_iter()
        .map(|r| {
            Ok(Instrument {
                id: r.get("id"),
                market: r.get("market"),
                ws: r.get("symbol"),
                rest: r.get("rest"),
                ps: r.get::<_, i32>("ps").try_into()?,
                qs: r.get::<_, i32>("qs").try_into()?,
                revision: r.get::<_, i64>("settings_revision").try_into()?,
                policy: r.get("revision"),
                intervals: r.get("intervals"),
                mode: r.get("mode"),
                start: r.get("history_from"),
            })
        })
        .collect()
}
pub fn text(v: &Value) -> Result<String> {
    if let Some(s) = v.as_str() {
        Ok(s.to_owned())
    } else if v.is_number() {
        Ok(v.to_string())
    } else {
        bail!("missing scalar")
    }
}
pub fn fixed(v: &Value, scale: u8) -> Result<i64> {
    let raw = text(v)?;
    ensure!(raw.len() <= 128 && scale <= 18);
    let (n, e) = match raw.split_once(['E', 'e']) {
        None => (raw.as_str(), 0),
        Some((a, e)) => (a, e.parse::<i32>()?),
    };
    ensure!((-38..=38).contains(&e));
    let (whole, frac) = n.split_once('.').unwrap_or((n, ""));
    ensure!(!whole.is_empty() && frac.bytes().all(|c| c.is_ascii_digit()));
    let i = format!("{whole}{frac}").parse::<i128>()?;
    let shift = i32::from(scale) + e - frac.len() as i32;
    let factor = 10_i128
        .checked_pow(shift.unsigned_abs())
        .context("decimal scale")?;
    Ok(if shift >= 0 {
        i.checked_mul(factor).context("decimal overflow")?
    } else {
        ensure!(i % factor == 0, "precision loss");
        i / factor
    }
    .try_into()?)
}
fn iso(v: &Value) -> Result<i64> {
    chrono::DateTime::parse_from_rfc3339(&text(v)?)?
        .timestamp_nanos_opt()
        .context("timestamp")
}
pub fn trade(i: &Instrument, v: &Value, ws: bool) -> Result<TradeRecord> {
    let (ts, p, q, side, id) = if ws {
        ensure!(v["symbol"] == i.ws);
        (
            iso(&v["timestamp"])?,
            &v["price"],
            &v["qty"],
            &v["side"],
            &v["trade_id"],
        )
    } else if i.spot() {
        (fixed(&v[2], 9)?, &v[0], &v[1], &v[3], &v[6])
    } else {
        (
            iso(&v["time"])?,
            &v["price"],
            &v["size"],
            &v["side"],
            &v["sequence_id"],
        )
    };
    let seq = text(id)?.parse::<u64>()?;
    let ts = if i.spot() {
        ts.div_euclid(1000)
            .checked_mul(1000)
            .context("time overflow")?
    } else {
        ts
    };
    let s = match side.as_str() {
        Some("b" | "buy") => "buy",
        Some("s" | "sell") => "sell",
        None | Some("unknown") => "unknown",
        _ => bail!("side"),
    };
    // Unified trade has no execution classification. Keep both paths comparable.
    let r: TradeRecord = serde_json::from_value(
        json!({"trade_id":format!("{}:{seq}",i.market),"exchange_ts":ts.to_string(),"receive_ts":now().to_string(),"price":fixed(p,i.ps)?.to_string(),"quantity":fixed(q,i.qs)?.to_string(),"side":s,"trade_type":"unknown","sequence_id":seq.to_string()}),
    )?;
    r.clone().into_trade(256)?;
    Ok(r)
}
pub fn client() -> Result<Client> {
    Ok(Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()?)
}
pub fn response(r: reqwest::blocking::Response, max: usize) -> Result<Value> {
    let mut bytes = Vec::new();
    r.error_for_status()?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= max, "oversized response");
    let v: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        v["error"].as_array().is_none_or(|a| a.is_empty()) && v["result"] != "error",
        "exchange error"
    );
    Ok(v)
}
pub fn mdse(
    c: &Config,
    h: &Client,
    method: &str,
    path: &str,
    data: Option<Value>,
) -> Result<Value> {
    let mut r = h.request(method.parse()?, format!("{}/api/v1/{path}", c.mdse_url));
    if let Ok(token) = env::var("MARKET_API_TOKEN") {
        r = r.bearer_auth(token)
    }
    if let Some(v) = data {
        r = r.json(&v)
    }
    response(r.send()?, c.max_page_bytes)
}
#[derive(Default)]
pub struct Health {
    pub ready: AtomicBool,
    pub desired: AtomicU64,
    pub active: AtomicU64,
    pub errors: AtomicU64,
    pub received: AtomicU64,
    pub retries: AtomicU64,
    pub gaps: AtomicU64,
    pub pending_gaps: AtomicU64,
    pub ack_us: AtomicU64,
    pub ws_ack_us: AtomicU64,
    pub last_ns: AtomicU64,
    pub revision: AtomicU64,
    pub blocked_spot: AtomicU64,
    pub oldest_gap_ns: AtomicU64,
    pub reconnects: AtomicU64,
}
pub fn lifecycle(c: &Config, live: bool) -> Result<(Arc<AtomicBool>, Arc<Health>)> {
    let stop = c.stopping.clone();
    for s in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        signal_hook::flag::register(s, stop.clone())?;
    }
    let listener = std::net::TcpListener::bind(if live { &c.live_bind } else { &c.sync_bind })?;
    let health = Arc::new(Health::default());
    let h = health.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let timeout = Some(Duration::from_secs(2));
            let _ = stream.set_read_timeout(timeout);
            let _ = stream.set_write_timeout(timeout);
            let mut buf = Vec::new();
            let mut b = [0; 1024];
            let (code, body) = loop {
                let Ok(n) = stream.read(&mut b) else {
                    break (400, String::new());
                };
                if n == 0 || buf.len() + n > 8192 {
                    break (400, String::new());
                }
                buf.extend_from_slice(&b[..n]);
                let Some(end) = buf.windows(4).position(|s| s == b"\r\n\r\n") else {
                    continue;
                };
                let header = String::from_utf8_lossy(&buf[..end]);
                let request = header.lines().next().unwrap_or_default();
                let get = |v: &AtomicU64| v.load(Ordering::Relaxed);
                if request.starts_with("GET /metrics ") {
                    let mut m = String::new();
                    for (k, v) in [
                        ("desired", &h.desired),
                        ("active", &h.active),
                        ("errors", &h.errors),
                        ("received", &h.received),
                        ("retries", &h.retries),
                        ("gaps", &h.gaps),
                        ("pending_gaps", &h.pending_gaps),
                        ("ack_us", &h.ack_us),
                        ("ws_ack_us", &h.ws_ack_us),
                        ("last_ns", &h.last_ns),
                        ("revision", &h.revision),
                        ("blocked_spot", &h.blocked_spot),
                        ("oldest_gap_ns", &h.oldest_gap_ns),
                        ("reconnects", &h.reconnects),
                    ] {
                        m.push_str(&format!("kraken_{k} {}\n", get(v)))
                    }
                    if live && get(&h.last_ns) > 0 {
                        m.push_str(&format!(
                            "kraken_heartbeat_age_ns {}\n",
                            now().saturating_sub(get(&h.last_ns) as i64)
                        ));
                    }
                    break (200, m);
                }
                if request.starts_with("GET /health/live ") {
                    break (200, "live".to_owned());
                }
                if request.starts_with("GET /health/ready ") {
                    break if h.ready.load(Ordering::Acquire) {
                        (200, "ready".to_owned())
                    } else {
                        (503, "degraded".to_owned())
                    };
                }
                if !live && request.starts_with("POST /internal/v1/gaps ") {
                    let size = header
                        .lines()
                        .find_map(|s| {
                            s.to_ascii_lowercase()
                                .strip_prefix("content-length:")?
                                .trim()
                                .parse::<usize>()
                                .ok()
                        })
                        .unwrap_or(4097);
                    if size > 4096 {
                        break (413, String::new());
                    }
                    if buf.len() < end + 4 + size {
                        continue;
                    }
                    let code = match serde_json::from_slice(&buf[end + 4..end + 4 + size]) {
                        Ok(v) => match catalog::report_gap(v) {
                            Ok(()) => 202,
                            Err(_) => 503,
                        },
                        Err(_) => 400,
                    };
                    break (code, String::new());
                }
                break (404, String::new());
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {code} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    Ok((stop, health))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_decimals() {
        for (s, n, v) in [
            ("1e-8", 8, 1),
            ("100.0100", 2, 10001),
            ("9223372036854775807", 0, i64::MAX),
        ] {
            assert_eq!(fixed(&serde_json::from_str(s).unwrap(), n).unwrap(), v);
        }
        for s in ["1e-9", "9223372036854775808", "1e9999", "NaN", ""] {
            assert!(fixed(&json!(s), 8).is_err());
        }
    }
    #[test]
    fn unified_trade_and_futures_history_use_same_execution() {
        let i = Instrument {
            id: "x".into(),
            market: "derivatives".into(),
            ws: "PF_XBTUSD".into(),
            rest: "PF_XBTUSD".into(),
            ps: 1,
            qs: 4,
            revision: 1,
            policy: 1,
            intervals: vec![],
            mode: "off".into(),
            start: None,
        };
        let ts = "2026-12-24T11:23:06.195410911Z";
        let ws = json!({"symbol":i.ws,"timestamp":ts,"trade_id":118916902,"price":48166,"qty":"0.005","side":"buy"});
        let rest = json!({"time":ts,"sequence_id":118916902,"trade_id":23,"price":48166,"size":"0.005","side":"buy"});
        let mut a = serde_json::to_value(trade(&i, &ws, true).unwrap()).unwrap();
        let b = serde_json::to_value(trade(&i, &rest, false).unwrap()).unwrap();
        a["receive_ts"] = b["receive_ts"].clone();
        assert_eq!(a, b);
        assert_eq!(a["quantity"], "50");
    }
}
