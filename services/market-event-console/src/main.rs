//! Single-purpose bounded PULL consumer. Only validated JSON reaches stdout.
use serde_json::Value;
use std::{
    fs::File,
    io::{self, Read, Write},
};
fn valid(v: &Value) -> bool {
    if v["schema_version"] != 1
        || v["instrument_id"]
            .as_str()
            .is_none_or(|s| s.parse::<market_types::InstrumentId>().is_err())
    {
        return false;
    }
    let data = &v["data"];
    match v["event"].as_str() {
        Some("trade.accepted") => {
            serde_json::from_value::<market_protocol::TradeRecord>(data.clone())
                .is_ok_and(|r| r.into_trade(65536).is_ok())
        }
        Some(name @ ("candle.received" | "candle.aggregated")) => {
            data["source"]
                == if name == "candle.received" {
                    "direct"
                } else {
                    "derived"
                }
                && data["interval"]
                    .as_str()
                    .and_then(market_types::Interval::parse)
                    .is_some()
                && matches!(data["state"].as_str(), Some("open" | "closed"))
                && data["revision"]
                    .as_u64()
                    .is_some_and(|n| (1..=market_types::MAX_REV).contains(&n))
                && data["stale"].is_boolean()
                && matches!(
                    data["coverage"].as_str(),
                    Some("complete" | "partial" | "unverified")
                )
                && ["start_ts", "end_ts", "open", "high", "low", "close"]
                    .iter()
                    .all(|k| data[*k].as_str().is_some_and(|s| s.parse::<i64>().is_ok()))
                && data["volume"]
                    .as_str()
                    .is_some_and(|s| s.parse::<i128>().is_ok_and(|n| n >= 0))
        }
        _ => false,
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut cfg: toml::Value = toml::from_str(include_str!("../../../configs/default.toml"))?;
    if let Some(path) = std::env::var_os("MARKET_CONFIG_PATH") {
        let mut s = String::new();
        File::open(path)?.take(1048577).read_to_string(&mut s)?;
        if s.len() > 1048576 {
            return Err("config too large".into());
        }
        let v: toml::Value = toml::from_str(&s)?;
        if let Some(table) = v
            .get("events")
            .and_then(|v| v.get("zeromq"))
            .and_then(|v| v.as_table())
        {
            for (k, v) in table {
                cfg["events"]["zeromq"][k] = v.clone();
            }
        }
    }
    let setting = |k: &str| {
        std::env::var(format!("MARKET__EVENTS__ZEROMQ__{}", k.to_uppercase()))
            .ok()
            .unwrap_or_else(|| {
                let v = &cfg["events"]["zeromq"][k];
                v.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v.to_string())
            })
    };
    let hwm = setting("receive_hwm").parse::<i32>()?;
    let size = setting("max_frame_bytes").parse::<i64>()?;
    if hwm <= 0 || !(1024..=16777216).contains(&size) {
        return Err("invalid receiver bounds".into());
    }
    let socket = zmq::Context::new().socket(zmq::PULL)?;
    socket.set_rcvhwm(hwm)?;
    socket.set_maxmsgsize(size)?;
    socket.connect(&setting("connect"))?;
    let mut out = io::stdout().lock();
    loop {
        let bytes = socket.recv_bytes(0)?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) if valid(&v) => {
                writeln!(out, "{v}")?;
                out.flush()?;
            }
            _ => eprintln!("invalid event frame"),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_frame_is_rejected() {
        assert!(!valid(
            &serde_json::json!({"event":"trade.accepted","schema_version":1,"instrument_id":"unknown","data":{}})
        ))
    }
}
