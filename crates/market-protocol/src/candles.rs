use crate::{Counter, Decimal};
use market_types::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CandleBatch {
    pub instrument_id: String,
    pub interval: String,
    pub candles: Vec<DirectInput>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DirectInput {
    pub start_ts: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: String,
    pub revision: u64,
    pub state: State,
    #[serde(default)]
    pub coverage: CandleCoverage,
    pub correction_reason: Option<String>,
    pub trade_count: Option<Counter>,
    pub buy_volume: Option<String>,
    pub sell_volume: Option<String>,
    pub unknown_volume: Option<String>,
    pub buy_count: Option<Counter>,
    pub sell_count: Option<Counter>,
    pub unknown_count: Option<Counter>,
    pub by_type: Option<BTreeMap<String, TypeInput>>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TypeInput {
    pub volume: String,
    pub trade_count: Counter,
    pub buy_volume: String,
    pub sell_volume: String,
    pub unknown_volume: String,
    pub buy_count: Counter,
    pub sell_count: Counter,
    pub unknown_count: Counter,
}
fn vol(s: &str) -> Result<i128, &'static str> {
    s.parse::<i128>()
        .map_err(|_| "NUMERIC_OVERFLOW")
        .and_then(|v| {
            if v >= 0 {
                Ok(v)
            } else {
                Err("INVALID_BREAKDOWN")
            }
        })
}
impl DirectInput {
    pub fn candle(self, d: Interval) -> Result<Candle, &'static str> {
        let err = "INVALID_BREAKDOWN";
        let volume = vol(&self.volume)?;
        let volumes = match (self.buy_volume, self.sell_volume, self.unknown_volume) {
            (None, None, None) => None,
            (Some(x), Some(y), z) => {
                let a = vol(&x)?;
                let b = vol(&y)?;
                let rest = volume
                    .checked_sub(a)
                    .and_then(|n| n.checked_sub(b))
                    .ok_or(err)?;
                Some([a, b, z.as_deref().map(vol).transpose()?.unwrap_or(rest)])
            }
            _ => return Err(err),
        };
        let count = self.trade_count.map(|n| n.0);
        let counts = match (self.buy_count, self.sell_count, self.unknown_count) {
            (None, None, None) => None,
            (Some(x), Some(y), z) => {
                let rest = count
                    .and_then(|n| n.checked_sub(x.0))
                    .and_then(|n| n.checked_sub(y.0))
                    .ok_or(err)?;
                Some([x.0, y.0, z.map_or(rest, |n| n.0)])
            }
            _ => return Err(err),
        };
        let matrix = if let Some(map) = self.by_type {
            let mut m = Box::new([[Cell::default(); 3]; 10]);
            for (k, t) in map {
                let j = TYPES.iter().position(|v| *v == k).ok_or(err)?;
                m[j] = [
                    Cell {
                        volume: vol(&t.buy_volume)?,
                        count: t.buy_count.0,
                    },
                    Cell {
                        volume: vol(&t.sell_volume)?,
                        count: t.sell_count.0,
                    },
                    Cell {
                        volume: vol(&t.unknown_volume)?,
                        count: t.unknown_count.0,
                    },
                ];
                if m[j].iter().try_fold(0i128, |a, x| a.checked_add(x.volume))
                    != Some(vol(&t.volume)?)
                    || m[j].iter().try_fold(0u64, |a, x| a.checked_add(x.count))
                        != Some(t.trade_count.0)
                {
                    return Err(err);
                }
            }
            Some(m)
        } else {
            None
        };
        let start = self.start_ts.0;
        let c = Candle {
            interval: d,
            start,
            end: start.checked_add(d.0).ok_or("NUMERIC_OVERFLOW")?,
            source: CandleSource::Direct,
            state: self.state,
            coverage: self.coverage,
            revision: self.revision,
            open: self.open.0,
            high: self.high.0,
            low: self.low.0,
            close: self.close.0,
            volume,
            count,
            volumes,
            counts,
            matrix,
            reason: self.correction_reason,
            stale: false,
        };
        c.validate()?;
        Ok(c)
    }
}
pub fn candle_json(c: &Candle) -> Value {
    let mut out = json!({"interval":c.interval.name(),"start_ts":c.start.to_string(),"end_ts":c.end.to_string(),"source":c.source,"state":c.state,"revision":c.revision,"coverage":c.coverage,"stale":c.stale,"open":c.open.to_string(),"high":c.high.to_string(),"low":c.low.to_string(),"close":c.close.to_string(),"volume":c.volume.to_string(),"trade_count":c.count.map(|n|n.to_string()),"delta_volume":c.volumes.map(|v|(v[0]-v[1]).to_string()),"by_type":null});
    if let Some(reason) = &c.reason {
        out["reason"] = json!(reason)
    }
    for (i, s) in ["buy", "sell", "unknown"].iter().enumerate() {
        out[format!("{s}_volume")] = json!(c.volumes.map(|v| v[i].to_string()));
        out[format!("{s}_count")] = json!(c.counts.map(|v| v[i].to_string()));
    }
    if let Some(m) = &c.matrix {
        let mut by = json!({});
        for (kind, row) in TYPES.iter().zip(m.iter()) {
            if row.iter().all(|x| *x == Cell::default()) {
                continue;
            }
            let mut v = json!({"volume":row.iter().map(|x|x.volume).sum::<i128>().to_string(),"trade_count":row.iter().map(|x|x.count).sum::<u64>().to_string()});
            for (s, x) in ["buy", "sell", "unknown"].into_iter().zip(row) {
                v[format!("{s}_volume")] = json!(x.volume.to_string());
                v[format!("{s}_count")] = json!(x.count.to_string());
            }
            by[*kind] = v
        }
        out["by_type"] = by;
    }
    out
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rebuild {
    pub interval: String,
    pub from: Decimal,
    pub to: Decimal,
    #[serde(default)]
    pub dry_run: bool,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclareCoverage {
    pub from: Decimal,
    pub to: Decimal,
    pub status: CandleCoverage,
    pub evidence_id: String,
    pub input_revision: Counter,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct InstrumentDetails {
    pub uuid: String,
    pub price_scale: u8,
    pub quantity_scale: u8,
    #[serde(default)]
    pub candles: CandleSettings,
}
