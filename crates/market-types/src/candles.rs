use serde::{Deserialize, Serialize};
pub const TYPES: [&str; 10] = [
    "unknown",
    "fill",
    "liquidation",
    "partial_liquidation",
    "assignment",
    "unwind",
    "rfq",
    "termination",
    "block",
    "other",
];
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Execution {
    pub trade_type: TradeType,
    pub sequence_id: Option<u64>,
}
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TradeType(u8, String);
impl TradeType {
    pub fn parse(label: &str) -> Option<Self> {
        let label = if label == "partial liquidation" {
            "partial_liquidation"
        } else {
            label
        };
        if label.is_empty() || label.len() > 128 {
            return None;
        }
        Some(if let Some(n) = TYPES.iter().position(|v| *v == label) {
            Self(n as u8, String::new())
        } else {
            Self(9, label.into())
        })
    }
    pub fn code(&self) -> u8 {
        self.0
    }
    pub fn raw(&self) -> &str {
        &self.1
    }
    pub fn label(&self) -> &str {
        if self.1.is_empty() {
            TYPES[self.0 as usize]
        } else {
            &self.1
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Interval(pub i64);
impl Interval {
    pub fn parse(s: &str) -> Option<Self> {
        let (n, u) = s.split_at_checked(s.len().checked_sub(1)?)?;
        if !n.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let seconds = n.parse::<i64>().ok()?.checked_mul(match u {
            "m" => 60,
            "h" => 3600,
            "d" => 86400,
            "w" => 604800,
            _ => return None,
        })?;
        matches!(
            seconds,
            60 | 300 | 900 | 1800 | 3600 | 14400 | 43200 | 86400 | 604800
        )
        .then_some(Self(seconds * 1_000_000_000))
    }
    pub fn name(self) -> String {
        for (n, u) in [(604800, "w"), (86400, "d"), (3600, "h"), (60, "m")] {
            let unit = n * 1_000_000_000i64;
            if self.0 % unit == 0 {
                return format!("{}{u}", self.0 / unit);
            }
        }
        String::new()
    }
    pub fn window(self, t: i64) -> Option<(i64, i64)> {
        if self.0 <= 0 {
            return None;
        }
        let a = if self.0 == 604800000000000 {
            345600000000000i128
        } else {
            0
        };
        let d = i128::from(self.0);
        let start = a + (i128::from(t) - a).div_euclid(d) * d;
        Some((start.try_into().ok()?, (start + d).try_into().ok()?))
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Off,
    Direct,
    Derived,
    Hybrid,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub mode: Mode,
    pub intervals: Vec<String>,
    #[serde(default = "lateness")]
    pub allowed_lateness: String,
}
fn lateness() -> String {
    "5s".into()
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            mode: Mode::Off,
            intervals: vec![],
            allowed_lateness: lateness(),
        }
    }
}
#[derive(Default, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CandleSettings {
    #[serde(flatten)]
    pub settings: Settings,
    pub revision: u64,
    pub effective_from_ns: Option<String>,
}

#[derive(Hash, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CandleSource {
    Direct,
    Derived,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CandleCoverage {
    Partial,
    #[default]
    Unverified,
    Complete,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Open,
    Closed,
}
pub const MAX_REV: u64 = (1 << 53) - 1;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cell {
    pub volume: i128,
    pub count: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candle {
    pub interval: Interval,
    pub start: i64,
    pub end: i64,
    pub source: CandleSource,
    pub revision: u64,
    pub state: State,
    pub coverage: CandleCoverage,
    pub stale: bool,
    pub reason: Option<String>,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: i128,
    pub count: Option<u64>,
    pub volumes: Option<[i128; 3]>,
    pub counts: Option<[u64; 3]>,
    pub matrix: Option<Box<[[Cell; 3]; 10]>>,
}
impl Candle {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.revision == 0 || self.revision > MAX_REV {
            return Err("NUMERIC_OVERFLOW");
        }
        if self.interval.window(self.start) != Some((self.start, self.end)) {
            return Err("MISALIGNED_WINDOW");
        }
        if self.low > self.open.min(self.close)
            || self.high < self.open.max(self.close)
            || self.volume < 0
        {
            return Err("INVALID_OHLC");
        }
        let err = "INVALID_BREAKDOWN";
        if let Some(v) = self.volumes
            && (v.iter().any(|n| *n < 0)
                || v.into_iter().try_fold(0i128, i128::checked_add) != Some(self.volume))
        {
            return Err(err);
        }
        if let Some(c) = self.counts
            && (self.count.is_none()
                || c.into_iter().try_fold(0u64, u64::checked_add) != self.count)
        {
            return Err(err);
        }
        if let Some(m) = &self.matrix {
            let mut v = [0i128; 3];
            let mut c = [0u64; 3];
            for row in m.iter() {
                for (i, x) in row.iter().enumerate() {
                    if x.volume < 0 {
                        return Err(err);
                    }
                    v[i] = v[i].checked_add(x.volume).ok_or(err)?;
                    c[i] = c[i].checked_add(x.count).ok_or(err)?;
                }
            }
            if Some(v) != self.volumes || Some(c) != self.counts {
                return Err(err);
            }
        }
        Ok(())
    }
    pub fn rank(&self) -> (bool, State, CandleCoverage, bool) {
        (
            !self.stale,
            self.state,
            self.coverage,
            (self.source == CandleSource::Derived) == (self.coverage == CandleCoverage::Complete),
        )
    }
}
