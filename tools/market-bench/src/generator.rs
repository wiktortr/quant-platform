//! Deterministic workload v1; PRNG wrapping arithmetic is intentional modulo 2^64.
use market_types::{
    FixedPoint, InstrumentId, InstrumentMetadata, Scale, Timestamp, Trade, TradeSide,
};
use serde::{Deserialize, Serialize};
pub const VERSION: &str = "mdse-seeded-trades-v1";
pub const BASE: i64 = 1_800_000_000_000_000_000;
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Order {
    Ordered,
    Mixed,
    Late,
}
pub fn random(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}
#[derive(Clone, Copy)]
pub struct Generator {
    pub seed: u64,
    pub instruments: usize,
    pub order: Order,
}
impl Generator {
    pub fn instrument(&self, index: u64) -> usize {
        let value = random(self.seed ^ index);
        if self.instruments == 1 || value % 10 < 7 {
            0
        } else {
            1 + (value as usize % (self.instruments - 1))
        }
    }
    pub fn timestamp(&self, index: u64) -> Result<i64, Box<dyn std::error::Error + Send + Sync>> {
        let step = i64::try_from(index / 3)?
            .checked_mul(1_000_000)
            .ok_or("timestamp overflow")?;
        let value = random(self.seed ^ index);
        let late = match self.order {
            Order::Ordered => 0,
            Order::Mixed => {
                if value.is_multiple_of(10) {
                    (value % 5000) as i64 * 1_000_000
                } else {
                    0
                }
            }
            Order::Late => {
                if value.is_multiple_of(3) {
                    (value % 120_000) as i64 * 1_000_000
                } else {
                    0
                }
            }
        };
        BASE.checked_add(step)
            .and_then(|n| n.checked_sub(late))
            .ok_or_else(|| "timestamp overflow".into())
    }
    pub fn trade(&self, index: u64) -> Result<Trade, Box<dyn std::error::Error + Send + Sync>> {
        let value = random(self.seed ^ index);
        let ts = self.timestamp(index)?;
        let mut id = format!("v1:{index}:{}α", value % 100);
        id.extend(std::iter::repeat_n('x', (value % 49) as usize));
        Ok(Trade::new(
            Timestamp(ts),
            Timestamp(ts.checked_add(50_000).ok_or("timestamp overflow")?),
            FixedPoint(100_000_000 + (value % 64) as i64 * 100),
            FixedPoint(1 + (value % 8) as i64),
            match value % 3 {
                0 => TradeSide::Buy,
                1 => TradeSide::Sell,
                _ => TradeSide::Unknown,
            },
            id,
            256,
        )?)
    }
    pub fn metadata(
        &self,
    ) -> Result<Vec<InstrumentMetadata>, Box<dyn std::error::Error + Send + Sync>> {
        (0..self.instruments)
            .map(|i| {
                Ok(InstrumentMetadata {
                    uuid: format!("019b2a1c-7f10-7000-8000-{:012x}", i + 1)
                        .parse::<InstrumentId>()?,
                    price_scale: Scale::new(8)?,
                    quantity_scale: Scale::new(6)?,
                })
            })
            .collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn seeded_rows_are_reproducible_varied_and_lossless() {
        let g = Generator {
            seed: 42,
            instruments: 10,
            order: Order::Mixed,
        };
        let a = g.trade(123).unwrap();
        assert_eq!(a, g.trade(123).unwrap());
        assert_ne!(a, g.trade(124).unwrap());
        let mut counts = [0; 10];
        let mut ids = std::collections::BTreeSet::new();
        for i in 0..10_000 {
            counts[g.instrument(i)] += 1;
            ids.insert(g.trade(i).unwrap().trade_id().len());
        }
        assert!(counts[0] > 6500 && counts[0] < 7500);
        assert!(counts.iter().all(|n| *n > 0));
        assert!(ids.len() > 40);
        assert_eq!(g.metadata().unwrap().len(), 10);
    }
    #[test]
    fn ordered_duplicates_and_late_data_have_exact_expected_semantics() {
        let g = Generator {
            seed: 7,
            instruments: 1,
            order: Order::Ordered,
        };
        assert_eq!(g.timestamp(0).unwrap(), g.timestamp(2).unwrap());
        for i in 1..100 {
            assert!(g.timestamp(i).unwrap() >= g.timestamp(i - 1).unwrap());
        }
        let late = Generator {
            order: Order::Late,
            ..g
        };
        assert!((1..1000).any(|i| late.timestamp(i).unwrap() < late.timestamp(i - 1).unwrap()));
        assert!(g.timestamp(u64::MAX).is_err());
    }
}
