//! Validated, transport-independent trade domain. No identifiers are generated.
mod candles;
pub use candles::*;
use std::{fmt, str::FromStr};
use thiserror::Error;
use uuid::{Uuid, Variant};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DomainError {
    #[error("instrument ID must be a canonical lowercase RFC UUID v7")]
    InvalidInstrumentId,
    #[error("scale must be between 0 and 18")]
    InvalidScale,
    #[error("quantity must be strictly positive")]
    InvalidQuantity,
    #[error("trade ID must contain 1..={max_bytes} UTF-8 bytes")]
    InvalidTradeId { max_bytes: usize },
    #[error("side must be 0 (buy), 1 (sell), or 2 (unknown)")]
    InvalidSide,
    #[error("invalid signed 64-bit decimal value")]
    InvalidInteger,
    #[error("invalid trade type")]
    InvalidType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstrumentId(Uuid);
impl FromStr for InstrumentId {
    type Err = DomainError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let uuid = Uuid::parse_str(value).map_err(|_| DomainError::InvalidInstrumentId)?;
        if uuid.get_version_num() != 7
            || uuid.get_variant() != Variant::RFC4122
            || uuid.hyphenated().to_string() != value
        {
            return Err(DomainError::InvalidInstrumentId);
        }
        Ok(Self(uuid))
    }
}
impl fmt::Display for InstrumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scale(u8);
impl Scale {
    pub fn new(value: u8) -> Result<Self, DomainError> {
        if value > 18 {
            return Err(DomainError::InvalidScale);
        }
        Ok(Self(value))
    }
    pub fn get(self) -> u8 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstrumentMetadata {
    pub uuid: InstrumentId,
    pub price_scale: Scale,
    pub quantity_scale: Scale,
}

/// Unix nanoseconds; negative values and the complete i64 range are supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp(pub i64);
/// Raw fixed-point value. Its scale belongs to instrument metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedPoint(pub i64);
macro_rules! decimal_parse {
    ($kind:ident) => {
        impl FromStr for $kind {
            type Err = DomainError;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                value
                    .parse::<i64>()
                    .map(Self)
                    .map_err(|_| DomainError::InvalidInteger)
            }
        }
    };
}
decimal_parse!(Timestamp);
decimal_parse!(FixedPoint);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TradeSide {
    Buy = 0,
    Sell = 1,
    Unknown = 2,
}
impl TryFrom<u8> for TradeSide {
    type Error = DomainError;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Buy),
            1 => Ok(Self::Sell),
            2 => Ok(Self::Unknown),
            _ => Err(DomainError::InvalidSide),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trade {
    exchange_ts: Timestamp,
    receive_ts: Timestamp,
    price: FixedPoint,
    quantity: FixedPoint,
    side: TradeSide,
    trade_id: String,
    pub execution: Execution,
}
impl Trade {
    pub fn new(
        exchange_ts: Timestamp,
        receive_ts: Timestamp,
        price: FixedPoint,
        quantity: FixedPoint,
        side: TradeSide,
        trade_id: String,
        max_id_bytes: usize,
    ) -> Result<Self, DomainError> {
        if quantity.0 <= 0 {
            return Err(DomainError::InvalidQuantity);
        }
        if trade_id.is_empty() || trade_id.len() > max_id_bytes {
            return Err(DomainError::InvalidTradeId {
                max_bytes: max_id_bytes,
            });
        }
        Ok(Self {
            exchange_ts,
            receive_ts,
            price,
            quantity,
            side,
            trade_id,
            execution: Execution::default(),
        })
    }
    pub fn with_execution(mut self, e: Execution) -> Self {
        self.execution = e;
        self
    }
    pub fn exchange_ts(&self) -> Timestamp {
        self.exchange_ts
    }
    pub fn receive_ts(&self) -> Timestamp {
        self.receive_ts
    }
    pub fn price(&self) -> FixedPoint {
        self.price
    }
    pub fn quantity(&self) -> FixedPoint {
        self.quantity
    }
    pub fn side(&self) -> TradeSide {
        self.side
    }
    pub fn trade_id(&self) -> &str {
        &self.trade_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uuid_version_variant_and_canonical_form() {
        let valid = "019b2a1c-7f10-7000-8000-123456789abc";
        assert_eq!(valid.parse::<InstrumentId>().unwrap().to_string(), valid);
        for bad in [
            "",
            "../data",
            "019b2a1c7f1070008000123456789abc",
            "019B2A1C-7F10-7000-8000-123456789ABC",
            "019b2a1c-7f10-4000-8000-123456789abc",
            "019b2a1c-7f10-7000-0000-123456789abc",
        ] {
            assert!(bad.parse::<InstrumentId>().is_err(), "{bad}");
        }
    }
    #[test]
    fn exact_integer_bounds_and_scales() {
        for value in [i64::MIN, -1, 0, i64::MAX] {
            assert_eq!(value.to_string().parse::<FixedPoint>().unwrap().0, value);
            assert_eq!(value.to_string().parse::<Timestamp>().unwrap().0, value);
        }
        for bad in ["9223372036854775808", "-9223372036854775809", "1.0", " 1"] {
            assert!(bad.parse::<Timestamp>().is_err());
        }
        for value in 0..=18 {
            assert_eq!(Scale::new(value).unwrap().get(), value);
        }
        assert!(Scale::new(19).is_err());
        assert!(Scale::new(255).is_err());
    }
    #[test]
    fn trade_validation_preserves_source_data() {
        let make = |q, id: &str, max| {
            Trade::new(
                Timestamp(-1),
                Timestamp(i64::MAX),
                FixedPoint(i64::MIN),
                FixedPoint(q),
                TradeSide::Unknown,
                id.into(),
                max,
            )
        };
        let trade = make(1, "ą", 2).unwrap();
        assert_eq!(trade.trade_id(), "ą");
        assert_eq!(trade.price(), FixedPoint(i64::MIN));
        assert!(make(0, "x", 256).is_err());
        assert!(make(-1, "x", 256).is_err());
        assert!(make(1, "", 256).is_err());
        assert!(make(1, "ą", 1).is_err());
        for side in 0..=2 {
            assert_eq!(TradeSide::try_from(side).unwrap() as u8, side);
        }
        assert!(TradeSide::try_from(3).is_err());
    }
}
