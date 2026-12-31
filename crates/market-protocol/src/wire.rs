//! Version-one JSON-compatible contracts without HTTP or storage dependencies.
use market_types::{DomainError, FixedPoint, Timestamp, Trade, TradeSide};
use serde::{Deserialize, Serialize};
macro_rules! decimal {
    ($name:ident,$kind:ty) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(pub $kind);
        impl TryFrom<String> for $name {
            type Error = DomainError;
            fn try_from(s: String) -> Result<Self, Self::Error> {
                s.parse::<$kind>()
                    .map(Self)
                    .map_err(|_| DomainError::InvalidInteger)
            }
        }
        impl From<$name> for String {
            fn from(v: $name) -> Self {
                v.0.to_string()
            }
        }
    };
}
decimal!(Decimal, i64);
decimal!(Counter, u64);
fn optional_sequence<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Option<Counter>>, D::Error> {
    Option::<Counter>::deserialize(d).map(Some)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
    Unknown,
}
impl From<TradeSide> for Side {
    fn from(s: TradeSide) -> Self {
        match s {
            TradeSide::Buy => Self::Buy,
            TradeSide::Sell => Self::Sell,
            TradeSide::Unknown => Self::Unknown,
        }
    }
}
impl From<Side> for TradeSide {
    fn from(s: Side) -> Self {
        match s {
            Side::Buy => Self::Buy,
            Side::Sell => Self::Sell,
            Side::Unknown => Self::Unknown,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradeRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_type: Option<String>,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence_id: Option<Counter>,
    pub exchange_ts: Decimal,
    pub receive_ts: Decimal,
    pub price: Decimal,
    pub quantity: Decimal,
    #[serde(default = "unknown")]
    pub side: Side,
    pub trade_id: String,
}
fn unknown() -> Side {
    Side::Unknown
}
impl TradeRecord {
    pub fn into_trade(self, max_id: usize) -> Result<Trade, DomainError> {
        if self.alias.is_some() && self.trade_type.is_some() && self.trade_type != self.alias {
            return Err(DomainError::InvalidType);
        }
        let trade_type = market_types::TradeType::parse(
            self.trade_type
                .or(self.alias)
                .as_deref()
                .unwrap_or("unknown"),
        )
        .ok_or(DomainError::InvalidType)?;
        Trade::new(
            Timestamp(self.exchange_ts.0),
            Timestamp(self.receive_ts.0),
            FixedPoint(self.price.0),
            FixedPoint(self.quantity.0),
            self.side.into(),
            self.trade_id,
            max_id,
        )
        .map(|t| {
            t.with_execution(market_types::Execution {
                trade_type,
                sequence_id: self.sequence_id.map(|x| x.0),
            })
        })
    }
}
impl From<&Trade> for TradeRecord {
    fn from(t: &Trade) -> Self {
        Self {
            trade_type: Some(t.execution.trade_type.label().into()),
            alias: None,
            sequence_id: t.execution.sequence_id.map(Counter),
            exchange_ts: Decimal(t.exchange_ts().0),
            receive_ts: Decimal(t.receive_ts().0),
            price: Decimal(t.price().0),
            quantity: Decimal(t.quantity().0),
            side: t.side().into(),
            trade_id: t.trade_id().into(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteTrades {
    pub instrument_id: String,
    pub trades: Vec<TradeRecord>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteResult {
    pub accepted: usize,
    pub rejected: usize,
    pub durability: String,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectedTrade {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_type: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_sequence"
    )]
    pub sequence_id: Option<Option<Counter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_ts: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receive_ts: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side: Option<Side>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_id: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradePage {
    pub instrument_id: String,
    pub count: usize,
    pub columns: Vec<String>,
    pub trades: Vec<ProjectedTrade>,
    pub next_cursor: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Flush {
    pub instrument_id: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcceptedRange {
    pub start: usize,
    pub end: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    pub error: ApiError,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_ranges: Option<Vec<AcceptedRange>>,
}
impl ErrorResponse {
    pub fn new(code: &str, message: &str, retryable: bool) -> Self {
        Self {
            operation_id: None,
            error: ApiError {
                code: code.into(),
                message: message.into(),
                retryable,
            },
            accepted: None,
            rejected: None,
            accepted_ranges: None,
        }
    }
}
/// Never allocate or serialize a complete unbounded response before checking size.
pub fn bounded_json<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>, serde_json::Error> {
    struct Output {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for Output {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self
                .bytes
                .len()
                .checked_add(bytes.len())
                .is_none_or(|n| n > self.limit)
            {
                return Err(std::io::Error::other("JSON byte limit"));
            }
            self.bytes
                .try_reserve(bytes.len())
                .map_err(|_| std::io::Error::other("JSON allocation"))?;
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Output {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut output, value)?;
    Ok(output.bytes)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decimals_preserve_extremes_and_reject_numeric_json_and_overflow() {
        for v in [i64::MIN, 0, i64::MAX] {
            let b = serde_json::to_string(&Decimal(v)).unwrap();
            assert_eq!(serde_json::from_str::<Decimal>(&b).unwrap().0, v);
            assert!(b.starts_with('"'));
        }
        for s in ["1", "null", "\"9223372036854775808\"", "\"1e3\""] {
            assert!(serde_json::from_str::<Decimal>(s).is_err());
        }
        assert!(serde_json::from_str::<Counter>("\"-1\"").is_err());
    }
    #[test]
    fn records_validate_domains_unknown_fields_and_utf8_bytes() {
        let t = Trade::new(
            Timestamp(0),
            Timestamp(-1),
            FixedPoint(i64::MIN),
            FixedPoint(1),
            TradeSide::Unknown,
            "ą".into(),
            2,
        )
        .unwrap();
        let dto = TradeRecord::from(&t);
        assert_eq!(dto.clone().into_trade(2).unwrap(), t);
        assert!(dto.clone().into_trade(1).is_err());
        let mut bad = dto;
        bad.quantity = Decimal(0);
        assert!(bad.into_trade(2).is_err());
        assert!(serde_json::from_str::<Flush>(r#"{"unexpected":1}"#).is_err());
    }
    #[test]
    fn bounded_encoder_checks_escaped_output_and_partial_error_positions() {
        let value = "\n".repeat(10);
        let b = bounded_json(&value, 22).unwrap();
        assert_eq!(b.len(), 22);
        assert!(bounded_json(&value, 21).is_err());
        let mut e = ErrorResponse::new("PARTIAL_WRITE", "Storage operation failed", true);
        e.accepted = Some(2);
        e.rejected = Some(1);
        e.accepted_ranges = Some(vec![AcceptedRange { start: 0, end: 2 }]);
        assert_eq!(
            serde_json::from_slice::<ErrorResponse>(&bounded_json(&e, 1024).unwrap())
                .unwrap()
                .accepted_ranges
                .unwrap()[0]
                .end,
            2
        );
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestBatch {
    pub schema_version: u8,
    pub operation: String,
    pub batch_id: String,
    pub instrument_id: String,
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub settings_revision: u64,
    pub trades: Vec<TradeRecord>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestAck {
    pub schema_version: u8,
    pub batch_id: Option<String>,
    pub status: String,
    pub processed: usize,
    pub inserted: usize,
    pub duplicates: usize,
    pub retryable: bool,
    pub error: Option<ApiError>,
    pub error_index: Option<usize>,
}
impl IngestAck {
    pub fn matches(&self, id: &str, n: usize) -> bool {
        self.schema_version == 1
            && self.batch_id.as_deref() == Some(id)
            && self.inserted.checked_add(self.duplicates) == Some(self.processed)
            && match self.status.as_str() {
                "ok" => self.processed == n && self.error.is_none() && !self.retryable,
                "partial" => {
                    self.processed > 0
                        && self.processed < n
                        && self.error.is_some()
                        && self.error_index == Some(self.processed)
                }
                "rejected" => self.processed == 0 && self.error.is_some(),
                _ => false,
            }
    }
}
