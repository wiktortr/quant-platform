use market_types::{DomainError, InstrumentId};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid persisted TOML: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("metadata encoding failed: {0}")]
    Encode(#[from] toml::ser::Error),
    #[error(transparent)]
    Domain(#[from] DomainError),
    #[error("storage directory is already owned by another writer")]
    Locked,
    #[error("layout is incompatible; migration required")]
    LayoutMismatch,
    #[error("instrument {0} has different immutable scales")]
    MetadataConflict(InstrumentId),
    #[error("instrument {0} is not registered")]
    UnknownInstrument(InstrumentId),
    #[error("malformed storage: {0}")]
    Corrupt(&'static str),
    #[error("invalid storage argument: {0}")]
    Invalid(&'static str),
    #[error("storage limit exceeded: {0}")]
    Limit(&'static str),
    #[error("storage arithmetic overflow")]
    Overflow,
    #[error("trade is older than the retention cutoff")]
    OutsideRetention,
    #[error("invalid query cursor")]
    InvalidCursor,
    #[error("query visibility revision changed; restart pagination")]
    CursorStale,
    #[error("engine unavailable; inspect failure or reopen for recovery")]
    Unavailable,
    #[error("engine is shutting down")]
    ShuttingDown,
    #[error("batch partially accepted: input prefix [0, {accepted}); {source}")]
    PartialWrite {
        accepted: usize,
        source: Box<StorageError>,
    },
    #[error("storage configuration: {0}")]
    Config(#[from] crate::ConfigError),
    #[error("bounded allocation failed")]
    Allocation,
}
