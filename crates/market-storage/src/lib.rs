//! Transport-independent storage primitives. M2 does not publish trade writes.
pub mod buffer;
pub mod column;
mod config;
mod error;
mod filesystem;
pub mod metadata;
pub mod partition;
pub mod segment;

pub use config::*;
pub use error::{Result, StorageError};
pub use metadata::registry::{Registration, Registry};
