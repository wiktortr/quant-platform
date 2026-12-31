//! Transport-independent storage engine. Buffered acceptance is not durable.
mod active;
pub mod buffer;
mod catalog;
pub mod column;
mod compression;
mod config;
pub mod engine;
mod error;
mod execution;
mod filesystem;
mod index;
pub mod inspection;
mod maintenance;
#[allow(unsafe_code)]
mod mapped;
mod memory;
pub mod metadata;
pub mod partition;
pub mod query;
mod recovery;
mod resources;
mod retention;
mod sealing;
pub mod segment;

pub use config::*;
pub use error::{Result, StorageError};
pub use metadata::registry::{Registration, Registry, RegistrySnapshot};

pub use engine::{EngineConfig, EngineStats, StorageEngine};

pub use catalog::{CatalogPage, SegmentInfo};
