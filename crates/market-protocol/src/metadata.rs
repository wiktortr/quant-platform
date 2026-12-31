//! Catalog read models. A listing represents one offer on one provider feed.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPage<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogHit {
    pub listing_id: String,
    pub instrument_id: String,
    pub symbol: String,
    pub name: String,
    pub provider: String,
    pub feed: String,
    pub exchange: Option<String>,
    pub instrument_type: String,
    pub asset_class: String,
    pub is_tradable: bool,
    pub is_active: bool,
    pub aliases: Vec<String>,
    pub identifiers: Vec<String>,
}
