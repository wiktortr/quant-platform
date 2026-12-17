//! Raw file primitives only: no commit, generation publication or query visibility.
mod reader;
mod writer;
pub use reader::RawColumnReader;
pub use writer::write_raw_columns;

pub const COLUMN_FILES: [&str; 7] = [
    "exchange_ts.col",
    "receive_ts.col",
    "price.col",
    "quantity.col",
    "side.col",
    "trade_id.col",
    "trade_id.offsets",
];
