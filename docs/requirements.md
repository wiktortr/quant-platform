# Market Data Storage Engine — Requirements v2.0

## 1. Normative language

MUST: mandatory acceptance requirement.
SHOULD: preferred approach; deviations require documentation.
MAY: optional functionality.

This specification supersedes v1.0.
Configuration defaults and performance goals are initial assumptions,
not measured results.

## 2. Project objectives

MDSE must provide fast and predictable trade ingestion, disk storage
and selective time-range queries, with low CPU, RAM and disk overhead.

The storage library must be usable independently of the server.

The engine is a specialized time-series store, not a general-purpose
SQL database.

## 3. Scope

### In scope

- Instrument registration and local metadata.
- Batch writes and time-range reads.
- Columnar memory buffers.
- Independent physical column files.
- Configurable time partitions and segment rotation.
- Active and sealed segments.
- External time, integrity and compression indexes.
- Ordered query results and column projection.
- Local catalog reconstructed on startup.
- Read-only mmap for immutable files.
- Deferred Zstd compression.
- Configurable retention.
- Segment inspection API.
- Error handling and basic crash recovery without WAL.
- Observability and graceful shutdown.
- TOML and environment configuration.
- Docker and continuous integration.
- Tests, benchmarks, OpenAPI and technical documentation.

### Out of scope

- PostgreSQL and external metadata stores.
- WAL and transactional durability.
- Sharding, replication and multi-node operation.
- Automatic failover and distributed queries.
- Kraken or other exchange integration.
- Ingestion and synchronization services.
- Deduplication of retransmitted trades.
- Trading strategies and order execution.
- Order book, tickers and other datasets.
- OHLCV aggregation and technical indicators.
- SQL, DSL, Python SDK and Angular UI.
- ZeroMQ implementation.
- In-place maintenance of historical segments.
- Compaction of multiple logical segments.
- Runtime partition-layout migration.

## 4. Functional requirements

| ID | Requirement |
|---|---|
| FR-001 | Register and validate UUID v7 instruments. |
| FR-002 | Persist uuid, price_scale and quantity_scale in metadata.toml. |
| FR-003 | Prevent changes to an existing instrument's scales. |
| FR-004 | Accept batch writes for registered instruments. |
| FR-005 | Use bounded columnar buffers. |
| FR-006 | Partition by exchange_ts in UTC. |
| FR-007 | Support late and out-of-order trades. |
| FR-008 | Rotate segments by configurable time, size or row limits. |
| FR-009 | Store columns in independent binary files. |
| FR-010 | Keep UUIDs and indexes out of column payloads. |
| FR-011 | Publish only complete row prefixes using committed_rows. |
| FR-012 | Seal segments and make sealed files immutable. |
| FR-013 | Provide time-range queries over RAM, raw and compressed data. |
| FR-014 | Support projection of selected columns. |
| FR-015 | Return deterministic chronological results. |
| FR-016 | Prune partitions, segments and blocks using external indexes. |
| FR-017 | Reconstruct the local catalog without external databases. |
| FR-018 | Detect malformed and incomplete files. |
| FR-019 | Compress sealed segments in background workers. |
| FR-020 | Publish new generations through atomic CURRENT replacement. |
| FR-021 | Keep old generations available to existing readers. |
| FR-022 | Apply retention without deleting non-expired records. |
| FR-023 | Reject writes outside the configured retention window. |
| FR-024 | Expose REST write and query operations. |
| FR-025 | Expose instrument, partition and segment inspection. |
| FR-026 | Expose health checks, metrics and storage statistics. |
| FR-027 | Implement manual flush and graceful shutdown. |
| FR-028 | Load validated TOML and environment configuration. |
| FR-029 | Support bounded requests, responses and pagination. |
| FR-030 | Report partial batch acceptance explicitly. |

## 5. Domain model

InstrumentId is a validated UUID v7 supplied by the caller.
The engine must not generate instrument identifiers.

InstrumentMetadata contains exactly the required domain fields:

- uuid: UUID v7
- price_scale: unsigned integer
- quantity_scale: unsigned integer

The metadata file may contain a metadata format version.

No exchange name, symbol, tick size, asset class or contract
multiplier is required or managed by the engine.

### Trade fields

| Field | Type | Meaning |
|---|---|---|
| exchange_ts | i64 | Unix nanoseconds, UTC |
| receive_ts | i64 | Unix nanoseconds, UTC |
| price | i64 | Fixed-point price |
| quantity | i64 | Fixed-point quantity |
| side | u8 | 0 = buy, 1 = sell, 2 = unknown |
| trade_id | UTF-8 bytes | Original source trade identifier |

Instrument UUID is passed once per batch, not per trade.

Trade IDs must preserve the original source identifier without
lossy conversion. Default maximum: 256 UTF-8 bytes. Empty IDs are
rejected. Neither UUID trade IDs nor numeric exchange IDs are assumed.

Trade ID uniqueness is not enforced in MVP.

### Fixed-point representation

    decimal_value = raw_i64 / 10^scale

Scales must be between 0 and 18 inclusive.

Scale values are immutable after registration.
Input normalization is the responsibility of the external client.

Prices are signed to allow future markets with negative prices.
Trade quantity must be strictly positive.

The API transmits signed 64-bit values as decimal strings.

The engine does not infer economic validity from exchange-specific
instrument properties.

## 6. Write guarantees

A successful buffered write means the engine accepted the indicated
records into its managed write path.

It does not mean that those records survived a process or power failure.

Without WAL:
- Unflushed records may be lost.
- Unsynchronized disk records may be lost.
- Retried requests may create duplicates.
- No exactly-once delivery is guaranteed.
- Batch writes are not distributed or database transactions.

The engine must nevertheless prevent malformed column alignment and
must not silently return incomplete rows.

committed_rows is a visibility boundary, not a transaction log.

## 7. Query requirements

Queries use an instrument UUID and a half-open range [from, to).

Results must include accepted buffered records at the query's
visibility snapshot, plus committed disk rows.

Data must be returned in increasing exchange_ts order.

Ties are resolved deterministically within a snapshot using logical
segment ID and row ordinal. Buffered rows receive their logical
segment identity and ordinal before becoming visible.

Late data in overlapping segments must be included.

The same accepted row must not appear twice solely because of flush,
sealing, compression or catalog publication.

Retransmitted trades are a different case and may appear twice.

Queries must support limits, bounded pagination and column projection.

## 8. Non-functional requirements

- Bounded memory and queue usage.
- No unbounded allocations from file metadata or API input.
- Multiple concurrent readers and controlled single-writer ownership.
- No global lock held during slow disk I/O or compression.
- No filesystem scan for every inspection request.
- No decompression solely to calculate recorded segment statistics.
- Explicit error propagation for I/O and malformed data.
- Checked arithmetic for sizes, timestamps and offsets.
- No blocking filesystem operations on async network workers.
- Versioned file layout, binary format and API.
- Structured logs and metrics without instrument UUID labels by default.
- Linux on a local filesystem is the initial supported deployment.
- No concurrent second process may write to the same data directory.
- Protect administrative API operations from unauthorized access.

## 9. Required deliverables

- Compilable Rust Cargo Workspace.
- Storage library and REST server.
- Shared types, protocol and client crates.
- Configuration samples and environment variable documentation.
- Multi-stage Dockerfile and Docker Compose.
- Unit, integration, recovery and property-based tests.
- Reproducible write, read and compression benchmarks.
- Actual measurement report.
- OpenAPI specification.
- README with verified build and runtime instructions.
- Technical documentation and ADRs.

Acceptance is defined in docs/roadmap.md and docs/testing.md.
