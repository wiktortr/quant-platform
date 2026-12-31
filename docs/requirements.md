# Market Data Storage Engine — Requirements v3 over v2.0

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

## 1. Normative language

MUST: mandatory acceptance requirement.
SHOULD: preferred approach; deviations require documentation.
MAY: optional functionality.

FR-001–FR-030 describe the implemented v2 baseline. M9 adds C01–C11 below.
Configuration defaults and performance goals are initial assumptions,
not measured results.

## 2. Project objectives

MDSE must provide fast and predictable trade ingestion, disk storage
and selective time-range queries, with low CPU, RAM and disk overhead.

The storage library must be usable independently of the server.

The engine is a specialized time-series store, not a general-purpose
SQL database.

## 3. Scope

[ADR 0016](decisions/0016-m9-time-candles.md) assumes a fresh first deployment
and updated instrument metadata clients. M9 retains existing access controls.
Format migration, additional authorization and periodic provider fetching are
outside M9. The engine accepts corrections through REST.

### M9 incremental scope

[Requirements C01–C11](candles-v3/requirements.md) and their matching
[acceptance tests](candles-v3/acceptance.md) extend the baseline. A registered
UUID can import trade-price OHLCV without trades, aggregate accepted executions
in real time for each configured interval, or do both independently. Historical
reads survive disabling production. The [aggregation contract](candles-v3/aggregation.md)
defines deterministic windows, side × execution type statistics, corrections,
coverage and selection of one complete record per key. A selected record may
have partial or unverified coverage. See [M9](milestones/m9.md) for delivery order.

C11 requires [ZeroMQ events](candles-v3/events.md) for each accepted trade,
direct candle and derived update, including open and closed candles. Deliver
a separate console receiver in the workspace and Compose.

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

### M10 integration

[Kraken ingestion and synchronization](milestones/m10.md) introduces two external
services, a PostgreSQL metadata catalog and a dedicated MDSE provider input.
[ADR 0018](decisions/0018-m10-kraken.md) describes the accepted boundary.
Only these specific M9 exclusions change for M10. The engine retains local
metadata, the existing segment format and the original REST write semantics.

### M11 implementation and remaining acceptance checks

[Ten stages and ADR 0019–0022](milestones/m11.md) extend M10. The metadata
database owns catalog, engine registry, collection and system state. Asset kind
and sub_kind distinguish crypto/stablecoin (USDT) from crypto/native (BTC).
Preserve registered IDs, immutable scales and standalone instruments. Additional
instrument types remain descriptive. The server requires SQL for startup and
control, then uses RAM for data operations. Local physical recovery stays in MDSE.
[Metadata REST](catalog-m11/api.md) includes catalog search and job management.
Remove HTTP Bearer only with the M11 isolation requirements in place.

### Out of scope through M9

- PostgreSQL and external metadata stores.
- WAL and transactional durability.
- Sharding, replication and multi-node operation.
- Automatic failover and distributed queries.
- Kraken or other exchange integration.
- Ingestion and synchronization services.
- Removing duplicates from the raw trade archive.
- Trading strategies and order execution.
- Datasets beyond trades and time candles, including order books and tickers.
- Volume bars, mark/index candles and technical indicators.
- SQL, DSL, Python SDK and Angular UI.
- ZeroMQ command and query API.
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
| FR-006 | Partition trades by exchange_ts in UTC. |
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

Required identity and scale fields remain unchanged.

- uuid: UUID v7
- price_scale: unsigned integer
- quantity_scale: unsigned integer

M9 adds optional revisioned [candle settings](configuration.md) to local metadata.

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

M9 adds optional trade_type and numeric u64 sequence_id. Omitted fields yield
unknown and null respectively. Preserve unrecognized type labels as UTF-8.
Candle OHLC uses the price scale, checked i128 volume and delta use the quantity
scale, and counts use checked u64. Missing breakdowns differ from known zeros.

Instrument UUID is passed once per batch, not per trade.

Trade IDs must preserve the original source identifier without
lossy conversion. Default maximum: 256 UTF-8 bytes. Empty IDs are
rejected. Neither UUID trade IDs nor numeric exchange IDs are assumed.

Raw retries may repeat. For aggregation, count a stable ID once per UUID
across buffered and retained trades. Ignore receive_ts for equality. Reject
conflicting new executions before acceptance when aggregation is enabled.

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

M9 success also requires simultaneous visibility of the accepted trades and
all affected derived windows or their pending correction markers. A successful
direct import makes its snapshot visible. Both acknowledgments remain buffered.

## 7. Trade query requirements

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
