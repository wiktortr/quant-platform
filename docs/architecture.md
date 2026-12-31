# Architecture

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

## 1. System overview

    External client
         |
         | REST / HTTP
         v
    market-data-server
         |
    transport-neutral operations
         |
         v
    market-storage
      |-- Instrument registry
      |-- Write engine
      |-- Buffer manager
      |-- Partition resolver
      |-- Segment manager
      |-- Local catalog
      |-- Query engine
      |-- Index reader / builder
      |-- Compression worker
      |-- Retention worker
      |-- Recovery manager
         |
         v
    Local filesystem

Future ingestion and synchronization services are external clients.

Do not create a separate network service for each internal module.

## 2. Target repository structure

    quant-platform/
    ├── AGENTS.md
    ├── README.md
    ├── Cargo.toml
    ├── Cargo.lock
    ├── rust-toolchain.toml
    ├── rustfmt.toml
    ├── .gitignore
    ├── .dockerignore
    ├── .env.example
    ├── crates/
    │   ├── market-types/
    │   │   ├── Cargo.toml
    │   │   └── src/
    │   ├── market-storage/
    │   │   ├── Cargo.toml
    │   │   ├── src/
    │   │   ├── tests/
    │   │   └── benches/
    │   ├── market-protocol/
    │   │   ├── Cargo.toml
    │   │   └── src/
    │   └── market-client/
    │       ├── Cargo.toml
    │       └── src/
    ├── services/
    │   └── market-data-server/
    │       ├── Cargo.toml
    │       ├── src/
    │       └── tests/
    ├── configs/
    │   ├── default.toml
    │   ├── development.toml
    │   └── production.toml
    ├── infrastructure/
    │   ├── docker/
    │   │   ├── market-data-server/Dockerfile
    │   │   ├── market-event-console/Dockerfile
    │   │   ├── market-kraken-sync/Dockerfile
    │   │   └── market-kraken-live/Dockerfile
    │   ├── migrations/metadata/
    │   │   ├── init.sh
    │   │   └── 001.sql
    │   └── compose/
    │       ├── compose.yaml
    │       └── compose.dev.yaml
    ├── benchmarks/
    │   ├── datasets/
    │   ├── scenarios/
    │   └── results/
    ├── scripts/
    ├── docs/
    └── .github/workflows/ci.yml

This is a target implementation structure, not an instruction to
create unused placeholder crates.

Future service directories may include:

- services/market-data-ingestor
- services/market-data-sync
- services/metadata-service
- services/query-service

Future libraries may include exchange-common, exchange-kraken,
market-aggregation and market-analytics.

## 3. Crate responsibilities

| Crate | Responsibility |
|---|---|
| market-types | InstrumentId, Trade, TradeSide, timestamps, fixed-point values |
| market-storage | All storage and query behavior |
| market-protocol | Versioned commands, responses and error contracts |
| market-client | External REST client, future transport variants |
| market-data-server | HTTP routing, runtime, configuration and lifecycle |

Dependency direction:

    market-storage  --> market-types
    market-protocol --> market-types
    market-client   --> market-protocol, market-types
    server          --> market-storage, market-protocol, market-types

market-storage must not import network server types.

## 4. Storage modules

    market-storage/src/
    ├── lib.rs
    ├── engine.rs
    ├── error.rs
    ├── config/
    ├── metadata/
    │   ├── instrument.rs
    │   └── registry.rs
    ├── buffer/
    ├── column/
    │   ├── fixed_width.rs
    │   ├── variable_width.rs
    │   ├── reader.rs
    │   ├── writer.rs
    │   └── mmap.rs
    ├── partition/
    ├── segment/
    │   ├── metadata.rs
    │   ├── state.rs
    │   ├── generation.rs
    │   ├── writer.rs
    │   ├── reader.rs
    │   └── manager.rs
    ├── index/
    │   ├── time.rs
    │   ├── integrity.rs
    │   ├── compression.rs
    │   └── builder.rs
    ├── catalog/
    ├── query/
    ├── compression/
    ├── retention/
    ├── recovery/
    ├── maintenance/
    └── metrics/

These boundaries may be simplified where responsibilities remain clear.

The column module should use reusable primitives independent of
the trades dataset where practical.

## 5. Public engine operations

Conceptual Rust operations, not fixed implementation signatures:

- open(config) -> StorageEngine
- register_instrument(metadata)
- instrument_metadata(instrument_id)
- list_instruments(filter)
- append_trades(instrument_id, batch)
- scan_trades(instrument_id, query)
- list_partitions(instrument_id, filter)
- list_segments(instrument_id, filter)
- segment_details(instrument_id, partition_id, segment_id)
- storage_stats()
- instrument_stats(instrument_id)
- flush(scope)
- shutdown()

Expose owned or lifetime-safe results.

Large query results should be consumed through bounded batches,
iterators or streams, rather than a single unlimited Vec.

The same operations must be usable by REST and future command adapters.

## 6. Write path

1. Validate instrument registration, request and limits.
2. Convert transport DTOs into domain values.
3. Resolve partition from exchange_ts.
4. Assign a logical segment and row ordinal.
5. Reserve memory and append to columnar RAM buffers.
6. Publish accepted rows to query snapshots.
7. Flush bounded batches into active raw column files.
8. Update committed_rows only after all column/index writes succeed.
9. Switch the visibility snapshot from RAM to disk without overlap.
10. Rotate segments by configured thresholds.

A batch may span multiple partitions.

Use one writer owner per instrument/active partition.
Serialize mutations of the same logical segment.

Different partitions may be processed by independent workers.

Backpressure must reject or defer work before memory limits are exceeded.

## 7. Immutable generations

Segment identity is:

    dataset + layout + instrument UUID + partition ID + segment ID

A generation is one physical representation of the segment.

Active raw generation permits append operations.
Sealed generations are immutable.

Sealing establishes stable ordering by exchange_ts, preserving
insertion order for equal timestamps within that segment.

If necessary, build a sorted replacement generation.
Apply exactly the same permutation to every column.

Sorting must respect a reserved memory budget.
Use bounded merge runs when an entire segment cannot safely fit in
the sorting budget. Avoid deadlock between writer and maintenance
memory reservations.

Compression creates another immutable generation containing the
same rows, in the same order as the sealed input.

CURRENT selects exactly one published generation.

See storage-format.md for the publication protocol.

## 8. Read path

1. Capture a consistent instrument visibility snapshot.
2. Pin required segment generations and buffer prefixes.
3. Resolve intersecting partitions.
4. Prune segments by actual time ranges.
5. Prune blocks using time.idx.
6. Read timestamp and requested column files only.
7. Filter the exact requested time range.
8. Merge overlapping sources chronologically.
9. Apply limit and pagination.
10. Release generation pins.

Use read-only mmap for immutable local column files.
Active mutable files use bounded positional or buffered reads.

A compressed column requires decompression of selected frames.
mmap does not eliminate decompression.

For unordered active blocks, sort bounded query results or use
bounded merge strategies. Never assume that block ranges are ordered.

Use an explicit visibility revision per instrument.
Publication of accepted writes, sealing, retention and other changes
to a query view must advance that revision.

## 9. Local catalog

Store in memory:

- Registered instrument metadata.
- Known partitions and their boundaries.
- Segment identity and selected generation.
- Segment lifecycle and compression state.
- Committed and buffered rows.
- Time ranges and column statistics.
- Index descriptors and byte sizes.
- Current visibility revision.
- Corruption and maintenance state.

Restore the catalog from metadata.toml, segment directories,
CURRENT and segment.meta during startup.

Do not scan all column payloads for every catalog/API operation.

Avoid loading every index into memory permanently.
Load lazily and use bounded index caching.

## 10. Concurrency and locking

- One process owns the data directory through an OS-backed lock.
- Per-partition or per-segment mutation coordination.
- Short catalog locks for snapshot publication.
- Readers pin generations, preferably through Arc ownership.
- No global locks across disk reads or compression.
- Background workers reserve memory before scheduling large work.
- Cap parallel compression, queries, file descriptors and mappings.
- Avoid unbounded background task creation.

Storage snapshots must prevent double visibility during RAM-to-disk
handoff. Old readers may finish against the older pinned view.

Use short critical sections when switching catalog entries.

Document lock ordering and the owner of every mutable structure.

## 11. Memory management

The configured memory budget covers controlled allocations for:

- Write buffers and in-flight batches.
- Catalog and bounded index caches.
- Query intermediates and response batches.
- Sorting workspaces.
- Compression and decompression.
- Queues.

Do not equate this budget with total process RSS or OS page cache.

Use memory reservations or equivalent accounting.
Leave capacity for maintenance and flush progress.

Backpressure is preferable to dropping accepted records silently.

## 12. Background maintenance

Compression:
- Select eligible sealed, uncompressed segments.
- Schedule bounded background tasks.
- Produce and validate replacement generations.
- Publish without blocking long-running readers.
- Clean stale generations only after references are released.

Retention:
- Use exchange_ts and configured retention duration.
- Remove fully expired segments or partitions.
- Prevent publication of a new generation for a deleted segment.
- Coordinate with active writers and compression.
- Let pinned readers finish before physical deletion.

Flush scheduler:
- Flush because of elapsed time, buffer size or memory pressure.
- Stop accepting new writes on graceful shutdown.
- Drain accepted work and seal segments where possible.
- Report failure if all accepted rows could not be flushed.

## 13. Observability

Provide structured logs and aggregate metrics:

- Accepted/rejected trades.
- Write and query throughput.
- Latency histograms.
- Buffer and queue sizes.
- Controlled memory usage.
- Active, sealed and corrupted segments.
- Disk size and available capacity.
- Compression throughput and ratios.
- Compression/retention error counts.
- Flush failures.
- Number of old pinned generations.
- Uptime and worker state.

No per-trade INFO logging.
Avoid high-cardinality UUID metric labels.

## 14. Future extension

Multi-node is not part of MVP.

The engine must preserve clear interfaces for future routing,
distributed catalog ownership and copying immutable generations.

PostgreSQL may later manage global instrument metadata.
Local instrument metadata remains necessary for interpreting files.

M9 uses ZeroMQ for outbound events only.

No cluster, routing or replication implementation is required now.

## 15. Implemented M8 deployment boundary

A multi-stage image builds the existing server and runs its executable directly
as non-root PID 1. Compose is one service with a single persistent local data
volume, read-only configuration/root, bounded resources/logs, localhost host-port
publication, token authentication and readiness. No storage protocol or network
transport is added. Normal SIGTERM drains the existing runtime; finite container
stop grace cannot guarantee completion of arbitrarily slow kernel I/O.

[ADR 0015](decisions/0015-m8-single-owner-container.md) records image/ownership and
resource choices. [Deployment](deployment.md) documents retention, permissions,
replacement, stopped-root backup and operator limits. Do not share a data volume
between writer replicas or infer WAL/replication/durable acknowledgments from
container persistence. Local verification uses a Linux/arm64 Docker Desktop VM;
hosted Linux CI is configured separately and not claimed as executed locally.

## 16. M9 extension

[ADR 0017](decisions/0017-m9-zeromq-events.md) adds a transport-neutral
event sink at the storage publication boundary. market-protocol defines
versioned DTOs. market-data-server drains a bounded queue into ZeroMQ.
services/market-event-console receives and prints messages. Capture timer
and repair events even when no HTTP request is active.

A separate periodic client will fetch provider corrections. It uses REST
inspection and writes direct snapshots or missing trades. The engine retains
responsibility for local replay and gap reporting. Format upgrades belong to
a separate future tool. M9 starts with an empty root on first deployment.

The preceding write, ordering and partition rules describe trades.
[ADR 0016](decisions/0016-m9-time-candles.md) extends the same owner and catalog.

- market-types adds Candle, Interval, TradeType, CandleSource and CandleCoverage
  and extends Trade. market-storage owns a shared apply/close/replay module.
  Keep exchange mapping outside the workspace engine. Extend market-protocol,
  market-client and market-data-server within their existing boundaries.
- Serialize batch acceptance, configuration changes and snapshot publication
  per instrument across partitions. Reserve the full update before publication.
  Publish trades and every interval together, or publish dirty markers for
  historical corrections. Defer or reject work when resources run out.
- Update each interval directly in O(active intervals) per execution excluding
  ID lookup. Check full IDs against RAM and retained storage using a bounded
  cache and rebuildable disk lookup. Never count flush or generation changes.
- Use [event ordering](candles-v3/aggregation.md) for open and close, independent
  of raw query tie order. Track both extreme keys, OHLCV and type × side totals.
  Use UTC half-open windows anchored at epoch except Monday for weeks. Close
  nonempty derived windows at end plus lateness even in silence. Never synthesize
  empty windows or reopen closed ones on clock rollback.
- Keep open derived windows in RAM. The owner applies unique late executions
  synchronously with the same ordering keys and checked sums. The REST job
  queue bounds explicit rebuilds. The owner scans retained IDs and reserves
  event capacity before changing the view. Report stale results and gaps.
  Track closure lag, backlog, backfill and blocked retention in inspection.
- Candle segment identity adds interval and physical source before partition.
  Resolve revisions and effective selection on one pinned view before pagination.
  See [storage and restart](candles-v3/storage.md).

## M10 integration boundary

See the [M10 specification](decisions/0018-m10-kraken.md). See the [operator guide](kraken-m10/operations.md) for deployment and current limitations.

## M11 implementation and remaining acceptance checks

[ADR 0019–0022](milestones/m11.md) introduce a shared market-metadata crate.
The server owns registry changes. Sync maintains catalog and synchronization
state. Live reads its restricted view. UI clients use REST. PostgreSQL holds
the four metadata schemas, while market-storage uses domain snapshots without
database dependencies. See [component boundaries and reconciliation](catalog-m11/engine.md).
SQL is required for server startup, never for individual trades or aggregation.
