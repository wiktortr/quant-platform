# Market Data Storage Engine

Technical specification v2.0.
Status: M5 — background Zstd compression and persistent whole-segment retention implemented.
See [M5 implementation report](docs/milestones/m5.md),
[maintenance behavior](docs/m5-maintenance.md) and [coverage](docs/reports/coverage-m5-2026-12-21.md).

## Purpose

Build a specialized, resource-efficient market data storage engine
in Rust as the foundation of a future quantitative trading platform.

The first release focuses exclusively on storage and retrieval of
trade events.

## Design

- Single-node local filesystem storage.
- Physical columnar files and external indexes.
- UUID v7 instrument identity.
- Fixed-point prices and quantities.
- Configurable partitions, compression and retention.
- REST API with storage inspection endpoints.
- Transport-independent storage library.

## Documentation

| Document | Purpose |
|---|---|
| [AGENTS.md](AGENTS.md) | Rules for developers and AI agents |
| [Requirements](docs/requirements.md) | Functional and non-functional requirements |
| [Architecture](docs/architecture.md) | Components, concurrency and data flow |
| [Storage format](docs/storage-format.md) | Files, indexes and publication protocol |
| [API](docs/api.md) | REST contracts and error handling |
| [Configuration](docs/configuration.md) | TOML and environment variables |
| [Benchmarks](docs/benchmarks.md) | Performance methodology |
| [Testing](docs/testing.md) | Required verification scenarios |
| [Roadmap](docs/roadmap.md) | Implementation milestones and acceptance |
| [ADRs](docs/decisions/) | Architecture decisions |
| [Default config](configs/default.toml) | Initial configuration |

## Build and validate

Install Rust through rustup. The workspace pins Rust 1.99.1 and the
rustfmt/clippy components in rust-toolchain.toml. Cargo.lock is tracked
for reproducible dependency resolution.

Run from the repository root:

```sh
cargo build --workspace --release --locked
cargo run -p market-data-server -- --config configs/default.toml
```

The current server binary validates configuration and exits successfully. It does
not open a listener, create a data directory or accept trades.
Invalid configuration exits with a nonzero status and a generic message
to avoid exposing configuration values or credentials.

Configuration selection: `--config PATH`, then `MARKET_CONFIG_PATH`,
then `configs/default.toml`. The selected file must exist. Its values
are merged with built-in defaults, then overridden by `MARKET__` variables.
For example:

```sh
MARKET__SERVER__PORT=9090 cargo run -p market-data-server
```

See [.env.example](.env.example) and [configuration](docs/configuration.md).
The binary does not load .env files automatically.

## Workspace

- `market-types`: validated UUID v7, scales, timestamps, fixed-point values,
  trade sides and trades, with typed domain errors.
- `market-storage`: typed configuration, local instrument registry and directory lock,
  layout validation, UTC partitions, bounded column buffers, raw readers/writers
  and basic segment metadata.
  M3 adds a bounded writer; M4 adds stable sealing, a catalog, projected queries,
  pinned RAM/disk snapshots and read-only mmap. M5 adds background Zstd and retention.
- `market-protocol`: v1 registration contract and domain conversion.
- `market-client`: client-side registration validation and request preparation.
- `market-data-server`: configuration loading, validation and bootstrap CLI.

## Checks

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo build --workspace --release
```

The initial GitHub Actions workflow runs these checks on Linux.
M1 was checked locally on macOS arm64; see the report for actual results.

## Test coverage

[Measured coverage report](docs/reports/coverage-m5-2026-12-21.md): component unit
results, complete-suite results, per-file coverage and remaining gaps.
See [reproduction instructions](docs/testing.md#11-unit-tests-and-coverage).

## M2 library example

```sh
cargo run -p market-storage --example m2_roundtrip --locked
```

This creates a temporary data root, registers an instrument, reopens its
metadata and round-trips one trade through separate raw column files.
The generation remains unpublished in `.tmp`; the example removes its
temporary directory on exit. It provides no trade durability guarantee.

See [M2 storage primitives](docs/m2-storage-primitives.md) for ownership,
file validation, buffer limits and staging behavior.

## M3 library example

```sh
cargo run -p market-storage --example m3_ingest --locked
```

The example accepts five trades across three UTC partitions, flushes, shuts
down and validates a restart using temporary files. Buffered acceptance is
not a durability guarantee. See [M3 engine behavior](docs/m3-write-engine.md).

## M4 library example

```sh
cargo run -p market-storage --example m4_query --locked
```

The disposable example compares RAM and sealed snapshots, reads projected rows
through mmap, and paginates after restart. See [query behavior](docs/m4-query-engine.md).

## M5 library example

```sh
cargo run -p market-storage --example m5_maintenance --locked
```

This checks background compression, a pinned older reader and compressed restart
using disposable files. See [maintenance behavior](docs/m5-maintenance.md).
Retention is disabled for synthetic historical timestamps. Enabling retention or
shortening its duration can permanently delete expired segments on open.

## Remaining milestones

REST, the network client and OpenAPI are M6. The server binary remains
configuration-only. Benchmarks and deployment are scheduled for M7/M8.
No performance measurements are claimed.
