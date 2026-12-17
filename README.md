# Market Data Storage Engine

Technical specification v2.0.
Status: M2 — instrument registry and physical column primitives implemented.
See [M2 implementation report](docs/milestones/m2.md) and [M1 report](docs/milestones/m1.md).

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

[Measured coverage report](docs/reports/coverage-2026-12-17.md): component unit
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

## Remaining milestones

M3 adds managed memory accounting, committed writes, flush scheduling,
rotation and active-prefix recovery. M2 implements instrument persistence
and raw column primitives; end-to-end trade ingestion, committed visibility,
queries, compression, retention, REST, a network client and OpenAPI remain
unimplemented. Basic segment metadata currently represents an empty active
committed prefix. Docker deployment artifacts are scheduled for M8.
Write/read/compression benchmarks and their measured results are scheduled
for M7; no performance results are claimed.
