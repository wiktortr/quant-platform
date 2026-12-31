# Market Data Storage Engine

MDSE v3 adds [time candles and event delivery](docs/milestones/m9.md).
The M8 baseline includes
non-root Docker/Compose deployment and verified persistent container replacement.
See [M8 report](docs/milestones/m8.md), [deployment guide](docs/deployment.md),
[coverage](docs/reports/coverage-final-2026-12-23.md) and
[measured performance/limitations](benchmarks/results/2026-12-21/report.md).
REST contracts: [behavior](docs/m6-rest.md), [OpenAPI](docs/openapi.json).
Hosted CI execution and production capacity certification are not claimed.
[Final M1–M8 verification](docs/reports/final-verification-2026-12-23.md) records
follow-up fixes and fresh cross-platform checks.

## M11 — central metadata and instrument catalog

[Accepted requirements](docs/milestones/m11.md) · [ADR 0019](docs/decisions/0019-m11-instrument-catalog.md) · [Metadata dictionary](docs/catalog-m11/schema.md) · [Search and selection](docs/catalog-m11/behavior.md)

[PostgreSQL registry](docs/decisions/0020-m11-postgres-registry.md) · [RAM and recovery](docs/decisions/0021-m11-registry-consistency.md) · [REST access](docs/decisions/0022-m11-rest-access.md) · [API contract](docs/catalog-m11/api.md)

The server requires PostgreSQL for bootstrap and configuration. **HTTP has no authentication, including administrative writes.** Keep it isolated. The original data directory and a matching database backup are required for rollback. See [M11 setup and verification](docs/catalog-m11/runbook.md).

## M9 time candles

[M9 — time candles](docs/milestones/m9.md) supports direct OHLCV imports without
trades and live per-instrument aggregation visible through REST before flush.
The [v3 requirements](docs/candles-v3/README.md) include source selection,
quality, revisions and recovery. [ADR 0016](docs/decisions/0016-m9-time-candles.md) assumes an empty root on
first deployment and an updated client. Format upgrades remain future work. The separate market-kraken-sync service handles Kraken history and catalog updates.

The server sends [ZeroMQ messages](docs/candles-v3/events.md) for accepted
trades, direct imports and every open or closed aggregate update. A separate
market-event-console process prints them to stdout.

Use an empty storage directory on first deployment. Start the console and
server in separate terminals. The console receives JSON lines even when
candle aggregation is off. A stopped receiver can eventually block writes.

```sh
cargo build --workspace --release --locked
target/release/market-event-console
# In another terminal
target/release/market-data-server --config configs/default.toml
```

With a fresh server, register a hybrid instrument, import a snapshot, then
read the minute without needing any trades.

```sh
base=http://127.0.0.1:8080/api/v1
id=019b2a1c-7f10-7000-8000-123456789abc
curl --fail "$base/instruments" -H 'Content-Type: application/json' -d '{
  "uuid":"019b2a1c-7f10-7000-8000-123456789abc","price_scale":2,"quantity_scale":0,
  "candles":{"mode":"hybrid","intervals":["1m","1h","4h"],"allowed_lateness":"5s"}}'
curl --fail "$base/candles" -H 'Content-Type: application/json' --data-binary @docs/candles-v3/examples/direct.json
curl --fail "$base/candles/$id?interval=1m&from=1797465600000000000&to=1797465660000000000"
```

For a disposable test with synthetic historical trades, corrections, restart
and event validation run `python3 scripts/m9_smoke.py`. It disables trade
expiry in the temporary server only. See the [measurements](benchmarks/results/m9/report.md)
and [operator guide](docs/deployment.md) before choosing limits.

## M10 Kraken integration

[Kraken Spot and Derivatives requirements](docs/milestones/m10.md) cover
two external services, metadata-only PostgreSQL, independent live and
history selection, and a dedicated ZeroMQ input. See [ADR 0018](docs/decisions/0018-m10-kraken.md) and the [operator guide](docs/kraken-m10/operations.md).
Live uses Unified WebSocket for derivatives. Spot history is available.
The Spot TOP 10 profile requests both flags, but Spot live is blocked.
No real ranking is bundled. See the [benchmark report](benchmarks/results/m10/report.md).

## Purpose

Build a specialized, resource-efficient market data storage engine
in Rust as the foundation of a future quantitative trading platform.

The server stores trades, imports OHLCV snapshots and derives UTC time candles.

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
| [Deployment](docs/deployment.md) | Docker, Linux operations, persistence and recovery |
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
python3 scripts/rustrover_dev.py
. infrastructure/compose/.env.m11.dev
export MDSE_DATABASE_URL="postgresql://mdse_engine:${ENGINE_PASSWORD}@127.0.0.1:${METADATA_PORT}/metadata"
cargo run -p market-data-server -- --config configs/development.toml
```

The server opens the storage engine and serves REST until Ctrl-C/SIGTERM, then
drains accepted work and shuts down. Startup/shutdown failures exit nonzero with
generic messages. Never expose the listener to untrusted clients.
See [runtime bounds and shutdown](docs/m6-rest.md).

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
- `market-protocol`: v1 registration/trade/error contracts and exact decimal strings.
- `market-client`: bounded async REST client, typed trade paging and inspection.
- `market-data-server`: configuration, REST/lifecycle, registry, health and metrics.
- `market-bench`: deterministic bounded workload generator, direct storage/REST
  measurements, reference validation and machine-readable results.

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

[Measured coverage report](docs/reports/coverage-m6-2026-12-21.md): component unit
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

## REST smoke test

```sh
cargo build --workspace
python3 scripts/m6_smoke.py
```

This checks a real CLI listener, 23 HTTP responses and SIGTERM using only a
temporary root and isolated PostgreSQL. See [M6](docs/m6-rest.md) for client,
OpenAPI/schema validation and integer/pagination/error semantics. Tests and
coverage require localhost TCP access.

## Remaining milestones

M7 adds reproducible benchmarks and measured optimization; M8 adds Docker/Compose
and deployment documentation. No performance measurements are claimed.

## Docker deployment

Docker Engine and Compose must be running. From the repository root:

```sh
# Generate once for a fresh deployment. Keep the values for subsequent starts.
export SYNC_PASSWORD="$(openssl rand -hex 24)"
export LIVE_PASSWORD="$(openssl rand -hex 24)"
export ENGINE_PASSWORD="$(openssl rand -hex 32)"
docker compose -f infrastructure/compose/compose.yaml up --build -d --wait
curl --fail http://127.0.0.1:8080/health/ready
```

```shell
docker compose \
  -p mdse-dev \
  --env-file .env \
  -f infrastructure/compose/compose.dev.yaml \
  up -d
```

The full stack starts MDSE, the console, Kraken sync, Kraken live and private PostgreSQL.
Only MDSE publishes HTTP on localhost. MDSE runs as UID/GID 10001, mounts a persistent named
volume and read-only production config, and applies finite resource/log limits.
Read the [deployment guide](docs/deployment.md) before attaching existing data:
production enables 30-day retention, which can permanently delete expired segments.
Buffered acknowledgments remain non-durable; a persistent volume is not a backup.
Normal container replacement preserves the volume. `down --volumes` deletes it.

```sh
docker compose -f infrastructure/compose/compose.yaml stop
docker compose -f infrastructure/compose/compose.yaml up -d --no-build --force-recreate --wait
```

For [manual application testing](docs/kraken-m10/operations.md#dev) use three separate dev passwords.
The dev project starts only PostgreSQL with the metadata schema on localhost.

```sh
python3 scripts/rustrover_dev.py
```

For local development with historical-data retention disabled:

```sh
cargo run -p market-data-server --release -- --config configs/development.toml
```

Docker validation uses a unique disposable project and cleans only its own resources:

```sh
docker compose -f infrastructure/compose/compose.yaml build
python3 scripts/m8_smoke.py --image mdse:local
sh scripts/m10_compose.sh
```

## Benchmarks

```sh
cargo build -p market-bench --release --locked
cargo run -p market-bench --release --locked -- --config benchmarks/scenarios/smoke.toml
python3 scripts/benchmark_suite.py --output target/bench/matrix
```

The full matrix runs serially with disposable data and records hardware/configuration
and actual resource observations. Small/Medium measurements show a warm 1000-row
query median of 0.72 ms versus 47.97 ms before optimization on the measured host.
Targets remain unmet for some workloads, including 100 instruments, synchronous
sealing and overlapping segments. Read the [measured report and limitations](benchmarks/results/2026-12-21/report.md)
before extrapolating capacity. CI runs only the correctness smoke; full measurements
and diagnostic profiles are described in [benchmarks/README.md](benchmarks/README.md).

Final verification also measured a [10m-row Large variant](benchmarks/results/2026-12-23/report.md)
with smaller segments, and preserved an incomplete default-size attempt. It passed
write/read/restart/compression checks but did not meet the initial throughput /
broad-range latency goals. These measurements do not establish production capacity.
