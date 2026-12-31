# AGENTS.md

## Project

Market Data Storage Engine (MDSE).
High-performance specialized market data storage engine in Rust.

Implemented baseline: MDSE v2, M1–M8 (Storage Engine MVP).
M9 — MDSE v3 time candles implemented and verified locally. See docs/milestones/m9.md for validation status.

Current work: M11 — central registry and catalog. Follow ADR 0019–0022.
See docs/milestones/m11.md and docs/catalog-m11/runbook.md for local verification and outstanding acceptance work. Keep the M10
Unified-only rule and block Spot live. Test migrations on isolated copies only.

## Mandatory reading

Before modifying the repository, read:

1. docs/requirements.md
2. docs/architecture.md
3. docs/storage-format.md
4. docs/api.md
5. docs/configuration.md
6. docs/benchmarks.md
7. docs/testing.md
8. docs/roadmap.md
9. docs/decisions/
10. configs/default.toml
11. docs/milestones/m9.md
12. docs/candles-v3/ (all contracts, acceptance cases and examples)
13. For M10 and M11, docs/milestones/m10.md, docs/kraken-m10/ and accepted ADR 0018.
14. For M11, docs/milestones/m11.md, docs/catalog-m11/ and accepted ADR 0019, 0020, 0021 and 0022 in docs/decisions/.

## M11 design constraints

- Keep PostgreSQL outside market-storage. Distinguish provider, venue, feed, instrument and listing. Preserve the existing MDSE UUID v7 as listing_id and immutable scales. Scope refreshes and transport aliases by feed.
- Classify assets with kind and optional sub_kind. USDT is crypto/stablecoin. Validate the pair in PostgreSQL. Test ranking exclusions and unknown or missing classifications explicitly.
- Preserve nanosecond boundaries, manual decisions, history and independent live/sync intent. Never turn a blocked Spot selection into derivatives automatically.
- Treat new instrument types as catalog metadata only. No new datasets, provider integrations or UI. Implement only the approved REST scope with matching OpenAPI and Rust SDK. Retention mutations and per-instrument deletion remain gated by a separate decision.
- For M11 use market-metadata for bounded PostgreSQL access. Preserve manual UUIDs without listings. The engine schema owns registry scales and candle settings. Keep layout, coverage, segment state and a store identity marker local.
- Require PostgreSQL before server readiness. Use bounded, consistent RAM snapshots. No SQL in the market data path. Reconcile pending changes before acknowledging them. Known unaffected IDs keep working after connection loss.
- M11 removes HTTP Bearer only in isolated deployments. Enforce loopback or explicitly isolated Compose networking. Retain database authentication, least privilege and input limits.

Treat C01–C11 and T01–T11 as M9 scope. Distinguish proposed contracts
from shipped behavior. Follow ADR 0016 for M9. Extend instrument metadata directly.
Use isolated HTTP without Bearer in M11. ADR 0022 governs M11. Defer replacement token authorization.
M10 implements provider synchronization outside the engine. Format upgrades remain future work. Examples are fixtures, not runtime defaults.

## Non-negotiable requirements

- Rust stable and Cargo Workspace.
- Single-node architecture.
- Trades plus M9 trade-price time candles only. Keep exchange connectors outside MDSE and PostgreSQL outside market-storage. No separate aggregation service.
- M10 implements two external services, market-kraken-live and market-kraken-sync. Through M10 only those services use PostgreSQL. M11 also allows market-data-server through market-metadata under ADR 0020–0022. Never store market data in PostgreSQL.
- Keep the M10 ZeroMQ input separate from the M9 console output. Preserve M9 contracts and obtain approval for proposed public contract changes before implementation.
- No WAL.
- Instrument identity is UUID v7.
- One authoritative registry with immutable scales and revisioned candle settings per UUID. Local metadata.toml through M10, PostgreSQL and a RAM snapshot in M11.
- Prices and trade quantities are fixed-point i64. Use checked i128 candle volumes and deltas and u64 counts.
- Keep direct and derived revisions independent. Effective selects one whole source per window.
- Share deterministic live/replay aggregation in market-storage. Deduplicate for aggregation only.
- Publish accepted trades and all affected intervals together before flush, including stale markers for pending repairs.
- Preserve derived results across trade expiry. Block unsafe retention and report gaps.
- Physical columnar storage.
- Each column is stored in a separate binary file.
- No instrument UUID inside segment files.
- Indexes must be stored outside column files.
- Use committed_rows to coordinate column visibility.
- Use segment generations and CURRENT for safe replacement.
- REST API is the initial network transport.
- Storage inspection endpoints are mandatory.
- M9 requires ZeroMQ events for accepted trades, direct imports and every open or closed derived update. See ADR 0017.
- market-data-server sends events to market-event-console, which prints each message to stdout. Keep ZeroMQ outside market-storage.
- Storage engine must remain transport-independent.
- All buffers and queues must be bounded.
- Configuration through TOML files and environment variables.
- Docker, tests, benchmarks and documentation are required.

## Implementation rules

- Follow the roadmap and implement one milestone at a time.
- Do not silently expand the project scope.
- No Kafka, Redis or external databases beyond the M10/M11 PostgreSQL metadata scope.
- Do not replace the storage engine with an existing database.
- Prefer straightforward Rust over speculative optimization.
- Keep unsafe code isolated, minimal and documented.
- Validate all untrusted inputs and binary offsets.
- Use checked arithmetic where overflow is possible.
- Do not panic during normal error handling.
- Do not use unwrap/expect on external input.
- Do not use unbounded channels or unbounded query buffers.
- M9 starts on an empty data root. Reopen current data safely and reject unsupported formats without modification. No v2 migration or legacy reader is required.
- Never silently ignore corrupted records or segments.
- Do not claim durability that is not implemented.
- Do not claim benchmark results that have not been measured.
- Do not create empty crates for future services.
- Avoid unrelated refactoring.

## Dependency rules

market-types must not depend on other internal crates.

market-storage may depend on market-types but not on HTTP,
Axum, ZeroMQ, SQL drivers, market-metadata, exchange connectors or the server application.

market-protocol contains transport-neutral API contracts.

market-client provides the external client implementation.

market-data-server composes the storage engine and transport. In M11 it owns
registry changes and composes market-metadata. That crate may use market-types
and must not depend on server, exchange or transport implementations.

## Quality gates

Before completing a milestone, run where applicable:

    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    cargo test --workspace --all-features
    cargo build --workspace --release

If a command cannot be executed, report the reason.

M9 also requires T01–T11, fresh initialization, current-format restart checks, matching OpenAPI and Rust client, CI, Docker Compose
and measured comparisons against aggregation off.

M10 additionally requires K01–K16, migration and restart checks, public feed validation, M9 regressions and the M10 benchmark report.

M11 additionally requires CATALOG-01–36, M9/M10 regressions with documented M11 changes to startup, registry and HTTP authentication, migration and rollback rehearsals, both Compose setups, RustRover verification and the measured catalog benchmark matrix in docs/catalog-m11/acceptance.md.

## Architecture changes

ADR 0019–0022 record the approved M11 scope. Further changes to these items require explicit approval:

- Binary storage format.
- Public API contracts.
- Instrument identity and scales.
- Segment publication and recovery protocol.
- Partition naming and layout version.
- Meaning of committed_rows.
- Durability guarantees.
- MVP scope and any further changes to the documented M9 scope.

Use an Architecture Decision Record for material changes.

If documentation is inconsistent, stop the affected work and
identify the conflict. Do not silently choose incompatible
interpretations.

## Completion report

For every milestone report:

1. Implemented functionality.
2. Changed files and architectural decisions.
3. Executed tests and actual results.
4. Benchmark results, if measured.
5. Remaining limitations.
6. Next recommended milestone.
