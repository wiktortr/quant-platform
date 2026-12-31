# Implementation Roadmap

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

Complete milestones sequentially.
Each milestone requires tests, documentation and an implementation
report before proceeding.

M1–M9 completed locally. See the [M9 report](milestones/m9.md), [M1 report](milestones/m1.md),
[M2 report](milestones/m2.md), [M3 report](milestones/m3.md) and
[M4 report](milestones/m4.md), [M5 report](milestones/m5.md) and
[M6 report](milestones/m6.md), [M7 report](milestones/m7.md) and [M8 report](milestones/m8.md).
The v2 baseline is implemented; hosted CI execution remains to be observed.
See [final M1–M8 verification](reports/final-verification-2026-12-23.md) for
follow-up error-handling/client-validation fixes and fresh verification evidence.

## M1 — Workspace and domain foundation

Deliver:
- Cargo Workspace and pinned Rust toolchain.
- market-types, market-storage, market-protocol and market-client.
- Server application crate.
- Typed domain errors.
- UUID v7 and trade validation.
- TOML/environment configuration.
- Initial CI.

Acceptance:
- Workspace compiles.
- Configuration and domain tests pass.
- No exchange integration or external databases.

## M2 — Instrument registry and physical columns

Deliver:
- Local metadata.toml.
- Layout compatibility validation.
- Partition resolver.
- Columnar in-memory buffers.
- Raw column readers/writers.
- Variable-width trade-ID storage.
- Basic segment metadata.

Acceptance:
- Persist and restore instrument metadata.
- Round-trip all trade values without loss.
- Verify canonical directory structure.
- No UUID inside generation files.
- Column files contain only specified payloads.

## M3 — Committed writes and active segments

Deliver:
- Bounded memory accounting.
- Batch ingestion and flush scheduling.
- Active segment ownership.
- committed_rows and committed_blocks protocol.
- Atomic metadata replacement.
- Segment rotation.
- Basic restart recovery.

Acceptance:
- Partial column writes are never exposed.
- Configured memory limits are enforced.
- Restart validates the committed prefix.
- No WAL dependency or hidden duplicate trade journal.

## M4 — Sealing, catalog and indexed query engine

Deliver:
- Immutable generations and CURRENT.
- Stable chronological sealing.
- External time and integrity indexes.
- Local catalog and recovery scan.
- Range queries and column projection.
- Read-only mmap.
- RAM/disk visibility snapshots.

Acceptance:
- Indexed queries match reference scans.
- Overlapping segments and equal timestamps work correctly.
- Existing readers remain safe during generation switching.
- Query memory and file usage remain bounded.

## M5 — Compression and retention

Deliver:
- Background Zstd compression.
- External compression index.
- Independent column/block frames.
- Generation publication and retired-generation cleanup.
- Configurable retention.

Acceptance:
- Compression round-trip preserves exact values and order.
- Generation publication survives injected failures.
- Concurrent readers remain correct.
- Retention never removes non-expired data.
- Retired data is not resurrected by restart.

## M6 — REST API and client

Deliver:
- REST routes and server lifecycle.
- Instrument registration/read endpoints.
- Batch write and range query.
- Storage Inspection API.
- Error contracts and bounded pagination.
- Health, readiness, metrics and manual flush.
- Client library.
- Authentication configuration.
- OpenAPI.

Acceptance:
- API integration tests pass.
- All required inspection endpoints are available.
- API semantics match the engine contracts.
- Storage library remains transport-independent.

## M7 — Benchmarks and optimization

Deliver:
- Reproducible data generator.
- Write/read/compression benchmarks.
- Concurrent mixed-load benchmark.
- Resource and I/O measurements.
- Actual benchmark report.

Acceptance:
- Benchmark commands are reproducible.
- Results contain hardware/configuration context.
- Bottlenecks and target deviations are documented.
- Optimization changes preserve correctness.

## M8 — Deployment and documentation

Deliver:
- Multi-stage Dockerfile.
- Docker Compose with persistent volume.
- Non-root runtime.
- Example configurations.
- README and deployment instructions.
- Updated technical docs and ADRs.

Acceptance:
- Build and run instructions verified.
- Docker image builds and server starts.
- Persistent files survive container replacement.
- CI gates pass.

## M9 — Time candles (v3, verified locally)

[Implementation report](milestones/m9.md) · [Requirements C01–C11](candles-v3/requirements.md) · [ADR 0016](decisions/0016-m9-time-candles.md)

- [x] Initialize a fresh data root and verify reopen. Add per-instrument interval configuration.
- [x] Store and inspect revisioned direct imports without requiring trades.
- [x] Publish deterministic live candles for every active interval before flush.
- [x] Implement source selection, coverage, repair, recovery and independent retention.
- [x] Send [ZeroMQ events](candles-v3/events.md) to a standalone console receiver.
- [x] Verify [T01–T11](candles-v3/acceptance.md), external correction requests, SDK and OpenAPI,
      local CI checks and Compose. Publish measurements, migration instructions and completion report.

## M1–M8 definition of done (v2)

- [x] Rust release workspace compiles.
- [x] Architecture is single-node.
- [x] No PostgreSQL or WAL.
- [x] UUID v7 instrument metadata is persisted.
- [x] Fixed-point scales are validated and immutable.
- [x] Physical columnar storage is implemented.
- [x] No UUID occurs inside segment generations.
- [x] Configurable partitioning is implemented.
- [x] committed_rows prevents partial-row visibility.
- [x] Segment files and external indexes are versioned.
- [x] CURRENT selects exactly one published generation.
- [x] Active and immutable segment lifecycles are correct.
- [x] Raw and compressed query results are correct.
- [x] Column projection is supported.
- [x] mmap is safely implemented and benchmarked.
- [x] Compression runs in background workers.
- [x] Retention works with writers and readers.
- [x] Local catalog is reconstructible.
- [x] Restart behavior and corruption handling are documented.
- [x] REST and Storage Inspection API are complete.
- [x] Configuration works through TOML and environment variables.
- [x] API/client code preserves exact i64 values.
- [x] Resource limits and backpressure work.
- [x] Unit, integration and recovery tests pass.
- [x] Property-based tests pass.
- [x] Actual write/read/compression benchmarks are documented.
- [x] Docker and Compose work.
- [ ] Hosted CI passes (not executed from this local session; local equivalent gates pass).
- [x] OpenAPI matches the implemented API.
- [x] README and technical documentation are up to date.

## M10 — Kraken Spot and Derivatives (locally verified)

[Requirements and stages](milestones/m10.md) · [ADR 0018](decisions/0018-m10-kraken.md) · [Acceptance K01–K16](kraken-m10/acceptance.md)

- [x] M10.1 — PostgreSQL metadata catalog, registration and independent live/history selection.
- [x] M10.2 — Shared provider ingestion, REST and dedicated ZeroMQ acknowledgments.
- [x] M10.3 — Unified derivatives live, reconnection and Spot live block.
- [x] M10.4 — Historical paging, direct imports, coverage and repairs.
- [x] M10.5 — Concurrent operation, failure recovery and diagnostics.
- [x] M10.6 — Compatibility, Compose, CI configuration and measured report.

Hosted CI for the local changes still requires publication.

## M11 — Central metadata and multi-provider catalog (implemented, local verification)

[Milestone and ADR 0019–0022](milestones/m11.md) · [Acceptance](catalog-m11/acceptance.md)

- [x] M11.1 — PostgreSQL schemas, migrations, roles and market-metadata.
- [x] M11.2 — Providers, venues, feeds and asset taxonomy.
- [x] M11.3 — Instruments, listings, issuers, names and identifiers.
- [x] M11.4 — Product terms and non-tradable catalog entries.
- [x] M11.5 — PostgreSQL registry, candle settings and legacy import.
- [x] M11.6 — RAM snapshots, revision consistency and outage recovery.
- [x] M11.7 — REST, OpenAPI, Rust SDK and isolated operation without Bearer.
- [x] M11.8 — Kraken integration, policies, ranking and synchronization jobs.
- [x] M11.9 — Indexed search, filters, pagination, rebuild and measurements.
- [x] M11.10 — Migration rehearsal, rollback, deployment, IDE, CI and report.

Implementation checkboxes track delivered functionality. See [local verification and remaining measurements](catalog-m11/runbook.md) for acceptance status.

## Beyond M11

Before any untrusted network exposure, introduce a separate authentication and authorization milestone. Per-instrument retention requires separate approval of deletion safeguards.


Possible later phases, not authorized for implementation now:

1. Additional exchange adapters.
2. Cross-provider data quality checks.
3. Automatic rotation from an external asset ranking.
4. General ZeroMQ command and query transport.
5. Additional market data datasets.
6. Non-time-based bars and additional microstructure analytics.
7. Advanced compression codecs.
8. Python/DSL query and indicator engine.
9. Angular trading interface.
10. Multi-node routing, replication and distributed analytics.
11. Standalone storage format upgrade tool.

Future exchange history availability must be verified before
assuming that all missing trades can be reconstructed.
