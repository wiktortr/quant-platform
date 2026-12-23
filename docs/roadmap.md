# Implementation Roadmap

Complete milestones sequentially.
Each milestone requires tests, documentation and an implementation
report before proceeding.

Implementation status: M1, M2, M3, M4, M5, M6 and M7 completed locally; see [M1 report](milestones/m1.md),
[M2 report](milestones/m2.md), [M3 report](milestones/m3.md) and
[M4 report](milestones/m4.md), [M5 report](milestones/m5.md) and
[M6 report](milestones/m6.md) and [M7 report](milestones/m7.md). M8 remains unimplemented.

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

## Final definition of done

- [ ] Rust release workspace compiles.
- [ ] Architecture is single-node.
- [ ] No PostgreSQL or WAL.
- [ ] UUID v7 instrument metadata is persisted.
- [ ] Fixed-point scales are validated and immutable.
- [ ] Physical columnar storage is implemented.
- [ ] No UUID occurs inside segment generations.
- [ ] Configurable partitioning is implemented.
- [ ] committed_rows prevents partial-row visibility.
- [ ] Segment files and external indexes are versioned.
- [ ] CURRENT selects exactly one published generation.
- [ ] Active and immutable segment lifecycles are correct.
- [ ] Raw and compressed query results are correct.
- [ ] Column projection is supported.
- [ ] mmap is safely implemented and benchmarked.
- [ ] Compression runs in background workers.
- [ ] Retention works with writers and readers.
- [ ] Local catalog is reconstructible.
- [ ] Restart behavior and corruption handling are documented.
- [ ] REST and Storage Inspection API are complete.
- [ ] Configuration works through TOML and environment variables.
- [ ] API/client code preserves exact i64 values.
- [ ] Resource limits and backpressure work.
- [ ] Unit, integration and recovery tests pass.
- [ ] Property-based tests pass.
- [ ] Actual write/read/compression benchmarks are documented.
- [ ] Docker and Compose work.
- [ ] CI passes.
- [ ] OpenAPI matches the implemented API.
- [ ] README and technical documentation are up to date.

## Post-MVP

Possible later phases, not authorized for implementation now:

1. Kraken Derivatives ingestion.
2. Data quality and synchronization service.
3. PostgreSQL global metadata registry.
4. ZeroMQ transport.
5. Additional market data datasets.
6. Native OHLCV and microstructure aggregation.
7. Advanced compression codecs.
8. Python/DSL query and indicator engine.
9. Angular trading interface.
10. Multi-node routing, replication and distributed analytics.

Future exchange history availability must be verified before
assuming that all missing trades can be reconstructed.
