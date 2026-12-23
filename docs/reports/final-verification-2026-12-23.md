# Final M1–M8 verification — 2026-12-23

Baseline: `91504a6` (Completed M8), with the follow-up fixes in this working tree.
Correctness, API/schema, examples, deployment and native/Linux gates have passed.
The supplementary Large 10m variant also passed. Hosted GitHub execution remains
unobserved, distinct from local gates.

## Findings and corrections

1. **Unknown-instrument seal disabled the whole embedded engine.** The Seal command
   latched UnknownInstrument as a storage failure, so an invalid identity prevented
   later valid writes and clean shutdown. It now rejects the argument without
   poisoning availability, consistently with scoped flush. Real sealing/storage
   failures still latch failure. Inline engine.rs tests verify both paths, including
   exact values after successful seal/shutdown/reopen. The unknown-seal regression
   failed against the baseline before the change and passes after it.
2. **SDK success responses lacked semantic validation.** Registration/fetch/list
   could expose a different UUID, invalid scales or a page larger than requested.
   Registration now matches requested identity/scales; fetched/listed metadata uses
   existing domain validation; pages enforce the requested count and cursor bound.
3. **SDK accepted inconsistent successful write acknowledgments.** HTTP 200 with
   missing/excess accepted rows, rejected rows or an invented durability value was
   treated as success. The client now requires exactly the submitted count, zero
   rejected and the existing buffered policy. Invalid responses return Protocol and
   are never retried; write acceptance remains uncertain in this situation.
4. **Deployment JSON could retain success after cleanup raised an exception.**
   The process already exited nonzero, but the JSON status was set optimistically
   before cleanup. A context guard now publishes success after both verification
   and cleanup, writes failed on exceptions and propagates the original error.
   Two inline Python tests cover success/failure; CI runs them. Real Compose runs
   with a deliberately injected exception after successful down reproduced the
   old JSON status ok and the corrected failed status. Both temporary projects
   were removed before injection; the normal final smoke still passes 15 checks.
5. **Large dataset measurement was absent from M7 evidence.** The original report
   explicitly recorded Small/Medium only. The deterministic 10m dataset was measured in an explicitly sized variant
   after all compilation/tests, retaining the incomplete default attempt; no historical
   measurements or confidence claims are rewritten.

Two client regression functions use ten malformed HTTP 200 examples and failed
against the old implementation before the corrections. The existing successful
client/actual-server tests continue to pass. Four new Rust functions remain inline in
their source files: two engine.rs tests and two client http.rs tests. Two Python
unit functions live in scripts/m8_smoke.py as well. No test-only files were introduced. Existing typed error variants, public wire shapes, storage
format, UUID/scales, partition layout, CURRENT/recovery, committed_rows, memory
budgets and durability guarantees are unchanged. These are implementation fixes;
no new architecture/protocol decision or post-MVP component is introduced.

## Changed files and architectural decisions

- crates/market-storage/src/engine.rs: Seal error classification and two inline
  availability/fail-closed regressions.
- crates/market-client/src/http.rs: semantic success-response checks and two inline
  HTTP regression functions covering ten malformed responses.
- scripts/m8_smoke.py, CI and generated-Python-cache ignore rule: publish
  trustworthy verification status only after
  cleanup, test successful/failing report paths inline and run those units in CI.
- benchmarks/scenarios/large10m-bounded-segments.toml and results/2026-12-23/:
  explicit Large sizing variant, retained interrupted attempt and complete-run evidence.
- README, roadmap, testing, M4/M6 behavior docs and final verification / coverage /
  deployment snapshots: current commands, results, fixes and scope boundaries.

No dependency, public signature/error variant, binary encoding or network schema
changes are introduced. Existing error/validation policy is implemented consistently;
these corrections do not require a new material architectural decision or migration.
Existing ADRs 0011–0015 and prior protocol/durability decisions still apply.

## Milestone acceptance evidence

| Milestone | Verified scope | Actual evidence |
|---|---|---|
| M1 | Workspace, typed domain/errors, UUID v7, fixed point, config precedence/bounds, CI definition | Domain/protocol/config units and integration; fmt, Clippy, tests and release builds on Darwin and Linux |
| M2 | Local metadata, immutable scales/layout, partitions, physical columns, global ID offsets, exact values/no UUID payload | Registry/buffer/reader/writer inline units, m2 integration, randomized properties, m2_roundtrip example, Linux non-UTF8 directory rejection |
| M3 | Bounded actor/buffers/queues, committed prefixes, rotation, flush and restart | engine/active/memory/recovery units, m3 integration, injected flush/publication faults, process-exit recovery and m3_ingest example |
| M4 | Stable sealing, CURRENT, catalog, indexed projected RAM/raw reads, mmap, bounded snapshots/pagination | query/sealing/catalog/resources/mapped units, m4 integration and 32-case stable-reference property, m4_query example, new seal regressions |
| M5 | Independent Zstd frames/indexes, publication faults, pinning/cleanup, whole-segment retention/no resurrection | compression/maintenance/retention units and 16-case raw/compressed property, m5 integration, m5_maintenance example |
| M6 | REST/client operations, bounded admission/errors/paging, inspection, auth, health/metrics, graceful shutdown, OpenAPI | Client/server inline/TCP integration, ten malformed SDK response cases, 23 real CLI HTTP responses with OpenAPI 3.1 schema validation |
| M7 | Reproducible generator, reference-checked write/read/compression/mixed/REST workloads, actual resource/profile results | 23 final M7 cases plus retained baseline/intermediate/profile evidence (31 valid JSON artifacts); fresh release correctness smoke; completed supplementary Large variant below |
| M8 | Pinned multi-stage/non-root image, Compose, persistent volume/config, finite resources/logs, health, SIGTERM and docs | Fresh image build and 15-check actual Compose smoke on Linux/arm64; forced replacement keeps metadata, flushed rows and shutdown-flushed tail exactly once |

Functional requirement coverage by implementation/test area:

| Requirements | Evidence area |
|---|---|
| FR-001–003 | UUID v7/domain/registry units, metadata round-trip, idempotency/immutable-scale conflicts |
| FR-004–008 | Bounded append, partition math, late/out-of-order and multi-partition tests, row/size/age rotation |
| FR-009–012 | Exact column/index encodings, no UUID payload, committed-prefix faults, stable immutable sealing |
| FR-013–018 | RAM/raw/compressed projected reference comparisons, ties/overlap/pruning, catalog reconstruction and corruption failures |
| FR-019–023 | Worker limits, independent frames, CURRENT fault tests, pinned readers, strict cutoff/tombstones/no resurrection |
| FR-024–026 | REST/inspection inventory, external client, auth, health/metrics and exact-value TCP/schema checks |
| FR-027–030 | Scoped/manual flush and SIGTERM, TOML/env examples, request/response/query bounds, partial acceptance/error contracts |

Cargo metadata confirms market-types has no internal dependency and market-storage
has only market-types internally, with no HTTP/client/server/connector dependencies.
The server's market-client dependency is test-only. All six workspace packages are
implemented; no future placeholder service/database/WAL/ZeroMQ dependency appears.
Storage channels are bounded sync channels; the isolated documented read-only mmap
operation remains the sole production unsafe block. Test modules stay at source
file ends, enforced by the coverage script. All 16 documented method/path pairs
are present in OpenAPI. Historical benchmark JSONs parse and record successful,
non-timeout, reference-validated workloads; profiled timings remain diagnostic only.

## Executed commands and results

| Check | Result |
|---|---|
| cargo fmt --all -- --check | Passed, Darwin and Linux |
| cargo clippy --workspace --all-targets --all-features -- -D warnings | Passed, Darwin and Linux (Linux also --locked) |
| cargo test --workspace --all-features | Darwin: 195 passed; Linux: 196 passed; zero failures/ignored |
| cargo build --workspace --release | Passed, Darwin and Linux (Linux also --locked) |
| cargo run -p market-storage --example m2_roundtrip --release --locked | Passed, exact metadata/raw fixture |
| Same for m3_ingest, m4_query, m5_maintenance | All passed, committed/restart, snapshot/query and compression checks |
| cargo run -p market-bench --release --locked -- --config benchmarks/scenarios/smoke.toml | Passed, correctness only |
| scripts/m6_smoke.py with release server and documented validator | Passed: 23 actual HTTP responses, i64 projection, auth/cursor, OpenAPI/schema, SIGTERM |
| Fresh Docker build and scripts/m8_smoke.py | Passed: 15 deployment/persistence checks; unique project cleaned |
| scripts/coverage.py, independent unit/full profiles | Both passed |
| python3 -m unittest scripts.m8_smoke -v | 2 passed; success and verification/cleanup failure paths |
| Injected post-cleanup exception, real Compose before/after | Reproduced old misleading JSON ok; corrected JSON failed, exception preserved; both projects cleaned |
| Hosted GitHub Actions | Not run against these uncommitted changes |

Host toolchain: Rust/Cargo 1.99.1 on Darwin arm64. Linux checks ran in a disposable
Docker builder with the same pinned toolchain and copied source, configs mounted
read-only, 2 CPUs / 2 GiB / 256 PIDs; the container was removed on exit. Docker
Engine 29.5.2 / Compose 5.1.3, Linux/arm64 VM on Docker Desktop (kernel
6.12.76-linuxkit). The extra Linux test is registry startup rejection of non-UTF8
instrument names; it is platform-gated and is not counted as a missing Darwin test.
This is Linux VM execution, not native x86 hardware or a hosted GitHub run.

The full Linux command sequence was:

```sh
docker build --target builder -t mdse:final-builder -f infrastructure/docker/market-data-server/Dockerfile .
docker run --rm --cpus 2 --memory 2g --pids-limit 256 --mount type=bind,source="$PWD/configs",target=/build/configs,readonly mdse:final-builder sh -c 'cargo fmt --all -- --check && cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && cargo test --workspace --all-features --locked && cargo build --workspace --release --locked'
```

[Deployment JSON](deployment-final-2026-12-23.json) and
[report-status regression evidence](deployment-status-regression-final-2026-12-23.json) captures the actual runtime image,
platform/checks and cleanup. It checks effective UID 10001, PID 1, read-only root /
config, dropped capabilities, no-new-privileges, local port, readiness, auth, signed
i64/UTF-8/OpenAPI, clean stop and exact data after forced container replacement.
Only disposable project resources were removed; pre-existing user resources and
staged IDE changes were left untouched.

## Coverage

[Final coverage report](coverage-final-2026-12-23.md) and
[exact JSON counters](coverage-final-2026-12-23.json) supersede earlier current links;
historical milestone reports are preserved. Native normal suite: 195 tests,
143 library units; Linux has 196 / 144 due to the extra platform-specific unit.
Six property functions retain 4 × 96, 32 and 16 case settings.

| Production lines | Unit-only | Complete suite |
|---|---:|---:|
| Workspace | 6784/7392 (91.77%) | 6953/7505 (92.64%) |
| market-storage | 4586/4917 (93.27%) | 4640/4917 (94.37%) |
| market-client | 342/382 (89.53%) | 364/382 (95.29%) |

Profiles are explicitly cleaned between scopes. Inline tests, integration files
and examples are excluded from production denominators while their tests run.
No function/region/branch totals are claimed. Docker/Linux, external examples,
CLI/schema and performance runs are outside these host LLVM counters.

## Supplementary Large benchmark

[Supplementary report](../../benchmarks/results/2026-12-23/report.md) preserves
both the incomplete default-sizing attempt and the completed variant. The verifier
intentionally interrupted the original attempt after 507.45 s of slow synchronous
sealing (exit -15, not a timeout or proved engine failure); its last metadata sample
showed 1,694,503 committed rows. It is not counted as a complete benchmark pass.

The full variant uses 10m rows, 100000-row batches and 50000-row segments under
the same 256 MiB / 96 MiB engine budgets, plus a separate 256 MiB reference bound.
It passed raw/compressed/restart and sampled reference checks, accounting for all
10m stored rows in 201 selected generations. Process wall: **1386.33 s**; ingest
**11962.967 ack rows/s**, ack p99 **11099.688 ms** including automatic seals;
1000-row broad-range raw/compressed p50 **194.784 / 328.985 ms** (three samples).
Whole selected-generation ratio: **4.388065:1**, including offsets/indexes.
Peak process RSS: **269.203 MiB**, including generator/reference/native allocations
outside engine reservations. Raw/compressed restart: **154.762 / 41.603 s**.

These are not before/after speedup comparisons or representative-market capacity
guarantees. The original default sizing remains uncompleted. Throughput/query
hypotheses are not met here; range matches all 10m rows and scans 201 generations /
1401 blocks per read with no pruning. The report links prior pipeline profiles,
records exact hardware/config/OS counters and proposes bounded I/O/pruning/reuse
experiments. New Large per-function profiling, cold-device and physical I/O-byte
measurements remain unperformed. The original M7 matrix remains a dated snapshot.

## Remaining limits and next step

Hosted GitHub execution remains to be observed after the changes are reviewed /
committed; local equivalent commands are not represented as a hosted CI pass.
M7 initial throughput/tail goals remain workload-dependent and were not universally
met; existing profiles/proposed bounded next experiments remain valid. Stress 100m,
cold-device throughput/physical I/O bytes, long soak, remote-network/TLS, native
x86 deployment, real power-loss and backup-restore rotation remain unmeasured.
No uniform capacity, zero data-loss, exactly-once or unbounded-wait guarantee follows
from these tests. Retention can delete expired data, finite stop grace can expire,
and a persistent volume is not a backup.

No new milestone is defined after M8. Review these fixes, observe hosted CI on the
reviewed revision, then perform target-host operator acceptance with deliberate
retention/resource choices and a stopped-backup restore. Further performance work
and post-MVP services require separately agreed scope.
