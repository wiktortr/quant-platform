# Test and Quality Requirements

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

## 1. Unit tests

- UUID v7 parsing, version and canonical path validation.
- Instrument metadata serialization.
- Idempotent registration and scale conflicts.
- Fixed-point bounds and timestamp parsing.
- Partition calculations, UTC and boundary conditions.
- Negative timestamps and arithmetic overflow.
- Column buffer alignment.
- Fixed-width data encoding.
- Variable-width trade-ID offsets and UTF-8 validation.
- Sparse time index filtering.
- Integrity checksums.
- Compression index offset arithmetic.
- Configuration precedence and validation.
- Segment lifecycle transitions.
- Retention cutoff behavior.

## 2. Integration tests

- Register instrument, write trades, read trades.
- Reject writes to unknown instruments.
- Write and read multiple instruments independently.
- Write a batch spanning several partitions.
- Late and out-of-order records.
- Equal timestamps and deterministic ordering.
- Read accepted records from active buffers.
- Read immediately before and after flush.
- Seal a segment and establish sorted order.
- Verify identical row alignment after stable sorting.
- Read historical raw segments with mmap.
- Read compressed columns.
- Query selected columns.
- Reconstruct catalog after restart.
- Query with overlapping segments.
- List partitions and segments through REST.
- Inspect compression and column statistics.
- Cursor validation and stale cursor handling.
- Verify retention never deletes non-expired data.
- Verify retention rejects expired writes.
- Environment variable overrides.
- Graceful shutdown.
- Second writer process cannot acquire the same directory.

## 3. Crash and fault injection tests

Inject a failure at every significant write boundary:

- After one column append.
- After every column append but before index publication.
- After time.idx append.
- After integrity.idx append.
- Before segment.meta replacement.
- After segment.meta replacement.
- During RAM-to-disk visibility handoff.
- During segment sealing.
- During compressed generation creation.
- Before CURRENT update.
- After CURRENT replacement.
- Before catalog update.
- During retired generation cleanup.
- During retention retirement.

After restart:
- Previously valid sealed generations remain readable.
- Uncommitted tails are not returned.
- Malformed committed prefixes are reported explicitly.
- Exactly one CURRENT generation is visible.
- Unpublished generations are not mixed into reads.
- Retired directories are not resurrected.

Simulate disk full, short/truncated files and failed filesystem calls.

A process-kill test is not a real power-loss test.
Document the difference.

## 4. Concurrency tests

- Concurrent read and write.
- Read while flushing.
- Read while sealing.
- Read while publishing compressed generation.
- Read while retention retires a segment.
- Slow reader pins an old generation.
- Multiple compression scheduling attempts for one segment.
- Retention and compression race.
- Memory pressure with pending flush.
- Queue backpressure.
- Shutdown while writes and maintenance are active.
- Inspection endpoint consistency under mutations.

Assert that storage representation changes do not introduce
duplicate or missing rows in a single snapshot.

## 5. Property-based tests

Recommended: proptest.

Generate randomized trades, partition widths, block boundaries,
variable-length IDs and query ranges.

Validate:
- Raw encode/decode round-trip.
- Compression/decompression round-trip.
- Indexed query equals naive reference filtering.
- Stable sorting preserves all row fields.
- Column projection equals projection of full result.
- Partition boundaries assign each row exactly once.
- Variable-width offsets never reference outside files.
- Reader rejects malformed offsets and metadata.
- Parser never panics on arbitrary malformed input.

For equal timestamps compare using the documented tie-breaking rule.

## 6. REST API tests

- Valid and invalid registrations.
- Batch limits and body limits.
- Fixed-point and timestamp strings preserve exact i64 values.
- Unknown instrument and segment errors.
- Partial write error shape.
- Rejected expired trades.
- Query column selection.
- Bounded responses and cursors.
- Segment filtering and statistics.
- Authentication.
- Health and readiness transitions.
- Corrupted-segment error propagation.

## 7. Resource tests

- Managed allocations remain bounded under sustained load.
- File descriptor and mmap counts stay within configured limits.
- Compression does not consume all writer progress resources.
- Query execution cannot exhaust memory with one oversized range.
- Malformed frame metadata cannot trigger unbounded allocation.
- Repeated creation of sparse instruments does not create
  uncontrolled active buffers or maintenance tasks.

## 8. Continuous integration

Required checks:

    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    cargo test --workspace --all-features
    cargo build --workspace --release

Build the Docker image in CI.

Run small benchmark smoke tests where practical.
Do not run full stress workloads on every commit.

Preferred libraries:
- tempfile
- proptest
- criterion
- reqwest for HTTP integration tests

## 9. Test environment

Use temporary data directories and a controllable clock for
retention and scheduling tests.

Do not rely on fixed historical timestamps remaining in retention.

Tests must not require external exchanges or network account access.

Record which tests passed, failed or could not be executed.

## 10. Implemented M2 verification

Run `cargo test -p market-storage --all-features` for the registry, partition,
buffer and raw-column tests. Run `cargo run -p market-storage --example
m2_roundtrip --locked` for a disposable filesystem example.

`crates/market-storage/tests/m2.rs` covers metadata restoration, idempotency,
scale conflicts, layout compatibility, canonical paths, bounded buffers,
exact little-endian payloads, malformed columns/offsets/UTF-8, symlinks,
metadata limits and file-lock exclusion (including a separate child process).

`crates/market-storage/tests/properties.rs` runs 96 cases per property for
arbitrary trade round-trips, partition math against an i128 reference,
malformed offsets and malformed segment metadata. These tests use temporary
roots and need no exchange or account access. They do not simulate power loss
or test a committed write protocol; those checks belong to later milestones.

## 11. Unit tests and coverage

Component unit tests live at the end of the source file in a
`#[cfg(test)] mod tests { ... }` block (for example src/buffer.rs). Run them independently:

```sh
cargo test -p market-storage --lib --all-features
```

Coverage is measured separately for library unit tests and the complete suite,
using unique LCOV source-line counters and excluding test files, inline unit
modules and examples from the reported production-code totals:

```sh
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.9.4 --locked
python3 scripts/coverage.py
```

Open `target/coverage/unit/html/index.html` or `target/coverage/full/html/index.html`.
JSON, raw/filtered LCOV and missing-line reports are saved alongside the HTML
directories. Test modules must remain the final item in the source file; the
runner rejects code following a test module to avoid excluding production code.
The [current final coverage report](reports/coverage-final-2026-12-23.md) contains the
actual results, scope, platform differences and remaining gaps. The current
report measures unique production lines, without function/region/branch totals.

## 12. M3 verification

Inline unit tests in engine.rs, active.rs, index.rs, memory.rs and recovery.rs
cover admission, reservations, scheduler/rotation and flush boundaries. tests/m3.rs
covers restart, corruption, CURRENT selection, concurrent submitters, failed
shutdown and process exit without destructors. Phase fault tests inject a
StorageFull I/O error after each column/index/publication boundary. This does
not simulate actual power loss. See the [M3 report](milestones/m3.md).

Coverage explicitly calls cargo llvm-cov clean --workspace before each scope;
unit-only profiles cannot inherit integration/CLI counters from earlier runs.

## 13. M4 verification

Inline unit tests cover stable external merging, publication fault boundaries,
disk planning, memory/FD/mmap admission, physical generation pinning, cursor and
projection validation, and safe retired cleanup. Integration tests exercise
RAM/disk prefix visibility, overlapping segments and timestamp ties, selected
column corruption, index corruption, concurrent append/flush/seal readers,
shutdown ownership, restart and bounded pagination. A 32-case property compares
randomized out-of-order data against a naive stable reference across RAM, flush,
seal and restart in addition to the earlier property suites. See the
[M4 implementation report](milestones/m4.md) for measured results.

## 14. M5 verification

Unit tests remain inline in compression.rs, maintenance.rs, retention.rs,
engine.rs and memory.rs. They exercise exact index encoding, invalid frame bounds,
CRC/truncation errors, whole-generation byte/block preservation, publication fault
boundaries, scheduling eligibility, queue/thread admission, shared disk plans,
strict retention cutoffs, persistent markers, pinned disk/RAM views and competing
retention/compression. A 16-case inline property compares randomized raw and
compressed queries, old/new pagination revisions and readers after retirement.

The M5 integration suite covers automatic two-worker bounded scheduling,
projection, pagination, compressed restart, corruption of an unselected column,
startup retention/no resurrection, whole-batch expired-write rejection and
shutdown with maintenance. Run the disposable `m5_maintenance` example for a
correctness smoke check. See [M5 report](milestones/m5.md) for measured results.

## 15. M6 verification

Inline units live in the changed source files: wire/client DTO and request/response
checks, HTTP route/auth/error/cursor tests, bounded admission/timeouts, corruption
readiness, inspection/RAM extrema and scoped flush, and runtime root release.
Client unit tests use scripted local HTTP peers; full API integration tests use
real TCP with the external client, including compressed/RAM reads, retention,
redirect/oversize rejection, metrics, OpenAPI and graceful restart.

Run `python3 scripts/m6_smoke.py` after building the workspace for a disposable
real-CLI/SIGTERM check. [M6 runtime documentation](m6-rest.md) includes the optional
OpenAPI 3.1 validator setup used for actual response-schema checks. Both unit-only
and complete coverage now require localhost socket permission. Hosted CI discovers
these tests; Docker validation remains M8. See the [M6 report](milestones/m6.md).

## 16. M7 verification

Inline query/compression units verify charged block reuse, exact projected values,
corruption rechecks, malformed offsets/frame ranges and scarce-budget lease release.
Inline market-bench units exercise deterministic generation, bounded statistics/
configuration, stable reference checking, raw/compressed/reopen, bounded concurrent
writes and loopback REST paging/shutdown. The final workspace run passes 189 tests,
including 137 library units; both independently cleaned coverage scopes pass.

CI runs `cargo run -p market-bench --release --locked -- --config
benchmarks/scenarios/smoke.toml` as a correctness smoke without timing thresholds.
The [measured 23-case campaign](../benchmarks/results/2026-12-21/report.md) is separate
from instrumentation and validates every returned field, rather than inflating
coverage with performance runs. Reproduction, options, boundaries and unmeasured
cases are in [benchmarks/README.md](../benchmarks/README.md). See the [M7 report](milestones/m7.md).

## 17. M8 verification

Inline units at the end of server src/lib.rs validate the development/production
examples, non-loopback token requirement, synchronized flush/seal, unchanged daily
partitioning, retention selection, no token in debug configuration and environment
path/port precedence. Production runtime behavior is unchanged.

`python3 scripts/m8_smoke.py --image mdse:local` uses the server image and a separately built market-event-console:local image
with the real Compose file in a uniquely named disposable project. It checks
non-root PID 1, health/authentication, read-only root/config, dropped capabilities,
localhost publishing, i64/UTF-8 values, OpenAPI, manual flush, zero-exit SIGTERM and
exact metadata/rows after forced container replacement. Cleanup removes only the
generated project's containers/network/volume. The [M8 report](milestones/m8.md)
records actual results/platform; no power-loss/remote TLS claim follows from it.

CI now builds the Docker image and executes the deployment smoke in addition to
Rust gates and benchmark correctness smoke. Separate unit/full LLVM coverage uses
clean profiles and excludes inline test modules as before. Docker smoke is outside
LLVM instrumentation. See the [M8 coverage report](reports/coverage-m8-2026-12-23.md).

## 18. Final M1–M8 verification

Four additional inline regressions cover an unknown-instrument seal without
poisoning owner availability, genuine sealing failure still preventing writes,
metadata identity/scales/page bounds in SDK responses and exact successful write
acknowledgments. Three regression functions demonstrably failed before the fixes;
the genuine-storage-failure case additionally guards against weakening fail-closed
handling. Production format, API shapes and durability semantics are unchanged.

The [final verification report](reports/final-verification-2026-12-23.md) maps all
milestones/functional requirements to evidence and records fresh native/Docker,
OpenAPI/schema, example, benchmark and independent unit/full coverage checks.
Historical milestone reports remain dated snapshots. Hosted GitHub execution,
physical power-loss and cold-device performance are distinct from these checks.

The deployment script also has two colocated Python units, run with
`python3 -m unittest scripts.m8_smoke -v`. Success is published only after both
verification and cleanup; verification/cleanup exceptions are saved as failed and
propagated. Real Compose runs reproduced the old misleading JSON success and the
corrected failed status after an injected post-cleanup exception. CI runs these
units before building the image. They are outside Rust LLVM coverage totals.

The completed Large variant and deliberately interrupted default-size attempt are
preserved in the [supplementary benchmark report](../benchmarks/results/2026-12-23/report.md).
They do not change Rust test counts or inflate coverage counters.

## 19. M9 acceptance

Run every [T01–T11 scenario](candles-v3/acceptance.md) in isolated roots.
Use scales 2 and 0, controlled UTC starting 2026-12-17 00:01:01 and 5s lateness.
Feed [unordered trades](candles-v3/examples/trades.json) and compare
[expected values](candles-v3/examples/expected.json) through 04:00:05.
Test [direct import](candles-v3/examples/direct.json) separately before hybrid.

- T01–T03 cover revision conflicts, independent intervals, direct retries,
  visibility before flush and clock-only closure without empty windows.
- T04–T06 exercise checked sums, ties, replay after compression, duplicate IDs
  and correction. The repaired first minute has low and close 9800, volume 12,
  delta 3 and five executions. The second minute remains unchanged.
- T07 selects 50 then 10 after coverage confirmation. Never return 60.
- T08 interrupts both sides of CURRENT and the gap between trade flush and
  derived publication. Exercise retention holds and unsafe replay refusal.
- T09–T10 cover stale cursors, inspection, external corrections, OpenAPI, SDK behavior,
  stopped workers, concurrent reads and exhaustion without lost intervals.

Test [fresh initialization and restart](deployment.md) and rejection of an
unsupported version without data modification. Run workspace gates, existing
authentication regressions, CI and Compose checks. Use synthetic provider
requests without an external service. Report actual evidence.

### T11 — ZeroMQ through the console

Use a real PUSH/PULL pair and capture bounded stdout with deadlines. Start
a controlled clock at 00:00:30 UTC, hold flush and submit the first two
[fixture trades](candles-v3/examples/trades.json) with receive times adjusted
to the clock. Expect two trade events, six open updates across 1m, 1h and
4h, then three closed events by 04:00:05 with no further trades. Check
intermediate volumes 4 and 6, final open 10000 and close 10500 in every
interval. Assert exact decimal strings, full statistics, ordering per UUID
and one JSON object per line. Exercise the remaining [T11 cases](candles-v3/acceptance.md)
and confirm no duplicate notifications from flush or compression.

Test receiver absence, slow stdout, bounded retries, pressure recovery,
oversized and invalid frames, partial acceptance and shutdown timeout.
Check rejected records produce no messages. Repeat the normal flow in CI
with both Compose services. Distinguish socket sends from observed stdout.

### Reproduce M9 locally

```sh
cargo test -p market-storage --test m9
cargo test -p market-data-server --test rest
cargo build --workspace --release --locked
python3 scripts/m9_smoke.py
python3 scripts/m9_pressure.py
python3 -m unittest scripts.m8_smoke -v
MARKET_API_TOKEN=build SYNC_PASSWORD=build LIVE_PASSWORD=build MDSE_IMAGE=mdse:m9-local docker compose -f infrastructure/compose/compose.yaml build market-data-server market-event-console
python3 scripts/m8_smoke.py --image mdse:m9-local
```

The Python checks need loopback sockets. The pressure test uses an eight-frame
queue and delays startup of the consumer. The benchmark runner has a separate
configuration and never uses an operator's data directory.

## M10 acceptance

After a release build, use Python 3.11+, pyzmq 27.3.0, websockets 17.4 and Docker.
Run python3 scripts/m10_smoke.py with a disposable PostgreSQL 17 container.
The test uses local WS and HTTP fixtures. It explicitly runs the PostgreSQL-only
shared CLI and REST selection on the real migrated schema with a current fixture timestamp.
Run python3 scripts/m10_ingest.py for both transports, backpressure, event counts
and recovery from a blocked partition. Run python3 scripts/m10_faults.py to
exercise subscription refusal, 30 seconds without feed heartbeats, PostgreSQL
and MDSE restarts, policy expiry and gap reporting after sync recovers.
The Compose test (sh scripts/m10_compose.sh)
uses the four locally built images from compose.yaml and creates disposable full and dev projects. It checks standalone migration, reader access, replacement and the binaries in each image.
For measurements run scripts/m10_bench.py, scripts/m10_services_bench.py
scripts/m10_close.py and scripts/m10_matrix.py individually with Python.
Do not run the matrix alongside a build or disk-intensive test. Each mode
uses a separate database and engine directory. To repeat an interrupted mode
use --mode 0 or --mode 1. Concatenate only complete mode outputs. Validate
the published JSON Lines with python3 scripts/m10_report.py. Compare the
[acceptance matrix](kraken-m10/acceptance.md) to the
[validation notes](milestones/m10.md) before declaring completion.

## M11 implementation and remaining acceptance checks

[CATALOG-01–36](catalog-m11/acceptance.md) supplement T01–T11 and K01–K16.
Preserve the M10 baseline and explicitly test the changed startup, authentication
and registry behavior. Include failpoints, rollback, SQL isolation, both Compose
variants, IDE profiles and HTTP/SDK/OpenAPI parity. See [local checks and remaining coverage](catalog-m11/runbook.md). The Rust catalog test requires a populated PostgreSQL fixture and is invoked by scripts/m11_smoke.py after the workspace suite.
