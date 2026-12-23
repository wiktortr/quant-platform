# M7 workload runner

Build and run from the repository root, using the pinned stable toolchain:

```sh
cargo build -p market-bench --release --locked
cargo run -p market-bench --release --locked -- --config benchmarks/scenarios/smoke.toml
python3 scripts/benchmark.py --config benchmarks/scenarios/small-final.toml --output target/bench/small.json --label local
python3 scripts/benchmark_suite.py --output target/bench/matrix
```

The executable measures the synchronous storage library directly. Only `mode =
"rest"` uses loopback HTTP and the external client, with authentication disabled
for this disposable local server. The server/storage crates keep their existing
dependency boundaries. CI runs only the correctness smoke, without timing gates.
Python uses the standard library and `/usr/bin/time`; macOS adds sysctl, diskutil,
lsof and optional sample, Linux uses /proc and common system tools. Platform data
that is unavailable is left absent/null. Full Linux measurement is not verified here.

The runner creates and removes its own temporary data root. A direct executable
`--root EMPTY_DIRECTORY` preserves generated data for inspection and rejects a
nonempty root; it never clears existing data. The optional TOML is at most 64 KiB,
rejects unknown fields and inherits `Options::default()` for missing fields.
Engine configuration is embedded as defaults plus overrides in each JSON result.
Benchmark configuration does not read MARKET__ environment overrides.

## Generator and bounds

`mdse-seeded-trades-v1`, seed 42 in the checked-in scenarios, generates each row
from its input ordinal. Deterministic canonical UUID v7 identities have price /
quantity scales 8 / 6. With multiple instruments, instrument zero gets about 70%
of rows and others share 30%. Timestamp groups of three include duplicates;
`mixed` makes about 10% up to 5 s late and `late` about a third up to 120 s late.
There are 64 repeated prices, eight positive quantities, all sides, and unique
variable-length UTF-8 IDs with 0–48 padding bytes. This is synthetic and relatively
compressible, not an exchange trace or a guarantee of representative compression.
Retention is explicitly disabled. No external service or account is required.

Rows are streamed in bounded groups. Reference indices are capped separately
(default 256 MiB, conservative 16 bytes per input row); queries compare every
returned field against an independently sorted `(timestamp, input ordinal)`
reference. Validation runs outside timed calls. Latencies use a deterministic
reservoir capped at 100,000 samples and nearest-rank percentiles. Actual request,
page, row and sample counts are included; do not interpret a one-sample p99 as a
tail estimate. A paginated read stops after reaching its requested count and can
return up to one page beyond it; the actual count is reported.

Bounds include 1–100 million input rows, 1–100 instruments, batch up to 100,000,
query target up to 1 million, page up to 100,000, repeats 1–100 and block up to
65,536. Mixed writes are limited by both 1–60 s and at most 1 million tail rows
(default 2 s / 100,000); the row cap can end overlap early. Tail timestamps shift
by one day, keeping the read reference stable while writes and compression run.
Engine allocations use the configured shared budget (256 MiB default with 96 MiB
maintenance reserve); generator/reference/response/native allocations are outside
that engine budget and are represented in whole-process peak RSS.

## Scenarios and timing

`campaign.json` lists the 23 measured final scenarios. It covers Small (100k) and
Medium (1m), batch 1/100/1000/8192/100000, 1/10/100 instruments, three orderings,
synchronized flush, mmap/positional, three projections, time pruning, overlapping
segments, raw/compressed/restart reads, Zstd 1/3/6, block 512/8192, mixed load and
REST. Run a subset with `--cases small-final compression1 mixed rest`.
`large10m.toml` retains the original default-size Large scenario outside the fast
campaign. Final verification deliberately interrupted that slow attempt after
507.45 s and preserved the incomplete observation. The separate
`large10m-bounded-segments.toml` completed all 10m rows with 100000-row batches /
50000-row segments under the same engine budget. See the [supplementary report](results/2026-12-23/report.md)
for both attempts, exact differences and unmet targets. It is not a controlled
speedup comparison. Reproduce the full variant separately with the wrapper's
`--timeout-seconds 3600`. Stress requires explicit larger reference memory and
resource/time planning and remains unmeasured.

The RAM probe accepts up to 1000 rows into an isolated buffer, then separately
measures flush and synchronous sealing; these are single samples. Main ingest
acknowledgments include any triggered automatic flush/rotation/seal. They exclude
generation; wall ingest includes generation/grouping. Reported throughput divides
accepted records by summed acknowledgment duration. Multi-instrument groups can
be smaller than the configured batch upper bound. Large batches change buffer
capacity to fit (8192 rows/4 MiB normally, max(batch,8192)/32 MiB for batch >8192).
Buffered acknowledgments do not promise crash durability. Synchronized scenarios
set sync_on_flush; sealing/publication remain synchronous per existing semantics.

Read times include the storage call, not reference validation. Each range gets
one untimed warm-up, followed by the configured repetitions. Paginated query time
is the sum of page-call durations, not application think/validation time. Restart
is timed separately with the OS cache retained. **No true cold-cache claim** is
made; fresh roots and reopen are not cold-cache controls.

Compression timing includes opening/revalidating raw generations, background
publication and polling; mixed mode additionally includes the concurrent workload.
It is not isolated codec CPU throughput. Raw snapshots are pinned just after
opening the compression-enabled owner; recorded retired-generation lengths show
the observed retention cost. Selected-generation footprints include data, trade-ID
offsets and external indexes, excluding metadata and filesystem allocation overhead.
Per-column codec ratios exclude offsets/indexes and are labeled separately. Mixed
mode changes the row set, so its before/after totals are not a compression ratio.
REST timing includes serialization, HTTP, server/engine and response decoding;
input generation/DTO construction is excluded. It measures the colocated client
and server together, not a remote network or server-only RSS.

## Resource counters and profiling

The wrapper writes JSON, stderr/time output, and optionally a one-second macOS
sample profile. Whole-process CPU, faults and peak RSS include generation,
reference checking, restart, all phases and the RAM probe. 10 Hz requested sampling
is slower with lsof and records lower-bound peaks for file descriptors, file lengths
and temporary `.tmp` files; short peaks can be missed. File lengths are logical
bytes, not allocated disk blocks. OS block-operation counters are not physical
bytes; zero counters do not imply zero I/O. Physical device I/O bandwidth/bytes
are unavailable in the recorded environment and remain null.

```sh
python3 scripts/benchmark.py --config benchmarks/scenarios/profile.toml --output target/bench/profile.json --label profile --profile --profile-phase raw_queries
python3 scripts/benchmark.py --config benchmarks/scenarios/medium-ingest-profile.toml --output target/bench/seal-profile.json --label profile --profile --profile-phase ingest --profile-delay-seconds 8
```

Profiled runs are diagnostic only and excluded from performance comparisons.
The wrapper defaults to a 600 s timeout (`--timeout-seconds` 1–3600). Measurements
should run serially without coverage, compilation or other workloads. Shared-host
noise, power state and cache state are uncontrolled. The [actual report](results/2026-12-21/report.md)
contains configuration, counters, samples, profiles, target misses and proposals.
