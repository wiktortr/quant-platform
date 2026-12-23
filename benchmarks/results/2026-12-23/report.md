# Final verification: supplementary Large dataset — 2026-12-23

Baseline source: 91504a6 (Completed M8) plus final-verification engine/client
error-handling and response-validation fixes. Generator v1/seed 42 and storage
workload logic are unchanged. The original [M7 report](../2026-12-21/report.md)
remains the dated Small/Medium matrix and profiling evidence; no original number
is replaced or retrospectively relabeled.

## Default-size attempt: deliberately interrupted

[Raw observation](large10m-default-aborted.json), [stderr/time output](large10m-default-aborted.stderr.txt)
and [verifier observation](large10m-default-aborted.observation.json) preserve the
original large10m.toml attempt: 10m intended input rows, batch 8192, default segment
max 1m rows / 64 MiB, 256 MiB managed budget / 96 MiB reserve, level-1 compression.
The verifier stopped only its identified benchmark process with SIGTERM after
507.45 s. The wrapper recorded exit -15, timed_out=false and no completed workload
JSON. This is **not a completed 10m correctness/performance result**, not a proved
engine failure, and not a one-hour timeout result.

The last manual metadata observation at 11:11:15 UTC summed 1,694,503 committed
CURRENT-selected rows, one sealed segment and one active segment; another segment
was sealing. This is a sampled filesystem observation, not an atomic engine query
or proof that all those rows were validated. The process used 488.9 s of user+system
CPU during 507.45 s wall time. Progress through synchronous external merging was
slow enough that the verifier projected the full default-size scenario could
exceed the selected one-hour budget. It intentionally preserved the incomplete
attempt and ran a separate segment-size variant. No throughput/percentile or
compression ratio is inferred from this incomplete output.

## Full 10m variant

[Completed raw result](large10m-bounded-segments.json) and
[stderr/time output](large10m-bounded-segments.stderr.txt): **passed**, exit zero,
no timeout, generator/reference checks passed. All 10m rows were accepted and
accounted for in both raw and compressed selected generations; reads returned
1000 rows per timed query and every returned field matched the naive reference.
Startup/reopen also validates complete committed prefixes and integrity. This is
not a full 10m-row generator-vs-query comparison.

Exact scenario: [large10m-bounded-segments.toml](../../scenarios/large10m-bounded-segments.toml),
10m rows, batch 100000, 50000-row segments, 256 MiB / 96 MiB engine budgets and
separate 256 MiB reference bound, seed 42, mixed timestamps, timestamp+price
projection, 1000-row warm-up/read target, three timed repetitions, block 8192,
level-1 compression, disabled retention and 600 s maintenance timeout. Small
segments fit one bounded sort run with the larger batch-sized buffer. This changes
both batching/buffer sizing and physical segmentation; it is **not a controlled
speedup comparison** with the interrupted default case or M7 Small/Medium.

Environment recorded in JSON: Apple M5 Pro, 15 physical CPUs,
24 GiB RAM, macOS-27.2.1-arm64-arm-64bit, APFS solid-state storage
(Apple Fabric, reported capacity 994,610,155,520 B; no media model),
rustc 1.99.1 (58cf8f9c3 2026-10-13), ordinary release build. Source baseline 91504a63e0e4cf70239c7d63ae6e2f2399818310;
[engine/client fix patch](verification-fixes.patch) captures the Rust working-tree
changes. No benchmark implementation/generator change was made.

| Metric | Actual result |
|---|---:|
| Accepted rows / selected generations | 10,000,000 / 201 |
| Batch upper bound / segment row bound | 100,000 / 50,000 |
| Ingest wall including generation | 839.220683 s |
| Accepted rows / summed acknowledgment time | 11962.967 rows/s |
| Logical bytes / summed acknowledgment time | 0.910328 MiB/s |
| Ack count / p50 / p95 / p99 / maximum | 100 / 9838.590 / 10850.158 / 11099.688 / 11854.880 ms |
| Final manual flush / synchronous seal | 0.406120 / 1.659202 s |
| Raw 1000-row query p50 / maximum, 3 samples | 194.783667 / 201.452500 ms |
| Compressed 1000-row query p50 / maximum, 3 samples | 328.984834 / 391.143458 ms |
| Raw / compressed restart, OS cache retained | 154.761872 / 41.602575 s |
| Compression publication including reopen/polling | 342.658170 s |
| Raw / compressed selected data+offset+index bytes | 798,010,421 / 181,859,289 B |
| Whole selected-generation ratio | 4.388065:1 |
| Retired source generation bytes while pins retained | 798,010,421 B |
| Raw / compressed external index bytes | 89,664 / 358,656 B |
| Managed allocation samples, raw / compressed | 10,610,048 / 15,171,080 B; not peaks |
| Process wall / user CPU / system CPU | 1386.33 / 316.93 / 1042.10 s |
| Process peak RSS | 282,279,936 B (269.203 MiB) |
| Minor / major faults, whole process | 106,855 / 9,713 |
| OS block input / output operations | 0 / 0; physical bytes unavailable |
| Sampled FD / tree / temporary length peaks | 21 / 980,265,526 B / 4,005,083 B; lower bounds |


Column data-only compression ratios (excluding offsets/indexes):

| Column | Original B | Encoded B | Data-only ratio |
|---|---:|---:|---:|
| exchange_ts | 80,000,000 | 10,474,003 | 7.637958:1 |
| price | 80,000,000 | 15,781,200 | 5.069323:1 |
| quantity | 80,000,000 | 6,299,133 | 12.700160:1 |
| receive_ts | 80,000,000 | 10,473,444 | 7.638366:1 |
| side | 10,000,000 | 2,692,097 | 3.714576:1 |
| trade_id | 387,919,149 | 55,779,148 | 6.954555:1 |

The managed sample is not RSS: the benchmark separately owns a 160m-byte reference
index allocation and native/allocator/mapping resources. Peak RSS above the 256 MiB
engine budget does not establish a managed-lease violation. Major faults are
whole-process counters, not a query-only cold-cache trial. No physical I/O rate
is inferred from zero OS block counters.

Initial 100k rows/s and 1000-row <10 ms goals were **not met** for this broad-range
Large case. Each timed query examines all 201 selected segments and 1401 blocks,
with zero time blocks pruned; raw mapping opens average 1011/query, compressed
1216/query. The requested range matches all 10m rows even though output is limited
to 1000. Bounded top-k selection scans matching timestamps and generation indexes.
This differs from a narrow, selective 1000-row range. Three repetitions provide
limited distribution evidence, not a robust p99 or confidence interval.

Acknowledgments include automatic synchronous seals, which dominate much of the
835.913 s active ingest timing. Prior same-pipeline [Medium sealing profile](../2026-12-21/medium-ingest-profile.sample.txt)
shows raw-reader seek/read work and the [overlap profile](../2026-12-21/overlap-profile.sample.txt)
shows repeated query mapping/projection work. These are historical diagnostic
profiles, not new Large per-function timing. Fresh Large profiling remains needed
to quantify each cost. Next bounded experiments: sequential buffered raw I/O for
validation/merge, min-time/top-k block pruning after verifying index integrity,
and controlled multi-block reuse/admission under overlap. None is silently
implemented here. This is an actual scaling limitation, not universal target
acceptance or an isolated Zstd codec-throughput claim.

## Boundaries and reproduction

```sh
cargo build -p market-bench --release --locked
python3 scripts/benchmark.py --config benchmarks/scenarios/large10m-bounded-segments.toml --output target/bench/large10m.json --label final-verification --timeout-seconds 3600
```

Measurements run after all native/Linux quality gates, coverage, examples and
Docker/schema checks have finished; no builds/tests run concurrently. Shared-host
load, power state and CPU affinity remain uncontrolled. No profile is attached to
the numerical full run. Each JSON records environment, exact scenario/defaults /
overrides, actual options, timing/resource scopes and source commit/diff context.
Small metadata/status reads used to monitor progress are not workload queries.

Acknowledgment timings include synchronous automatic flush/seal; generation is
excluded from acknowledgment timing but included in ingest wall time. Reads get
one untimed warm-up; OS cache is retained, including across restart. Validation
runs outside query timing and compares every returned field against the sorted
independent reference. The 1000-row target is sampled from the 10m dataset; this
is not an exhaustive 10m-row query or a long-duration mixed/retention soak.

Ratios include selected generation data, trade-ID offsets and all external indexes,
excluding metadata/allocation overhead. Retired raw generation bytes and temporary
file-length peaks are reported separately. Compression publication includes reopen
validation and polling, not isolated codec CPU throughput. Process RSS/CPU/faults
include generation/reference/all phases; engine reservations exclude benchmark
reference/native/allocator/page-cache costs. FD/space peaks are sampled lower bounds,
with 10 Hz requested sampling slowed by OS tools. Physical I/O bytes remain
unavailable; OS block counters do not imply absence of reads/writes. This synthetic
compressible dataset does not establish real-market compression or capacity.

The default-size attempt remains incomplete. Stress 100m, cold-device throughput,
long soak and physical power-loss remain unmeasured; existing M7 target deviations
and stack evidence remain part of the final limitations. A successful smaller-
segment variant does not establish the performance of default segment sizing.
