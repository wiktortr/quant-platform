# M7 measured benchmark report — 2026-12-21

Historical M7 snapshot. A [supplementary final-verification report](../2026-12-23/report.md)
records the later completed Large variant and interrupted default-size attempt;
the original results and limitations below are preserved.

## Provenance and environment

Baseline engine commit: `35b6a4b143d76cc788e2c79ed23d33684bf04b39` (Completed M6).
The benchmark harness and scenarios are M7 working-tree additions. Baseline JSON
records an empty storage diff; final JSON records the optimized working tree.
[Engine patch](engine-optimization.patch) captures the two engine source changes,
including inline tests. Generator: `mdse-seeded-trades-v1`, seed 42 throughout.
Results are local experiments, not production capacity guarantees.

Apple M5 Pro, 15 physical/logical CPUs, 24 GiB RAM; macOS 27.2.1 arm64, APFS on
solid-state storage, Apple Fabric bus, reported volume capacity 994,610,155,520 B.
The OS returned no media model; no exact SSD model or physical throughput is
claimed. Rust/Cargo 1.99.1, pinned stable, ordinary release profile, no custom
RUSTFLAGS, encoded Rust flags, release opt/LTO override or build target environment.
Shared host, no affinity, power-state/background-load isolation or OS-cache purge.
Benchmark cases ran serially, before final quality/coverage runs.

Every JSON embeds the full default TOML, overrides, resolved options, source commit,
hardware and workload time; `*.stderr.txt` preserves time/phase output. Engine
budget 256 MiB, maintenance reserve 96 MiB, bounded queues, one compression worker,
retention disabled, hourly partitions, segment max 1m rows / 64 MiB (except overlap:
8192 rows), default block 8192. Data spans a boundary into multiple partitions;
all source rows remain exact i64 values and variable-width UTF-8 IDs. UUID identities
are deterministic v7. Details and commands: [runner documentation](../../README.md).

## Before/after experiments

| Experiment | Before | After | Observation |
|---|---:|---:|---|
| Warm raw ts+price, 1000 rows, p50 | 47.967334 ms | 0.720625 ms | 66.6× observed reduction |
| Same query, p99 (10 samples) | 61.066 ms | 0.852083 ms | Limited tail evidence |
| Mapping opens per query | 3010 | 16 | Reuse projected block; read timestamp block once |
| Whole Small process wall time | 9.71 s | 8.52 s | Includes ingest/seal/restart/probes |
| Compression publication including reopen | 3.093013 s | 1.056887 s | 2.93×; cached frame avoids index rescans |
| Compressed all-column 1000-row p50 | 2.019084 ms | 1.759125 ms | Same Small compression-1 workload |

Sources: [baseline](baseline-small.json), [final Small](final/small-final.json),
[query-cache-only compression](query-cache-only-compression.json),
[final compression-1](final/compression1.json). One unprofiled process per case;
no confidence intervals or independent-run distributions. Small uses ten timed
queries; most read cases five. Intermediate `optimized-small.json` is retained
for provenance, not substituted for the final measurement.

[Baseline profile](baseline-profile.sample.txt) shows repeated project_disk,
mmap/munmap and row reads. The query now charges and reads one timestamp block
once, verifies its CRC, and retains one selected-column block per query scan.
Columns are opened sequentially; no extra unbounded mappings/FD cache is retained.
[Compression profile before frame fast path](query-cache-only-compression-profile.sample.txt)
shows compression-index validation/read work. FrameReader now serves reads wholly
inside its one verified decoded frame without rescanning the index. Index/frame
validation, checksums, bounds and errors remain on the initial/miss paths. Format,
CURRENT, committed_rows, cursor semantics, public contracts and durability are
unchanged. See [ADR 0014](../../../docs/decisions/0014-m7-bounded-read-reuse.md).

## Final write/read matrix

All 23 cases exited successfully and checked every returned field against the
stable naive reference outside timed calls. Throughput is accepted rows divided
by summed API acknowledgment time, **including automatic flush/rotation/seal**,
not pure RAM throughput or end-to-end wall throughput. Ack p99 is per actual group;
the configured batch is an upper bound, particularly with uneven instruments.

| Scenario / raw artifact | Input rows | Batch ≤ | Instruments | Ack samples | Ack rows/s | Ack p99 ms | Raw/REST query p50 ms | Compressed query p50 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [small-final](final/small-final.json) | 100000 | 1000 | 1 | 100 | 120456 | 63.858 | 0.721 | — |
| [write-b1](final/write-b1.json) | 100000 | 1 | 1 | 100000 | 31126 | 0.041 | — | — |
| [write-b100](final/write-b100.json) | 100000 | 100 | 1 | 1000 | 113408 | 60.266 | — | — |
| [write-b8192](final/write-b8192.json) | 100000 | 8192 | 1 | 13 | 120200 | 71.313 | — | — |
| [write-b100000](final/write-b100000.json) | 100000 | 100000 | 1 | 1 | 863042 | 115.869 | — | — |
| [instruments10](final/instruments10.json) | 100000 | 8192 | 10 | 130 | 130432 | 67.646 | — | — |
| [instruments100](final/instruments100.json) | 100000 | 100000 | 100 | 100 | 7778 | 118.087 | — | — |
| [ordered](final/ordered.json) | 100000 | 1000 | 1 | 100 | 118946 | 63.987 | 0.515 | — |
| [late](final/late.json) | 100000 | 1000 | 1 | 100 | 127502 | 64.252 | 0.621 | — |
| [sync-flush](final/sync-flush.json) | 100000 | 1000 | 1 | 100 | 83519 | 92.500 | 0.841 | — |
| [positional](final/positional.json) | 100000 | 1000 | 1 | 100 | 119519 | 62.672 | 0.735 | — |
| [price-only](final/price-only.json) | 100000 | 1000 | 1 | 100 | 117660 | 63.806 | 0.799 | — |
| [all-columns](final/all-columns.json) | 100000 | 1000 | 1 | 100 | 119482 | 63.404 | 1.159 | — |
| [pruned-one-percent](final/pruned-one-percent.json) | 100000 | 1000 | 1 | 100 | 122267 | 61.660 | 0.495 | — |
| [compression1](final/compression1.json) | 100000 | 1000 | 1 | 100 | 119624 | 62.520 | 1.077 | 1.759 |
| [compression3](final/compression3.json) | 100000 | 1000 | 1 | 100 | 121269 | 61.957 | 1.225 | 1.942 |
| [compression6](final/compression6.json) | 100000 | 1000 | 1 | 100 | 116031 | 64.542 | 1.070 | 1.684 |
| [block512](final/block512.json) | 100000 | 1000 | 1 | 100 | 118255 | 63.462 | 1.246 | 2.229 |
| [read100k](final/read100k.json) | 100000 | 1000 | 1 | 100 | 120364 | 64.046 | 27.464 | 40.625 |
| [medium1m](final/medium1m.json) | 1000000 | 8192 | 1 | 123 | 10213 | 88.251 | 870.699 | 1894.918 |
| [mixed](final/mixed.json) | 100000 | 1000 | 10 | 1000 | 128513 | 18.923 | 0.760 | 1.020 |
| [rest](final/rest.json) | 100000 | 1000 | 1 | 100 | 108879 | 63.488 | 1.894 | — |
| [overlapping](final/overlapping.json) | 100000 | 1000 | 1 | 100 | 29824 | 296.802 | 44.535 | — |

Read targets are 1000 rows except read100k (100,000) and medium1m (1,000,000).
Those two full traversals each have one whole-query sample (13 and 123 page calls),
so their p50/p99 are not distribution estimates. write-* and instrument cases use
write mode and have no main query phase. Their RAM probe is still separate.
Overlapping has 13 examined generations and 13 blocks per 1000-row query;
2105 mapping opens/query reveal one-block-cache thrashing. Pruned-one-percent
matches 1165 rows in a central 1% time window and returns 1000: 12 blocks pruned,
one read and one generation examined per query, versus 14 blocks/two generations
for Small ts+price. Diagnostics are aggregate timed-call counts in JSON.

The isolated Small RAM probe is a single first append/flush/seal sample, not a
steady-state p99; its exact numbers are preserved in each JSON. Small main sealing
was 6.611 s, raw restart 0.409 s. Medium main final sealing was 11.249 s and raw
restart 4.219 s; these exclude the automatic seal already charged to ingest.
Medium ingest took 98.020 s including generation: among 123 acks, the **maximum
was 88,729.326 ms**, while p99 was 88.251 ms. This single huge stall explains
10,213 rows/s and is not visible in p99 alone.

## Compression and retained generations

Whole ratio = raw selected generation file lengths / compressed selected lengths,
including trade-ID offsets and all external indexes, excluding metadata/allocation
overhead. The per-column data ratios exclude offsets/indexes. Throughput below is
logical input MiB / publication+reopen seconds, not isolated codec throughput.
Compressed query rows/s is storage-call throughput, not validation/application time.

| Case | Whole ratio | Publish+open s | Logical MiB/s | Decode/query rows/s | Retired source MiB | Selected MiB | Index B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| compression1 | 4.258 | 1.057 | 7.022 | 567972 | 7.421 | 1.743 | 3584 |
| compression3 | 4.407 | 1.098 | 6.756 | 518513 | 7.421 | 1.684 | 3584 |
| compression6 | 4.443 | 1.087 | 6.827 | 589096 | 7.421 | 1.670 | 3584 |
| block512 | 4.003 | 1.351 | 5.501 | 445051 | 7.432 | 1.857 | 50176 |
| read100k | 4.258 | 1.092 | 6.796 | 2461533 | 7.421 | 1.743 | 3584 |
| medium1m | 4.348 | 9.892 | 7.597 | 527727 | 75.151 | 17.282 | 31744 |

Level-1 column data-only ratios: exchange_ts 7.869:1, price 5.072:1, quantity 12.719:1, receive_ts 7.869:1, side 3.711:1, trade_id 6.421:1.

Trade-ID offset arrays are not compressed; whole ratios account for their cost.
The generated prices/quantities/IDs compress easily; measured 4.00–4.44:1 is not
proof of the 2:1 goal on real market datasets. Peak tree and temporary lengths
below also include sorting/replacement generations. Raw sources were deliberately
pinned through compressed queries; sample retired bytes show observed cost, not
a promise that every compression job was pinned before it started. Mixed input
changes from initial data to initial+tail, so no whole before/after ratio is given.

## Concurrent and REST experiments

Mixed: ten uneven instruments, one writer, one reader, one compression worker,
100k initial rows, at most 100k tail writes, target overlap 2 s. The row cap ended
the observed overlap at **1.476656 s**: 100k tail rows, 1000 actual groups, 68,414
ack rows/s, write p99 45.991 ms. There were 140 queries begun during writer activity:
read p50 0.866625 ms, p95 63.005875 ms, p99 193.148041 ms, max 261.887917 ms.
Eleven compression jobs completed by the end, none pending. The +1-day tail leaves
the query reference stable and adds a partition; this is a short contention probe,
not a long-running saturation or retention experiment. Values were checked on
all reads; no query isolation claim beyond existing snapshot semantics is added.

REST: colocated localhost client/server, batch 1000, 100k rows; 108,879 ack rows/s,
ack p99 63.488 ms, 1000-row query p50 1.894458 ms (five samples). Includes SDK
serialization, HTTP, server/engine and response decode. Excludes generation and
DTO preparation; server/client share process resources. Server body, response,
connection and query limits remain active; no remote-network inference is made.

## Resource and I/O observations

Whole-process CPU/RSS include all phases, generator, reference, validation and RAM
probe. FD/space peaks are sampled lower bounds; 10 Hz requested is slower with
lsof. MiB = 1,048,576 bytes. Logical file lengths are not physical disk use.

| Case | Wall s | User / sys s | Peak RSS MiB | Minor faults | Peak FD ≥ | Peak tree MiB ≥ | Peak temp MiB ≥ |
| --- | --- | --- | --- | --- | --- | --- | --- |
| small-final | 8.52 | 1.38 / 5.85 | 9.86 | 2324 | 19 | 22.16 | 14.74 |
| write-b1 | 10.75 | 1.94 / 7.89 | 10.20 | 856 | 19 | 22.10 | 14.68 |
| write-b100 | 8.53 | 1.45 / 6.13 | 9.00 | 778 | 19 | 22.16 | 14.74 |
| write-b8192 | 8.37 | 1.42 / 6.05 | 10.58 | 879 | 19 | 22.16 | 14.74 |
| write-b100000 | 4.73 | 0.90 / 3.39 | 47.73 | 3257 | 19 | 20.22 | 12.80 |
| instruments10 | 7.77 | 1.20 / 5.00 | 13.94 | 1094 | 19 | 17.48 | 10.05 |
| instruments100 | 14.95 | 0.95 / 4.58 | 47.44 | 3238 | 19 | 15.10 | 9.95 |
| ordered | 8.36 | 1.44 / 6.14 | 9.64 | 1512 | 19 | 21.60 | 14.18 |
| late | 7.51 | 1.30 / 5.38 | 10.28 | 1627 | 19 | 17.57 | 10.15 |
| sync-flush | 8.84 | 1.44 / 6.04 | 9.89 | 1625 | 19 | 22.04 | 14.62 |
| positional | 8.28 | 1.42 / 5.97 | 9.08 | 783 | 19 | 22.07 | 14.65 |
| price-only | 8.30 | 1.43 / 5.97 | 9.84 | 1561 | 19 | 22.11 | 14.68 |
| all-columns | 8.35 | 1.43 / 6.01 | 10.11 | 2094 | 19 | 22.10 | 14.67 |
| pruned-one-percent | 8.28 | 1.43 / 5.98 | 9.48 | 1401 | 19 | 21.60 | 14.18 |
| compression1 | 9.61 | 1.80 / 6.80 | 10.20 | 2467 | 19 | 22.09 | 14.67 |
| compression3 | 9.60 | 1.82 / 6.76 | 10.14 | 2456 | 19 | 21.49 | 14.06 |
| compression6 | 9.57 | 1.85 / 6.76 | 10.20 | 2462 | 19 | 22.10 | 14.67 |
| block512 | 10.29 | 1.96 / 7.29 | 9.97 | 2281 | 19 | 21.77 | 14.33 |
| read100k | 9.72 | 1.92 / 6.82 | 11.95 | 5624 | 19 | 21.64 | 14.22 |
| medium1m | 129.00 | 25.48 / 95.22 | 33.28 | 312398 | 19 | 191.97 | 127.97 |
| mixed | 17.14 | 3.02 / 11.18 | 15.17 | 9147 | 19 | 24.43 | 10.00 |
| rest | 7.77 | 1.35 / 5.68 | 11.48 | 935 | 25 | 22.11 | 14.69 |
| overlapping | 5.00 | 0.86 / 2.79 | 10.77 | 130611 | 16 | 7.85 | 0.61 |

All final cases reported zero major faults and zero OS block input/output
operations. **Physical device read/write bytes and bandwidth were unavailable**;
these zeros describe the OS API counters, not absence of I/O. Profiles show reads,
seeks, mmap and munmap despite zero counters. Managed allocation samples are in
raw/compressed footprints, not peaks. Admission tests check configured leases;
RSS is neither a proof nor a measurement of the complete managed-memory maximum.
Native caches/allocator overhead, page cache, mappings and benchmark reference
memory are outside that budget. No claim of cold-disk throughput is made.

## Targets, bottlenecks and next experiments

- 100k rows/s hypothesis is met in some Small grouped cases, but missed for batch
  one (31,126), 100 instruments (7,778), synchronized flush (83,519), overlapping
  segments (29,824), Medium (10,213) and mixed tail (68,414). Large-batch 863,042
  rows/s has only one acknowledgment and a larger buffer; it is not a small-batch
  latency result. [Ingest sample](final-ingest-profile.sample.txt) shows actor/RPC,
  registry/file reads and flush work. Next: measure bounded registration caching,
  coarser admission/batching and active-buffer churn by instrument before changes.
- Small buffered p99 <1 ms holds for one-row groups (0.040792 ms), but not for
  batch100/1000 and larger groups once automatic flushes occur (~60 ms and above).
  The RAM-only probe is not steady-state evidence. [Medium profile](medium-ingest-profile.sample.txt)
  directly shows seal -> RawColumnReader.next_trade/read_row -> read/lseek.
  Next: benchmark sequential buffered raw decoding for validation/external merge,
  preserving run workspace bounds, stable ties and publication fault handling.
- Warm 1000-row median <10 ms holds for ordinary Small cases; overlapping segments
  fail at 44.535 ms. [Overlap sample](overlap-profile.sample.txt) shows repeated
  projected_block mapping/unmapping. Next: compare a strictly memory/FD-bounded
  multi-block LRU to the current single block under overlap and memory pressure.
  It is proposed, not implemented in M7. Mixed p99 193 ms also needs worker/read
  admission and I/O contention experiments, not an unqualified latency claim.
- 256 MiB configured managed budget remains enforced by reservations. The largest
  measured process RSS is about 48 MiB, but these finite workloads do not establish
  sustained RSS/page-cache bounds or prove every configured maximum is exercised.
- Compression exceeds 2:1 for this generator only. Next: representative captured
  traces with permitted data, varied ID entropy and block sizes, plus native codec
  CPU/RSS measurements separately from reopen validation and query decoding.

No profile-collected latency is used above. Sampling identifies stacks, not causal
per-function timing or proof of a statistically significant speedup. Read methods
are warm OS-cache measurements after one untimed warm-up; no cold/cold-like or
cache-purge trial was performed. Large 10m, Stress 100m, long soak, remote REST,
physical device I/O, controlled power-loss/disk-full performance, exhaustive matrix
cross-products and hosted Linux results remain unmeasured. Existing correctness
fault/property suites still run separately. These limitations are explicit target
and measurement gaps, not completed benchmark claims.

## Reproduction

```sh
cargo build -p market-bench --release --locked
python3 scripts/benchmark_suite.py --output target/bench/m7
python3 scripts/benchmark.py --config benchmarks/scenarios/overlap-profile.toml --output target/bench/overlap-profile.json --label profile --profile
python3 scripts/benchmark.py --config benchmarks/scenarios/medium-ingest-profile.toml --output target/bench/medium-profile.json --label profile --profile --profile-phase ingest --profile-delay-seconds 8
```

Reproduce the baseline in a separate checkout at the stated M6 commit with only
the M7 harness, workspace membership and scripts copied in (no engine patch),
then build release and run small.toml / profile.toml. The intermediate compression
comparison uses query.rs from M7 and compression.rs from M6. Never overwrite an
active user's checkout to reproduce it. Final engine changes and unit tests are
captured in the patch; final scenario configurations are embedded in every JSON.
