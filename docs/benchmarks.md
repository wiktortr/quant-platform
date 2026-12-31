# Benchmark Specification

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

## 1. Principles

Correctness must be established before performance optimization.

Benchmark the storage library independently from HTTP transport.

Use release builds, reproducible data and documented configurations.

Preferred tools:
- Criterion for microbenchmarks.
- Dedicated Rust executable for sustained/stress workloads.
- OS-level CPU, memory, disk and page-fault measurements.

Do not report invented benchmark results.

## 2. Test datasets

| Dataset | Rows |
|---|---:|
| Small | 100,000 |
| Medium | 1,000,000 |
| Large | 10,000,000 |
| Stress | 100,000,000 |

Stress is optional and resource-dependent.

Use deterministic seeded generation with:
- Multiple UUID v7 instruments.
- Realistic uneven instrument activity.
- Irregular event timestamps.
- Repeated prices and quantities.
- Variable trade-ID lengths.
- Duplicate timestamps.
- Late and out-of-order trades.

Benchmark timestamps must be compatible with retention or
retention must be explicitly disabled.

Publish generator version and seed.

## 3. Write benchmark matrix

| Scenario | Variants |
|---|---|
| Batch ingestion | 1, 100, 1000, 8192, 100000 rows |
| Instruments | 1, 10, 100 |
| Ordering | Ordered, mixed, late trades |
| Write interface | Storage library, REST |
| Durability | Buffered, periodic synchronized flush |
| Maintenance | Disabled, compression enabled |
| Duration | Short microbenchmark, sustained workload |

Measure separately:
- RAM acceptance.
- Disk flush completion.
- Synchronized disk publication.
- Segment sealing and sorting cost.

## 4. Read benchmark matrix

- 1000, 100000 and 1000000 rows.
- Recent buffered rows.
- Raw immutable segments.
- Compressed segments.
- Multiple partitions and overlapping segments.
- Single-column projection.
- Timestamp plus price.
- All columns including variable-width IDs.
- mmap versus buffered/positional I/O.
- Warm cache versus cold or documented cold-like cache.
- Concurrent writes and reads.
- Concurrent compression and reads.
- With and without relevant time-index pruning.

Use a defined query range and selectivity.
Record how many candidate segments/blocks were examined.

Validate sampled results against a reference scan.

## 5. Compression benchmark matrix

- Zstd levels 1, 3 and 6.
- Different block sizes.
- Per-column compression ratio.
- Whole-segment logical-to-physical ratio.
- Compression and decompression throughput.
- CPU and peak memory.
- Impact on ingest and query latency.
- Temporary disk-space amplification.
- Cost of the retained source generation.

Do not compare ratios that exclude trade ID offsets or indexes
without clearly labeling the measurement boundary.

## 6. Metrics

- records/s and MB/s.
- p50, p95 and p99 latency.
- CPU wall-clock and process time.
- RSS and peak RSS.
- Controlled engine allocations.
- Page faults.
- Disk throughput and I/O operation counts.
- File descriptor count.
- Catalog build/startup time.
- Index size.
- Compression ratio.
- Background maintenance duration.

## 7. Initial performance goals

These targets are hypotheses, not acceptance guarantees.

| Metric | Initial target |
|---|---|
| Buffered library throughput | 100,000 trades/s |
| Small buffered batch p99 | Below 1 ms |
| Warm range query, 1000 rows | Below 10 ms |
| Managed memory budget | 256 MiB default |
| Compression ratio | 2:1 on representative datasets |

Any failure to meet a target requires a measured explanation,
profiling evidence and proposed next optimization.

Do not optimize at the cost of correctness or unbounded memory.

## 8. Required benchmark report

Include:
- Git commit.
- Date.
- Rust version and build options.
- OS and filesystem.
- CPU and RAM.
- Storage hardware.
- Configuration.
- Dataset characteristics and seed.
- Workload duration.
- Batch sizes and concurrency.
- Cache method.
- Durability policy.
- Numerical results and units.
- Limitations and bottlenecks.

Store actual results under benchmarks/results/.
Update the README with reproducible commands.

## 9. Implemented M7 experiments

The [release runner](../benchmarks/README.md) implements deterministic seeded
bounded storage-library workloads, a separate REST path and serial OS resource
capture. The [actual report](../benchmarks/results/2026-12-21/report.md) contains
23 final Small/Medium cases, baseline/intermediate measurements, samples, exact
configuration and explicit target misses. Every returned field is reference-checked.
CI uses only the small correctness smoke; there is no machine-independent timing
threshold. [ADR 0014](decisions/0014-m7-bounded-read-reuse.md) records measured,
bounded query/frame reuse without format/API/publication changes.

The matrices above remain the broader experiment specification. This local report
does not claim an exhaustive cross-product. Final verification added a completed
10m-row Large variant and preserved an interrupted default-size attempt in the
[supplementary report](../benchmarks/results/2026-12-23/report.md). Stress, long
sustained saturation, true cold-cache, physical device I/O bandwidth/bytes, remote
network and Linux hardware performance remain unmeasured. Configured managed leases, process-wide RSS,
logical file lengths and OS block counters have different scopes, documented in
the runner/report. Initial goals remain hypotheses; deviations, stack evidence and
proposed bounded next experiments are part of the report rather than hidden.

## 10. M9 candle measurements

Run the [acceptance matrix](candles-v3/acceptance.md) separately for storage
and REST. Cross off, 1m, 1m+1h+4h and all nine intervals with 1 and 100 UUIDs,
batches of 1, 1000 and 8192, ordered input and 1% late input. Hold commit,
seed, hardware and sync policy fixed. Measure overhead relative to off.
Also import one million direct candles, read the latest 1000 and time restart
replay and rebuild.

Report trades/s, import and rebuild candles/s, acceptance-to-visibility
p50/p95/p99, closure drift from end plus lateness, repair backlog, managed
memory, RSS, CPU, index sizes, file count and bytes written. Separate network
latency from exchange time. Verify immediate visibility or stale correction
markers independently of timing. Set candle SLOs only after measurement.

### M9 event delivery

Compare the same embedded workload with and without event capture. Run REST
with the actual console draining stdout, then with a throttled consumer.
Keep trade notifications active in candle mode off. Record generated, queued,
sent and observed counts by event type, messages/s, bytes/s, queue peaks,
rejections, retries, CPU and RSS per process. Report p50/p95/p99 time from
acceptance to observed output on a shared clock, separately from REST latency.
Record batch sizes that exceed publication capacity and any missing messages.

### Reproducing the M9 measurements

See the [report and limits](../benchmarks/results/m9/report.md) and
[comparison matrix](../benchmarks/results/m9/matrix.md). Run from the
repository root on a dedicated host. Redirect stdout from each workload to
its corresponding JSONL file in a fresh results directory. The long REST
runner accepts an existing JSONL path to skip completed cases on resume.

```sh
cargo build --workspace --release --locked
cargo build -p market-bench --release --locked --example m9
target/release/examples/m9 1
target/release/examples/m9 100
target/release/examples/m9 direct 1000000
target/release/examples/m9 extras
python3 scripts/m9_bench.py
python3 scripts/m9_repeat.py
python3 scripts/m9_events.py
python3 scripts/m9_pressure.py
python3 scripts/m9_matrix.py
```

The matrix checker reads the recorded library and REST inputs in
`benchmarks/results/m9/`. The standalone event runner uses POSIX wait4.

## M10 workload and measurement plan

See the [measurement plan](kraken-m10/acceptance.md) and [measured results and limits](../benchmarks/results/m10/report.md).

## M11 implementation and remaining acceptance checks

[M11 measurement plan](catalog-m11/acceptance.md) separates catalog search
at 10,000–5,000,000 listings from registered UUID count, RAM, startup,
reconciliation, SQL query counts and the M10 ingest comparison under outages.
See [measured results and limits](../benchmarks/results/m11/report.md). Generate mixed series with scripts/m11_bench.py, separate cases with scripts/m11_cases.py and publication plans with scripts/m11_publish.py. Use scripts/m11_report.py to validate the mixed series and rebuild the report.
