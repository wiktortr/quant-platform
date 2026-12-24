# M9 measurements, 23–24 December 2026

## REST with the console running

The [repeat run](repeat.jsonl) used one instrument, ordered trades, nine
requests of 1,000 trades per case, three passes in different orders and the
final release binaries. Each column reports the median of three runs.
Admission throughput divides trades by the sum of POST times. Drained
throughput includes waiting for the corresponding output after each batch.

| Intervals | Admission trades/s | Change vs off | Drained trades/s | Median batch p50 | Median batch p95 |
|---|---:|---:|---:|---:|---:|
| Off | 64,743 | — | 37,295 | 3.93 ms | 23.88 ms |
| 1m | 55,088 | −14.9% | 29,908 | 8.23 ms | 29.70 ms |
| 1m, 1h, 4h | 36,938 | −42.9% | 19,830 | 17.94 ms | 36.02 ms |
| All nine | 17,266 | −73.3% | 9,594 | 47.62 ms | 65.93 ms |

The first off run overlapped other verification and achieved only 1,750
trades/s. Subsequent off runs reached 64,743 and 83,054. Retain the raw
results and repeat on isolated hardware before setting production targets.

## Matrix and method

[All 96 comparisons](matrix.md) cover [one UUID](library-1.jsonl),
[100 UUIDs](library-100.jsonl) and [REST](rest.jsonl). Each of the 48 REST
cases observed exactly one trade line plus one line per enabled interval
for each execution. The total was 32,394,384 lines. The matrix reader counts
complete lines. The separate event test also checks content and ordering.

The host ran Darwin 27.2.0 arm64 and Rust 1.99.1. The workspace was based
on 8ee14cef8f5af4a0a6b50426e402dbc07317ae32 with local M9 changes.
The long runs overlapped builds and tests. The runners resumed after the
30 s shutdown limit was exceeded and used up to 10 minutes for teardown.
Code evolved during the matrix, including ID spilling, recovery and metrics.
Treat the matrix as workload coverage. Only the repeat run fixes the final
binaries throughout. No production capacity or hosted CI result is inferred.

Each case uses a disposable root, sync_on_flush=false, sync_on_seal=true,
trade retention and compression disabled, 1 MiB buffers and 1 h flush
interval. The library uses a fixed UTC clock. REST anchors at the current
minute and uses 1 h lateness. IDs, prices and offsets follow the same
deterministic sequence. Every hundredth timestamp in the late cases moves
back by 50 ns. This measures disorder within a window. With batch size one
and 100 UUIDs, round-robin assignment can leave each UUID ordered. Closed
corrections have separate functional tests. No exchange timestamp is used
as a latency clock.

The library budgets 1 GiB and REST 2 GiB with a 256 MiB event queue for
large batches. Each case issues max(UUID count, ceil(8192/batch)) batches.
The JSONL p50/p95/p99 fields are microseconds measured around the append
or HTTP request. Percentiles use floor((samples−1) × p/100). A one-request
case cannot characterize the tail. The library verifies per-interval totals.
REST CPU is child CPU including startup and shutdown. Its child_peak_rss
is the cumulative child high-water mark within a runner invocation. The
separate event test measures each child independently.

## Import, rebuild and visibility

- [One million direct candles](direct.jsonl) used a 4 GiB budget. Admission
  took 2.184 s (457,962 candles/s), flush 37.556 s and restart 15.146 s.
  Reading the latest 1,000 after restart took 0.288 ms from the restored view.
- [Rebuild](extras.jsonl) replaced 8,192 minute windows in 17.52 ms
  (467,505 candles/s) from the in-memory ID index. The engine reported no
  backfill backlog and 36,038,056 managed bytes. After flush 190 files
  occupied 689,638 logical bytes, of which 88,415 were index files.
  These lengths exclude device write amplification.
- The same extra workload submitted 32 batches of 256 trades at three
  intervals and immediately read back each minute. Append through verified
  read p50/p95/p99 measured 3.78/7.61/90.13 ms without event capture and
  1.13/2.15/27.51 ms with a counting sink (32,768 events). The counter
  excludes encoding and sockets. Contention makes the apparent speedup
  inconclusive.

## ZeroMQ and a slow reader

[Event measurements](events.jsonl) used a 256-frame queue, socket HWM 8,
16 trades per request and a single 1m interval. The test retries HTTP 429
after 5 ms. Each run accepted, sent and verified 4,096 trade events and
4,096 aggregate updates in order with zero send errors. Delays run from
the start of the successful POST to reading each console line, including
transport and encoding. The 700 µs pause is requested per line.

| Metric | Normal reader | Paused per line |
|---|---:|---:|
| Trades/s including retries | 18,295 | 763 |
| Messages/s through stdout | 36,562 | 1,094 |
| Payload bytes/s | 17,568,612 | 525,844 |
| Delay p50 / p95 / p99 in ms | 0.61 / 1.05 / 70.84 | 1,769 / 2,118 / 2,172 |
| Peak queued frames / bytes | 256 / 120,794 | 256 / 123,392 |
| HTTP 429 / socket retries | 11 / 6 | 766 / 516 |
| Server / console CPU seconds | 0.341 / 0.058 | 0.715 / 0.125 |
| Server / console peak RSS bytes | 10,944,512 / 3,375,104 | 10,944,512 / 3,375,104 |
| Clock closure lag after end + lateness | 84.79 ms | 128.11 ms |

Clock samples use a separate instrument after the streams drain. Both
produced open and closed events without a further trade. CPU and RSS include
this probe. A [stopped receiver](pressure.json) admitted eight events, refused
a ninth with 429 and rejected an oversized batch with 413. After the receiver
started, the retry succeeded and all nine accepted IDs appeared once.

Proposed local regression targets for this fixture are zero missing lines
during healthy operation, p95 below 50 ms for the three-interval REST repeat
and clock lag below 500 ms after drain. Reassess after repeated isolated runs.
These targets do not imply durable messaging or a production SLA.
