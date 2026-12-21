# M3 write engine

Historical M3 behavior: sealing and query extensions are now implemented in
[M4](m4-query-engine.md).

`StorageEngine::open(EngineConfig)` composes the existing StorageConfig and
TradesConfig with a maximum batch size and bounded request-queue capacity.
The library remains synchronous and independent of REST, Tokio and external
metadata databases. The server application remains configuration-only until M6.

## Ownership, admission and memory

One owner thread holds Registry's OS-backed data-directory lock and all mutable
active slots. Public calls submit to a bounded sync_channel, with bounded
one-result reply channels. Queue saturation returns backpressure. No catalog or
global in-process mutex is held over filesystem I/O. There is one worker, not
one thread/task per instrument. Caller-owned input slices remain the caller's
allocation responsibility; the engine's copied request is charged before cloning.

The full batch is checked for row count, ID byte limits and representable
partitions before any records are accepted. Unknown instruments are rejected
by the owner before processing. Batch processing preserves input order; an
operating failure returns PartialWrite with the accepted input prefix [0,n).
Acceptance is buffered, not transactional or durable. Retrying an uncertain
request can create duplicates; no deduplication or WAL is implemented.

Atomic RAII reservations enforce the foreground limit (memory_budget_mb minus
maintenance_memory_reserve_mb). They cover copied batches, request/reply
allowances, bounded slot storage, and a full configured byte reservation per
resident column buffer. Slots include a conservative 16 KiB path/descriptor
allowance. A separate ingress sublimit leaves room for at least one buffer and
bounded requests, preventing queued payloads from consuming flush progress space.

The owner reserves 2 MiB plus twice max_trade_id_bytes from maintenance memory
for bounded metadata parsing/serialization, one-record decoding, checksums and
I/O temporaries. Metadata input is capped at 64 KiB; CRC scanning uses 8 KiB
chunks. Scratch and slot allowances are conservative accounting bounds, not a
measurement of every allocation. Stats expose the reservations. They do not
represent total RSS, allocator bookkeeping, the thread stack, OS buffers/page
cache, or caller-retained responses. Global query/mmap caches do not exist yet.

At most max_active_buffers are resident. Under slot or foreground pressure,
old slots are flushed and stop receiving rows before their buffers are released.
The writer uses bounded simultaneous file handles (including startup directory
iterators); M3 requires max_open_files >= 16. It creates no mappings.

## Active generations and flush

The first write allocates a positive segment sequence using all existing
numeric directories, including unpublished attempts, so abandoned IDs are not
reused. No segment deletion occurs in M3. Generation 1 is built in .tmp with
empty columns/indexes and metadata, synchronized and renamed. CURRENT is
synchronized and atomically published using the documented protocol. New parent
directory entries are synchronized. M2 staging output remains unpublished.
Only initial raw publication is implemented; immutable replacements are M4.

Rows receive their logical segment and ordinal at buffer insertion. Flush:

1. Append all seven physical column/offset files at expected committed lengths.
2. Append 32-byte time records and 32-byte integrity records for bounded blocks.
3. Check all resulting file lengths; sync data/index files when sync_on_flush=true.
4. Atomically replace segment.meta, then switch owner metadata and clear RAM rows.

The indexes use the existing v1 encodings. Integrity stores IEEE CRC-32 for the
seven logical raw payloads, including global offsets and shared block boundaries.
Partial flushes keep their own block counts; block number is not row/block_rows.
No index or UUID field is embedded in columns or segment metadata.

A raw reader can pin a validated SegmentMetadata and call open_committed to
read only that common disk prefix, even when physical tails exist. This is not
a query/snapshot API over RAM plus disk; that remains M4.

Any flush I/O failure makes the owner unavailable for subsequent writes. If
metadata was already published, the owner reads it back and reconciles the
buffer boundary before reporting failure. It never blindly retries an append.
The original failure is exposed by stats().failure; flush/shutdown report errors.
No accepted row is silently discarded as a normal recovery action.

## Scheduling, rotation and shutdown

The worker checks flush intervals, full buffers and maximum segment duration
between bounded commands, and on recv_timeout while idle. There is no hard
real-time deadline guarantee during blocking I/O or a large bounded command.
Clock scheduling uses process elapsed time, not exchange timestamps. Tests
inject elapsed times into the owner for deterministic checks.

Rotation checks total rows and physical data/offset/index bytes, plus elapsed
age. A rotation flushes pending rows and persists state=sealing before assigning
new rows to the next segment. **Sealing is not sealed:** these generations are
not sorted or declared immutable. M4 will finish stable chronological sealing.
Early rotation under memory/slot pressure is permitted. Recovered active
segments retain their stored block_rows; the newly opened owner's elapsed-age
clock starts anew after restart. Sorted query results are not available in M3.

Explicit shutdown stops processing after its queued boundary, flushes accepted
work and joins the owner before returning a received result, including a flush
failure. shutdown_timeout applies to waiting for that result. On timeout, the
thread may finish outstanding I/O later and retains directory ownership until
it exits. Drop disconnects and requests a best-effort drain; callers needing an
error result must call shutdown. Never rely on Drop for trade durability.

sync_on_flush=false does not synchronize column/index payloads. Metadata
synchronization does not make those payloads durable. With true, column/index
files are synchronized before metadata publication. Neither setting changes the
buffered acknowledgement or establishes exactly-once/power-loss recovery claims.
sync_on_seal has no effect until actual immutable sealing is implemented.

## Startup recovery

Startup streams registered instruments, canonical partitions and segments without
building an unlimited catalog. CURRENT is the sole selector; an invalid selector
is an error, never a request to choose the highest directory. M3 supports active
and sealing raw v1 generations. More than one active segment per partition fails.
A logical directory containing only .tmp attempts can remain unpublished.

For each selected generation, validate metadata invariants, committed file
lengths, UTF-8/side/quantity, every offset, contiguous time-block coverage,
actual timestamp extrema and every block CRC. All checks precede mutation of
that generation. A missing, truncated or corrupted committed prefix fails
startup explicitly; committed_rows is never reduced to hide damage.

Only after validation are uncommitted column/index tails truncated and synced.
An abandoned segment.meta.tmp is removed after validating the selected prefix;
other unpublished staging output is retained as evidence. No column files are
mixed between generations. No record lost from RAM is reconstructed.

The process-exit test verifies restart against kernel-visible filesystem writes.
It is not a power-loss test. Compression, retention, immutable generation
switching, retired-directory cleanup and indexed queries remain later work.

## Example

```sh
cargo run -p market-storage --example m3_ingest --locked
cargo test --workspace --all-features
```

The example accepts five rows across three partitions, flushes, shuts down,
reopens and validates storage. All files are temporary; it is not a benchmark.
