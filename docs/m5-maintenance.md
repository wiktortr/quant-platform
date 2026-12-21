# M5 — Compression and retention

Historical M5 baseline: [M6](m6-rest.md) now supplies the REST lifecycle/client
and catalog-backed inspection.

The embedded engine executes the compression and retention settings in
`datasets.trades`, with bounded background workers. The server still validates
configuration and exits; HTTP and the client remain M6.

## Compression

Only raw sealed generations become eligible. Delay is measured from the recorded
sealing timestamp using wall-clock time; eligibility scans use the configured
check interval. Active/sealing files are never compressed. Each task reserves
maintenance memory before entering the bounded queue. Workers build and validate
replacement files independently; the writer owner alone selects CURRENT and
updates the catalog. Scheduling deduplicates logical segments. Publication checks
that the source remains selected and that retention has not retired the segment.

The implementation follows the published v1 format exactly: six independent
Zstd frames per logical block, concatenated in separate `.col.zst` files, and
32-byte column-major `compression.idx` records. Offsets remain raw/global.
Time/integrity indexes and block boundaries are copied unchanged. Decoded values
and row order match the raw generation. Metadata records `codec = "zstd"`,
`compression_level`, encoded/original sizes, the compression index descriptor and
`index_checksums.compression` (IEEE CRC-32 of the entire compression index).
New readers continue to support M2–M4 raw metadata; binary layout/version and
committed_rows semantics do not change.

Build validation checks all file lengths, entry identities/order/coverage,
block sizes, compressed CRCs, decoded CRCs, offsets, UTF-8, quantities, sides,
chronological order and extrema. Files are synchronized before final rename;
CURRENT uses the existing atomic synchronized publication protocol. Unpublished
attempts are preserved as evidence after failure. Successful publication retires
the raw generation, which remains available to pinned readers until cleanup.

Read projection opens timestamp plus selected data columns only. Each logical
column reader verifies the compression index, rejects oversized frame metadata
before allocation, checks compressed CRC and independent-frame boundaries, and
decodes into a bounded buffer. Decoded integrity checks retain their original raw
byte meaning, including global ID offsets. A reader caches one decoded frame;
there is no persistent unbounded index or decoded-data cache. mmap maps encoded
bytes and indexes; decompression still requires controlled RAM.

## Resources, scheduling and errors

`StorageEngine::open_with_maintenance(config, maintenance)` accepts the complete
parsed maintenance section. `open` uses its documented defaults; the existing
`open_with_disk_headroom` overrides free-disk headroom only.

Foreground reservations cover bounded queue bookkeeping and a 1 MiB stack per
codec thread. Maintenance reserves up to `4 * (block_rows * max(max_id_bytes, 8))
+ 4 MiB` for each job, in addition to the owner's existing workspace. Scheduling
leaves at least 1 MiB for bounded sealing progress. Startup rejects configurations
whose declared block cannot fit this policy; larger recovered blocks are reported
as failed compression rather than queued forever. Lower available capacity can
run fewer jobs than the configured worker maximum.

Native Zstd tables/window are explicitly capped: window log 16, hash/chain logs
12, search log 4. The configured level is retained, subject to these resource
caps; it is not the unrestricted library preset. Decoders cap the window at log
16 and reserve frame buffers plus 1 MiB of native-workspace allowance. Controlled
allocation accounting is not a total-RSS promise.

The shared maintenance budget also tracks conservative temporary-disk plans for
sort and compression, avoiding overbooking by engine jobs. Free-space headroom
is preserved at admission; external filesystem consumption can still cause
ENOSPC. This is logical reservation, not physical block allocation.

Open-file capacity is split into 16 owner handles, 12 per compression worker,
and the remaining shared query allowance. Compression-enabled configurations
must leave at least eight query handles. Mapping count and virtual-byte quotas
continue to apply globally across query readers; codecs use bounded positional
I/O. Standalone raw primitives remain caller-accounted.

Inspection exposes `uncompressed`, `queued`, `compressing`, `compressed` or
`failed` without decompressing data. Engine stats include pending/completed
compression (process-lifetime count) and the last maintenance error. A build failure preserves the source,
marks compression failed and does not poison ingestion. It is not retried until
reopen, avoiding endless scratch accumulation. A publication/retirement failure
fails the owner closed; reopening validates persisted authority. Completion is
polled at most every 50 ms unless a shorter configured timer applies.

Shutdown stops scheduling, seals accepted data and drains already queued codec
work before joining workers. Newly sealed data need not be compressed during
shutdown; it is eligible after reopen. Slow I/O can exceed the existing shutdown
reply timeout while worker/root ownership remains alive. Drop is best effort.

## Retention and deletion

Retention computes the checked cutoff `now_utc_ns - duration_ns`.
The writer validates the whole incoming batch against one cutoff before accepting
any row. A row exactly at cutoff is allowed; an older row returns
`OutsideRetention`. Inspection/query behavior continues to use visibility
revisions, which advance on persistent retirement and compression publication.

Periodic retention removes only segments whose maximum committed **and buffered**
exchange timestamp is strictly below cutoff. Partly expired segments remain whole.
Active buffers participate in this decision; no flush or compression is needed
to decide whether a segment is fully expired.

Deletion is persistently published by synchronized atomic replacement of a small
`RETIRED` marker inside the logical segment directory. Its exact bytes are
`MDSE retired segment v1\n`. This instantiates the specification's persistent
retirement mechanism without renaming paths that existing readers still open.
The segment is then removed from new catalog snapshots and writer assignment.
Pinned disk generations and copied RAM snapshots remain readable. Results from
concurrent compression of that retired source are discarded and never selected.

After readers/workers release physical pins, cleanup unlinks validated flat
generation files without truncating mapped files. Startup recognizes valid
markers before reading CURRENT and finishes cleanup of final generations.
Malformed markers fail closed. Unpublished scratch remains evidence. The logical
segment directory and marker persist permanently, preserving sequence identity
and preventing both resurrection and ID reuse. Small tombstone metadata therefore
accumulates with retention; reclaiming it requires a future sequence checkpoint
or migration and is outside this milestone.

Periodic cleanup follows `maintenance.cleanup_interval`; retirement, explicit
flush and shutdown also attempt safe cleanup. No row-level deletion, cross-segment
compaction or retention of partially expired row subsets is implemented.

**Enabling retention or shortening its duration can permanently delete historical
segments on the next open or maintenance pass.** Disable retention explicitly
for synthetic historical examples and benchmarks.

See [ADR 0012](decisions/0012-m5-compression-and-retirement.md), the
[M5 report](milestones/m5.md), and the [coverage report](reports/coverage-m5-2026-12-21.md).
No compression throughput or ratio benchmark has been measured; M7 remains next
after the M6 transport milestone.
