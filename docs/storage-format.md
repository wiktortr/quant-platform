# Physical Storage Format — Layout v1

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

Storage layout version and binary format version are separate from
the technical specification version v2.0.

All multibyte numeric fields are little-endian.
Do not serialize native Rust struct layouts or padding.

## 1. Directory structure

    data/
    ├── .engine.lock
    └── datasets/
        └── trades/
            └── layout_v1/
                ├── layout.toml
                └── [instrument_uuid]/
                    ├── metadata.toml
                    └── [partition]/
                        └── [segment]/
                            ├── CURRENT
                            ├── gen_000001/
                            │   ├── segment.meta
                            │   ├── exchange_ts.col
                            │   ├── receive_ts.col
                            │   ├── price.col
                            │   ├── quantity.col
                            │   ├── side.col
                            │   ├── trade_id.col
                            │   ├── trade_id.offsets
                            │   ├── time.idx
                            │   └── integrity.idx
                            └── gen_000002/
                                ├── segment.meta
                                ├── exchange_ts.col.zst
                                ├── receive_ts.col.zst
                                ├── price.col.zst
                                ├── quantity.col.zst
                                ├── side.col.zst
                                ├── trade_id.col.zst
                                ├── trade_id.offsets
                                ├── time.idx
                                ├── integrity.idx
                                └── compression.idx

Generations shown together illustrate transition/reader pinning.
Normally only CURRENT and necessary retired generations remain.

Temporary files/directories carry reserved suffixes, e.g. .tmp.
They are never interpreted as published generations.

Segment generation names use gen_ plus a zero-padded decimal integer.
Segment IDs are zero-padded positive decimal sequence numbers,
unique and never reused within a partition.

Names must be parsed, not concatenated from arbitrary input paths.

## 2. Layout metadata

layout.toml persists storage-format identity and partition strategy:

    layout_version = 1
    partition_interval_ns = 86400000000000
    partition_anchor_ns = 0
    timezone = "UTC"

On startup reject incompatible layout changes.
Do not reinterpret an existing directory using a new interval.

## 3. Partition naming

All partitions use a fixed duration anchored at Unix epoch.

    start = floor_div(exchange_ts, interval_ns) * interval_ns
    end = start + interval_ns

Use checked arithmetic and reject unrepresentable ranges.

A partition contains [start, end).

Use a canonical UTC directory name representing partition start,
for example 2026-12-17T00-00-00Z for a one-day partition.

The complete date and time permit multiple partitions in one day.

For the MVP configuration, partition durations must be positive
whole seconds. Day and week are fixed durations, not calendar units.

Partition rotation uses exchange_ts. Segment age/flush scheduling
uses elapsed process time, not market timestamps.

## 4. Instrument metadata

metadata.toml:

    metadata_version = 1
    uuid = "019b2a1c-7f10-7000-8000-123456789abc"
    price_scale = 8
    quantity_scale = 6

The instrument directory must match the canonical UUID in metadata.
UUID v7 validation is mandatory.

Persist metadata atomically before accepting trades.

The engine must reject incompatible scale changes.
A repeated identical registration is idempotent.

Instrument UUID must not be stored in any generation file, including
segment.meta and all indexes.

A detached segment cannot identify its instrument independently.
Backup and migration must preserve its directory context and metadata.

## 5. Raw columns

| Column file | Encoding | Logical size for N rows |
|---|---|---|
| exchange_ts.col | i64 LE | N * 8 |
| receive_ts.col | i64 LE | N * 8 |
| price.col | i64 LE | N * 8 |
| quantity.col | i64 LE | N * 8 |
| side.col | u8 | N |
| trade_id.col | concatenated UTF-8 | variable |
| trade_id.offsets | u64 LE | (N + 1) * 8 |

Raw column files contain no custom header, footer, UUID or index.

For fixed-width columns:

    offset = row_ordinal * element_width

For trade ID row i:

    start = offsets[i]
    end = offsets[i + 1]
    value = trade_id.col[start:end]

The first offset is zero.
Offsets are nondecreasing and must not exceed the payload size.
Each individual trade ID must satisfy UTF-8 and length constraints.

All columns use the same zero-based row ordinals.

Fixed-width data costs 33 bytes per row; variable-width ID storage
adds its payload and approximately 8 offset bytes per row.

The binary format is not a dump of in-memory Rust structures.

## 6. Logical blocks

A block represents a contiguous row range shared by all columns.

Each block contains at most block_rows records.
Partial flushes may produce smaller blocks.

Do not assume block number equals row_start / block_rows.

All committed blocks collectively cover the prefix [0, committed_rows)
without gaps or overlaps.

A sealed generation may rebuild block boundaries during sorting.

A compressed generation must preserve the sealed generation's row
order and block boundaries.

## 7. Segment metadata

segment.meta is UTF-8 TOML in MVP.

Example logical content for a raw sealed generation:

    format_version = 1
    schema_version = 1
    generation = 1
    state = "sealed"

    committed_rows = 1000000
    committed_blocks = 123

    created_at_ns = 1797465600000000000
    sealed_at_ns = 1797469200000000000

    min_exchange_ts = 1797465600000000000
    max_exchange_ts = 1797469199999999999

    sorted = true
    codec = "none"
    block_rows = 8192

    [columns.price]
    data_bytes = 8000000
    original_bytes = 8000000

    [columns.side]
    data_bytes = 1000000
    original_bytes = 1000000

Actual metadata must describe all columns and offset/index files.

For active generations:
- state = "active"
- sealed_at_ns is absent.
- sorted is false unless guaranteed.
- min/max timestamp is absent for zero rows.
- committed_rows refers only to the published disk prefix.
- buffered_rows is runtime catalog information, not persisted counts.

For sealed generations:
- all file lengths match metadata exactly.
- committed_rows equals total rows.
- file sizes, index lengths and checksums are final.
- files are immutable.

Every persisted byte length must refer to the committed prefix.
For active files, physical appends may temporarily extend past it.

`index_checksums.time` and `index_checksums.integrity` contain IEEE CRC-32
of each complete committed index prefix. Compressed metadata additionally records
`compression_level` (1–22), a `compression` index descriptor, and
`index_checksums.compression` covering the complete compression.idx file.
These optional metadata fields remain absent for older active raw generations;
startup validates their prefix before using reconstructed checksums.
Verify TOML fields, invariants and allowed file sizes before use.

## 8. Time index

time.idx is a separate binary file.

Each entry represents one logical block.

| Field | Encoding | Size |
|---|---|---:|
| min_exchange_ts | i64 LE | 8 |
| max_exchange_ts | i64 LE | 8 |
| row_start | u64 LE | 8 |
| row_count | u32 LE | 4 |
| reserved | u32 LE, zero | 4 |

Entry size: 32 bytes.

Entries are ordered by row_start, not necessarily by timestamp.

A block overlaps a query [from, to) when:

    max_exchange_ts >= from AND min_exchange_ts < to

Index min/max values are inclusive actual extrema.
After pruning, filter timestamps exactly.

Use binary search by time only if sorted/non-overlap assumptions
are explicitly established. Otherwise check all relevant index entries.

For active files, only committed_blocks entries are visible.

The time index is reconstructible from the timestamp column and
known block boundaries.

## 9. Integrity index

integrity.idx contains one fixed-width 32-byte entry per block.

Seven u32 IEEE CRC-32 values, followed by one reserved u32:

1. exchange_ts raw block bytes.
2. receive_ts raw block bytes.
3. price raw block bytes.
4. quantity raw block bytes.
5. side raw block bytes.
6. trade_id raw block payload.
7. trade_id.offsets for rows in the block, including its end offset.
8. Reserved zero.

Checksums protect accidental corruption, not malicious tampering.

The block's trade-ID offset checksum covers the original global
little-endian offset values. Adjacent blocks share one boundary
offset in their checksum coverage.

Checksums for decoded compressed blocks must match their
original logical raw bytes.

## 10. Compression format

Use Zstd independent frames for every column/block pair.

Compressed frame payloads are concatenated in their column's .col.zst
file. Do not compress a complete column as a single stream.

trade_id.offsets remains raw in MVP.
Use global offsets to locate a trade ID within a decompressed block.

compression.idx contains fixed-width entries ordered by:

    column_id, block_index

Column IDs:
0 exchange_ts
1 receive_ts
2 price
3 quantity
4 side
5 trade_id

Entry format:

| Field | Encoding | Bytes |
|---|---|---:|
| column_id | u8 | 1 |
| codec_id | u8 | 1 |
| reserved | u16 LE, zero | 2 |
| block_index | u32 LE | 4 |
| file_offset | u64 LE | 8 |
| compressed_size | u32 LE | 4 |
| uncompressed_size | u32 LE | 4 |
| checksum | u32 LE, CRC-32 of compressed frame | 4 |
| reserved | u32 LE, zero | 4 |

Total: 32 bytes.

codec_id 1 denotes Zstd in binary format version 1.

row_start and row_count come from time.idx[block_index].

Require exactly one compression entry for each column/block pair.

Check offsets, sizes, overflow, coverage and configured
decompression limits before allocating output buffers.

A decoder must not trust an uncompressed size from the frame alone.

## 11. committed_rows protocol

The active writer maintains an authoritative published disk prefix.

For each flush:

1. Validate the entire candidate batch and reserve resources.
2. Remember the previously committed row and block counts.
3. Append all column payloads at the expected file offsets.
4. Append variable-width trade-ID offsets.
5. Write time.idx and integrity.idx entries for new blocks.
6. Check I/O results and validate expected file lengths.
7. If sync_on_flush is enabled, synchronize data and index files.
8. Write updated segment.meta to a temporary file.
9. Publish it through atomic file rename on the same filesystem.
10. Synchronize metadata and containing directory when required
    by the configured durability policy.
11. Publish the new in-memory visibility snapshot exactly once.
12. Release the corresponding buffered rows.

No reader may observe uncommitted column tails.

If a flush fails before metadata publication, the old committed
prefix remains authoritative. Roll back tails before retrying,
or mark the segment unavailable for further writes.

If metadata publication succeeded but a subsequent step fails,
reconcile from the actual published metadata before any retry.
Never blindly append the same rows again.

A reader uses one pinned visibility snapshot, not independently
read counts from mutable files.

committed_rows alone does not provide power-loss durability.

## 12. Sealing

Trigger sealing when configured row, size or elapsed-time threshold
is reached, or during controlled shutdown.

1. Stop assigning new rows to the segment.
2. Flush its accepted buffered data.
3. Ensure all column prefixes are aligned.
4. Establish stable chronological order.
5. Build final time and integrity indexes.
6. Write final metadata.
7. Synchronize sealed files and required directories.
8. Publish the immutable generation.
9. Open a new active segment when data arrives.

If existing raw order is already valid, sealing may avoid rewriting
the column payloads.

If sorting requires a rewrite, build a new generation using the
same publication protocol as compression.

## 13. Generation publication

CURRENT is a small ASCII file containing one generation name:

    gen_000002

Do not use arbitrary paths or links as CURRENT values.

On the Linux target and supported local filesystem:

1. Pin the source generation and reserve temporary disk space.
2. Create a new temporary generation inside the logical segment dir.
3. Write replacement files and metadata.
4. Validate every expected column, decoded row count, index and
   checksum as appropriate.
5. Synchronize new data files and directories.
6. Rename the temporary generation to its final unused name.
7. Write a temporary CURRENT file in the same directory.
8. Synchronize it and atomically replace CURRENT.
9. Synchronize the logical segment directory.
10. Update the catalog's selected generation.
11. Retire the old generation after existing readers release it.

Serialize publishing operations for a logical segment.

A generation may not be simultaneously published by both a sealing
and compression worker.

Do not attempt to atomically overwrite a non-empty segment
directory using an ordinary rename.

A generation that is not selected by CURRENT is not live data.

## 14. Startup recovery

Acquire exclusive data-directory ownership.

For each instrument and segment:
- Validate metadata, directory names and path consistency.
- Read CURRENT and validate the selected generation.
- Validate segment.meta, sizes, indexes and schema versions.
- For active segments, verify the committed prefix.
- Truncate only uncommitted tails, after validation and before
  exposing any reader.
- Reject or quarantine a segment whose committed prefix is corrupted
  or incomplete. Do not silently reduce its committed count.
- Reconcile interrupted compression/sealing operations.
- Ignore unpublished .tmp generations.
- Clean abandoned files according to a documented policy.
- Never select an arbitrary highest generation if CURRENT is invalid.
- Rebuild catalog statistics.

If one generation is corrupted, report a controlled error and
degraded readiness. Queries intersecting unavailable data must fail
explicitly rather than silently return an incomplete history.

Full payload integrity checks may be lazy for sealed data, with
on-demand block validation and explicit error reporting.
An integrity verification procedure must be documented.

Quarantine must preserve evidence for operator inspection.

No recovery step may claim recovery of trades lost from RAM.

## 15. Retention and deletion

A segment is eligible for deletion when every committed and buffered
record is older than the retention cutoff.

Active segments must be coordinated with their writer before deletion.

Remove a retired segment from new catalog snapshots first.

Publish deletion persistently, e.g. via rename to a reserved retired
directory name on the same filesystem, with directory synchronization.

The recovery scanner must not restore retired directories as live data.

M5 uses a synchronized atomically renamed `RETIRED` marker inside the unchanged
segment path, containing exactly `MDSE retired segment v1\n` (a final newline).
Recovery recognizes it before CURRENT and never restores that segment. The marker
and logical directory remain after generation cleanup to prevent sequence reuse.
This preserves old reader paths; it is the persistent retirement authority.
Malformed markers are corruption. See [M5 behavior](m5-maintenance.md).

Physical cleanup follows when all pinned readers have released it.

Do not truncate mapped files.
Partially expired segments remain until safe whole-segment deletion.

## 16. Required invariants

- Instrument UUID exists only in directory identity and metadata.toml.
- All visible columns refer to the same sequence of rows.
- Index blocks cover exactly the committed prefix.
- Sealed files are immutable.
- CURRENT references one valid generation.
- A logical segment contributes its rows at most once to a snapshot.
- Compression preserves exact logical values and row ordering.
- Every segment belongs to one instrument and one partition.
- Invalid data must produce controlled errors.

## 17. M9 schema

Sections 1–16 document the v2 trades baseline. M9 initializes an empty root.
Validate recorded versions on restart and reject unsupported data without
modification. A future external tool handles conversion. See [storage requirements](candles-v3/storage.md)
and [M9 scope](decisions/0016-m9-time-candles.md).

- Keep datasets/trades/layout_v1/{uuid}/metadata.toml as the single registry.
  Default to off when settings are absent. [Metadata v2](candles-v3/examples/metadata.toml)
  adds settings and revision. Persist the activation boundary atomically with
  the change. Registration never requires a trade segment.
- Use one current trade schema. Add trade_type.col (u8 codes 0–9 in the linked storage table
  order), sequence_id.col (u64 plus validity bitmap) and UTF-8 bytes with
  offsets for other labels. Preserve these through sorting and compression.
- Proposed path is datasets/candles/layout_v1/{uuid}/{interval}/{source}/{partition}/{segment}/
  for direct and derived. Partition and index by start_ts. Store neither UUID
  nor scales in segments. Use existing LE, prefix, pinning and CURRENT rules.
- Each physical row is a full revision. Use i64 start and OHLC, i128 volumes
  and delta, u64 counts and revision, u8 state and coverage. Store derived
  type × side quantities and counts in separate columns. Direct may have only
  marginal totals. Validity bitmaps distinguish unavailable groups from zero.
  Version integrity and compression descriptors for the extended column sets.
  The v1 seven-CRC entry cannot describe these additional payloads.
- Rebuild an external latest-revision index by (UUID, interval, start_ts, source)
  from committed records. Compare revisions across segments. Never resurrect
  an older version on cleanup. Effective has no physical rows.

Flush open direct snapshots. Persist derived on closure or correction after
the required trade prefixes and metadata. Record input versions, committed
boundaries and coverage evidence. On restart check for changed and newly
created late segments, reconstruct open windows and resume repairs. Mark
unproven results stale. Preserve existing results with needs_backfill when
safe replay is impossible and expose missing windows in inspection.

Block trade retirement while any dependent window is open, unpublished or
awaiting repair. Report the hold, throttle on disk pressure and record planned
expiry. Preserve candle quality after trade expiry. Independent candle retention
expires all versions of a key by end_ts, respecting pins and safe retirement.

### M9 implementation encoding

Instrument metadata version 2 guards the new root. Trade schema 2 retains
the six base streams and adds execution columns in row order. trade_type.col
has one u8 per row, sequence_id.col one u64 LE, sequence_id.validity a
one-bit flag in a byte per row. trade_type_raw.offsets contains one LE u64
end offset per row with implicit initial zero. trade_type_raw.col holds
concatenated UTF-8 labels (maximum 128 bytes). execution.idx holds one
LE CRC32 per row over type, validity, sequence, end offset and raw label.
These auxiliary files remain raw across base-column compression.

Candle schema 1 uses sorted partition snapshots, one full latest revision
per source and key after compaction. Each column has a separate file.
Physical numeric identifiers are the named fields start_ts, open, high, low,
close (i64), volume (i128), revision and count (u64), state, coverage,
stale and validity (u8). Open/closed use 0/1 and partial/unverified/complete
use 0/1/2. Validity bits 0–3 indicate count, side volumes, side counts and
matrix. Suffixes 0–2 denote buy, sell and unknown. Matrix indices are
3 * type_code + side. Counts use u64 and quantities i128. Reason uses UTF-8
and cumulative u64 end offsets. Index streams time and latest contain sorted
i64 starts and u64 revisions. segment.meta stores committed_rows, generation,
schema and CRC32 for each decoded stream. A compressed stream uses a Zstd
frame. CURRENT contains the canonical generation name followed by LF.

The owner flushes trades before checkpointing candles. The instrument file
`coverage.toml` in the candle dataset records activation times, known gaps,
input revision, evidence, paused production, the expiry boundary and partition
duration. Up to 256 source segments are recorded as tuples of partition start,
sequence, generation and committed rows. When the complete list cannot fit
this limit, recovery checks retained input without a prefix proof. The
registry remains authoritative for settings and scales.

The owner reconstructs an exact ID index on restart. At 16,384 hot entries
it spills the map before processing another batch. A temporary file in the
storage root contains length-prefixed, CRC-protected records chained by
hash bucket. Bucket hits require full ID and normalized payload comparisons.
This file has no recovery role. A process restart rebuilds it from trades.
Latest candle values remain memory-resident, with admission charged against
the storage budget. Size the budget for recovery and staging as well as the
steady state. Compaction retains a single latest snapshot per source and key.

## M11 implementation and remaining acceptance checks

[ADR 0020](decisions/0020-m11-postgres-registry.md) replaces the metadata.toml
registry after [verified import](catalog-m11/migration.md). An instance marker
binds the data root to the SQL registry. A mismatch prevents opening the store.
Keep layout.toml, coverage.toml, binary columns, paths, CURRENT, committed_rows,
recovery and durability semantics. No UUID or scale columns are added to segments.
Legacy metadata files only belong to the migration input and rollback copy.
