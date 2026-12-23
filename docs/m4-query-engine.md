# M4 — Sealing and queries

Historical M4 baseline: [M5](m5-maintenance.md) adds compressed reads, background
maintenance, shared disk planning and persistent retention.

The embedded `StorageEngine` now supports `seal`, `snapshot_trades`,
`scan_trades` and `list_segments`. The network server remains configuration-only
until M6. See the [M4 report](milestones/m4.md) and
[implementation decision](decisions/0011-m4-pinned-queries-and-sealing.md).

## Publication and recovery

Rotation and explicit shutdown flush and seal nonempty active segments. Sealing
uses bounded sorted runs and pairwise external merging. Equal exchange timestamps
retain input order; every column and trade ID receives the same permutation.
Scratch runs live in a new `gen_N.tmp`, never in the published source. Output is
validated, synchronized, renamed to an unused generation, then selected through
synchronized atomic replacement of CURRENT. Only after publication is the local
catalog updated. Failure injection covers both sides of these boundaries.

The existing v1 column and external index encodings are unchanged. Metadata adds
`sealed_at_ns` and `index_checksums.time` / `index_checksums.integrity` (IEEE
CRC-32 over each complete committed index prefix). Sealed metadata requires the
sorted flag, sealing timestamp and index checksums. Legacy M2/M3 active metadata
without checksums remains readable; startup validates its complete committed
prefix and calculates catalog checksums before serving indexed reads.

Startup reconstructs the catalog from selected generations, validates committed
columns, offsets, indexes, checksums and extrema, and rejects corruption. It
never guesses CURRENT from directory names. Sealed file lengths and actual sort
order are checked. Recovery finishes pending sealing. Validated sealed CURRENT
permits cleanup of older unselected generations; higher unpublished generations
and scratch attempts remain evidence. Cleanup rejects unknown entries and links.

## Snapshots and queries

Capture runs on the writer owner: it pins the catalog's committed disk prefix
and copies the matching RAM suffix under memory reservations. Subsequent reads
run outside that owner. A capture sees one complete accepted prefix, without
losing or duplicating rows when a flush or generation switch follows it.
Retained snapshots remain valid after new writes, sealing and engine shutdown.
They retain the root lock and physical generation pins; reopening the same root
requires dropping those snapshots. Metadata revisions of the same physical
files share a pin, preventing deletion while an older revision is still read.

Queries use half-open exchange-time ranges `[from, to)` and explicit nonempty
column projections. Partition/segment extrema and external time blocks prune
work. Whole-index checksums are verified before using indexes for pruning;
timestamp and selected-column blocks are CRC-checked. Unselected data columns
are not opened. Errors are explicit; runtime corruption is not silently skipped.

A bounded top-(limit + 1) heap handles unordered active data and overlapping
segments. Results sort by timestamp, partition start, segment sequence and source
row ordinal. Equal timestamps remain deterministic. Each page rescans its pinned
sources; this is a correctness-first implementation, not an optimized merge
iterator. Cursor tags bind instrument, range, projection, row/byte limits and
revision. Changed bindings are rejected; an engine query after a catalog revision
change rejects a stale cursor. A retained snapshot can continue its own pages.

`max_bytes` uses a conservative envelope plus per-row and escaped trade-ID
allowances. A row that cannot fit fails explicitly. M6 must also bound actual
serialized REST responses. Inspection pages use bounded offset/limit copying
from the in-memory catalog; callers must compare revisions across pages.

## Resource limits and mmap

Catalog entries, captured RAM, query workspaces and result pages use foreground
reservations. The writer protects 64 KiB per active slot for critical metadata
publication. Retained readers can cause explicit backpressure. These controlled
allocations are not a total process-RSS guarantee; caller inputs, allocator
bookkeeping, OS cache and mapped virtual memory are distinct.

The engine reserves 16 file handles for owner operations and shares the remaining
configured allowance across queries. Mapping count and virtual mapped bytes have
separate quotas; the latter uses the foreground budget size. Only sealed files
are mapped read-only when `read_mode = "mmap"`; active prefixes use positional
reads. Empty files are not mapped. Mapping lifetimes retain the file, leases,
root lock and physical generation pin. Safety assumes cooperating filesystem
users do not modify immutable files externally.

Sealing reserves maintenance memory before sorting and checks available disk
space against a conservative plan for coexisting merge passes plus headroom.
`StorageEngine::open` defaults to 128 MiB disk headroom;
`open_with_disk_headroom(config, min_free_disk_mb)` allows composition from the
parsed maintenance configuration, as demonstrated in `m4_query`. This is a
single-owner logical reservation and free-space preflight, not a physical
filesystem allocation: external disk use can still cause an I/O failure.
Sealing is synchronous on the owner and can delay new ingestion and capture;
already captured readers continue independently.

M4 adds no compression, retention or REST transport. No durability beyond the
specified synchronized generation publication is claimed; RAM acceptance and
ordinary flush retain their documented limitations. Performance measurements
and optimization belong to M7.

## Final M1–M8 verification follow-up

`StorageEngine::seal` rejects an unregistered instrument with UnknownInstrument
without changing engine availability, matching scoped flush validation. Genuine
sealing/storage failures still latch the engine failure and reject later writes.
Inline engine.rs regressions cover both paths and exact rows after clean reopen.
This corrects error classification only; sealing/CURRENT/recovery and committed
visibility protocols are unchanged. See [final verification](reports/final-verification-2026-12-23.md).
