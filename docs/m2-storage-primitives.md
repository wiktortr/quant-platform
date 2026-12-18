# M2 storage primitives

Historical M2 scope. See [M3 write engine](m3-write-engine.md) for committed
writing, extended active metadata, initial CURRENT publication and recovery.

M2 is a library foundation. The server remains configuration-only. The
published layout v1 column encodings, UUID identity, scales and visibility
semantics are unchanged.

## Instrument registry and layout

`Registry::open(root, interval_ns)` obtains a nonblocking, exclusive OS file
lock on `.engine.lock`. The lock is held for the lifetime of the registry,
including metadata validation and mutations. A second owner fails explicitly.
The lock file is never deleted on close; the OS releases its lock.

The registry creates `datasets/trades/layout_v1/layout.toml` on a new, empty
layout. It persists layout_version=1, the positive whole-second partition
interval, partition_anchor_ns=0 and timezone=UTC. Incompatible values or an
alternative layout directory fail with migration required. Missing layout
metadata in a nonempty layout is an error, not permission to infer a layout.

Instrument registration stages `<uuid>.tmp/metadata.toml`, synchronizes the
metadata file and staging directory, renames the directory to canonical UUID,
and synchronizes the layout directory before returning success. The only
instrument fields are metadata_version=1, uuid, price_scale and quantity_scale.
Identical registration returns Existing; changes to either scale fail.

Reopen streams instrument directories and validates their metadata, UUID path
identity, metadata version and scales. There is no unlimited in-memory cache.
Individual metadata reads are bounded to 64 KiB. Invalid published objects
fail explicitly. Files and directories consumed by the registry/column reader
must be regular files and real directories, respectively, rather than symlinks.
This assumes an owner-controlled local filesystem; it is not protection
against a hostile process changing paths between filesystem calls.

Reserved `.tmp` entries are unpublished and are not restored as instruments.
They are retained as evidence. Retrying registration does not overwrite a
leftover staging directory. Inspect abandoned staging data and remove it only
with exclusive ownership and an understood cause of the earlier failure.
No automatic recovery of partially written trade generations exists in M2.

## Partitions and directory construction

`PartitionResolver` uses checked Euclidean division anchored at Unix epoch:
`start = floor(timestamp / interval) * interval`, `end = start + interval`.
Partitions cover [start, end), including negative timestamps. A range whose
start/end cannot fit i64 nanoseconds is rejected. Names are complete UTC
start times such as `1969-12-31T00-00-00Z`.

Parsing requires canonical formatting, valid UTC dates, second precision
and alignment to this layout's interval. Day and week remain fixed durations.

`Registry::create_staging_generation` accepts an existing registered UUID,
a matching partition and positive numeric segment/generation IDs. It emits
names padded to at least six digits, for example:

    datasets/trades/layout_v1/<uuid>/1970-01-01T00-00-00Z/000001/gen_000001.tmp/

It refuses to overwrite an existing staging generation. Segment allocation,
rotation and generation publication are later milestones. No CURRENT file
is created and no data in this directory becomes an engine-visible row.

## Column buffers and raw files

`ColumnBuffer` stores independent timestamp, price, quantity and side vectors,
a concatenated UTF-8 ID payload and N+1 global offsets. Its constructor reserves
bounded capacities once. It must fit at least one maximum-size configured ID
and its row/offsets. Rows and ID payload have independent capacity ceilings;
a full buffer returns an error before any column is mutated. Push never grows
vectors. `allocated_bytes` reports vector heap capacities, excluding object
headers, allocator overhead and OS memory. Global accounting is M3 work.

`write_raw_columns` writes new files only; callers must retain ownership of
the data directory and use unpublished staging storage. An I/O error may leave
partial files. Discard that staging output; do not treat it as a committed
segment or blindly retry into the same files. The writer does not fsync column
payloads, build indexes or advance committed_rows.

The seven files follow storage-format.md exactly: four i64 LE files, one u8
side file, UTF-8 trade_id.col and u64 LE trade_id.offsets. Empty columns are
zero length, with a single zero offset in the offset file. There are no
headers, footers, indexes or instrument identity fields in column payloads.
Source trade IDs are preserved verbatim, even if a source ID happens to
resemble an instrument identifier.

`RawColumnReader` decodes a complete, stable raw column set with a row count
and maximum ID size supplied by its caller. It checks all file lengths,
checked size arithmetic, every offset, zero first offset, exact final coverage,
nonempty IDs and configured ID lengths. It validates UTF-8, side and positive
quantity when decoding each row. Errors are returned, never skipped. It uses
seven file handles, streams offsets and returns one owned row at a time.
It is not a query API, a snapshot manager or an active-tail recovery reader.
Files must remain unchanged while the raw decoder is used.

## Basic segment metadata

`SegmentMetadata` supports the empty active raw prefix: format/schema v1,
positive generation and block_rows, created_at_ns, state=active, codec=none,
sorted=false, committed_rows=0 and committed_blocks=0. Empty time extrema and
sealed_at_ns are absent. It contains no instrument UUID.

The TOML representation uses `columns.<name>` descriptors for all six logical
columns, a `trade_id_offsets` descriptor for the offset file, and `indexes.time`
and `indexes.integrity` descriptors for the external index files. Each descriptor
records data_bytes and original_bytes for the committed prefix. The empty
prefix has zero column/index bytes and eight offset bytes.

Metadata write/read is a bounded, standalone staging primitive. It neither
creates external indexes nor validates an entire generation against its files.
Physical raw tails may already exist in a fixture while this metadata still
reports zero committed rows. M3 will initialize and coordinate active files
and indexes and publish committed prefixes; M4 will seal/publish generations.
No durability guarantee for trades follows from M2 metadata or raw writes.

## Reproducible example

From the repository root:

```sh
cargo run -p market-storage --example m2_roundtrip --locked
cargo test -p market-storage --all-features
```

The example registers and restores an instrument and verifies one exact raw
trade round-trip in an unpublished generation. All example files are temporary.
