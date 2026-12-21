# ADR 0011 — Bounded sealing and pinned query generations

Status: Accepted (M4 implementation detail)
Date: 2026-12-18

## Context

The prescribed M4 design requires immutable CURRENT-selected generations,
stable chronological output, RAM/disk snapshots, indexed projected queries and
read-only mmap. Readers must outlive publication without observing partial
rows, and bounded resources must hold for unordered active data as well.

## Decision

Use bounded sorted runs and pairwise external merging, preserving original
order for equal timestamps. Validate and synchronize the complete output before
renaming and atomically switching CURRENT. Keep a reconstructible memory catalog;
query captures pin physical generations and committed metadata revisions, then
read outside the writer. Shared physical pins survive active metadata revisions
and prevent retired cleanup until every reader releases them. Root ownership
also survives engine shutdown while snapshots remain.

Use a bounded top-k scan per query page, with external block pruning and projected
column reads. Verify whole-index checksums before trusting pruning. Optional
v1 metadata checksum fields complete index integrity tracking; sealed metadata
also records the specified sealing timestamp. Legacy active metadata is validated
and supported. Column/index binary encodings, layout versions, CURRENT protocol,
committed_rows semantics, public REST contracts and durability guarantees do not
change.

Isolate the single unsafe read-only memmap2 mapping operation in private
`mapped.rs`. market-storage changes its crate-level lint from `forbid` to `deny`
to permit only that documented module; other workspace crates retain `forbid`.
The mapping owns file/resource leases and root/generation pins. Immutable file
sizes are validated; external noncooperating mutation is outside this safety
contract. Active generations always use positional reads.

Reserve controlled memory and shared query handles before allocation/opening;
separate mapping count and virtual-address quotas from resident memory. Protect
writer publication headroom. Reserve maintenance sort workspace and preflight
conservative disk use with configurable free-space headroom.

## Consequences

Readers remain valid across flush, sealing and shutdown. Retained snapshots can
backpressure new work and delay cleanup/reopen. Pagination rescans sources;
synchronous sealing delays new owner commands. Disk preflight cannot prevent
other processes from consuming free space. These limitations are explicit and
measurable in M7; background compression and retention remain M5.
