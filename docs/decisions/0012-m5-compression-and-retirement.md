# ADR 0012 — Bounded codec jobs and persistent retirement

Status: Accepted (implementation of the prescribed M5 protocol)
Date: 2026-12-21

## Context

The accepted specification already requires independent Zstd column/block frames,
external compression indexes, background maintenance, CURRENT publication and
persistent whole-segment deletion. Readers can retain both active-prefix and
immutable generation paths across maintenance.

## Decision

Use a bounded pool and bounded task/completion channels. Reserve memory before
queueing; share temporary-disk reservations between sorting and compression.
Cap native codec window/tables and explicitly account thread stacks, frame
buffers and codec workspace. Worker tasks only build/validate/synchronize/rename
unpublished replacements. The single writer verifies source identity and performs
CURRENT/catalog publication, serializing it with retention.

Implement the specified 32-byte compression index without changing v1 binary
encodings or block boundaries. Metadata records compression level and a whole-file
compression-index checksum; absent optional fields remain compatible for older raw
data. Readers validate frame allocation bounds, compressed CRC, independent-frame
boundaries and decoded integrity, with one-frame caches charged to foreground RAM.

Instantiate the existing persistent deletion requirement using `RETIRED` inside
the segment directory. Atomically rename and synchronize the marker before catalog
removal. Preserve paths for pinned readers and keep the tombstone directory after
physical cleanup so sequence numbers cannot be reused. Startup must honor the
marker before CURRENT. Worker outputs for retired sources never become live.

## Consequences

Compression and retention do not duplicate or resurrect rows. Build errors leave
the selected source valid; failed jobs require reopen to retry. Queries and older
snapshots can backpressure work or delay deletion. Cleanup leaves small permanent
sequence tombstones and preserves unpublished scratch evidence. Decoder/index scans
prioritize boundedness and correctness; throughput tuning remains M7.

This decision implements choices explicitly allowed by the existing publication
and deletion specification. It changes no REST contract, UUID/scales, layout
version, committed_rows meaning or durability guarantee.
