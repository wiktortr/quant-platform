# ADR 0014 — Bounded block and decoded-frame reuse

Status: Accepted (implementation optimization within prescribed M7 scope)
Date: 2026-12-21

## Context

Measured warm 1000-row queries opened/mapped projected columns for each result
row. Sampling also showed repeated compression-index reads while consuming an
already decoded frame. Storage format, publication/recovery, identity, public API
and durability contracts remain fixed.

## Decision

Read one timestamp block into a checked, charged buffer; verify its CRC and
iterate those same bytes. Retain at most one projected data block for one scan,
keyed by captured generation and block index. Load only selected columns, with
bounds, integrity and UTF-8/side/quantity checks. Charge data and offset buffers to
the existing foreground memory budget. Drop the previous block before admitting
a replacement. Open columns sequentially and close handles after reading; do not
retain a cache of mapped files or descriptors. Caches do not survive a scan.

A FrameReader already owns one verified decoded frame and its reservation. Also
retain its checked logical base. Serve a read within that frame from the verified
bytes; misses and cross-frame reads retain existing index/frame validation and
checksums. Keep decoded/frame allocations bounded by the existing decoder limits.

Use a dedicated release workload executable with deterministic input, independent
reference checking and external OS observations. Keep the primary storage-library
benchmark separate from optional REST timing. Store measurements and profiler
artifacts, including failures to reach performance hypotheses.

## Consequences

Common sequential output avoids repeated maps, reads and index scans. Additional
charged block memory can produce explicit backpressure where scalar reads used
less memory; a scarce-budget unit verifies clean failure and released leases.
Corruption in later scans is checked again. Selected-column access preserves the
previous projection behavior; unselected column payloads are not opened.

A single block is simple and bounded but thrashes when chronological results
alternate across overlapping generations. The measured report records this
limitation. A bounded multi-block cache and sequential raw merge decoding remain
proposals, not part of this decision. No binary format, API, cursor binding,
CURRENT protocol, committed_rows semantics or durability guarantee changes.
