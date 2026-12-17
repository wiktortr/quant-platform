# ADR-0008: Deferred block compression

Status: Accepted for MVP specification.

## Context

Compression must not dominate the ingestion critical path.

## Decision

Compress sealed generations asynchronously with independent Zstd frames per column and block. Store frame offsets externally.

## Alternatives considered

Inline compression or one stream for the entire segment.

## Consequences

Efficient selective decompression and adjustable scheduling. Additional worker resources and temporary disk space are required.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
