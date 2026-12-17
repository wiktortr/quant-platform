# ADR-0003: No WAL; committed row prefixes

Status: Accepted for MVP specification.

## Context

The MVP permits loss of recent unsynchronized trade data.

## Decision

Do not implement WAL. Publish a common committed_rows boundary after successful column and index appends.

## Alternatives considered

Durable write-ahead logging or a transaction journal.

## Consequences

Lower write amplification, but accepted writes may be lost. Metadata publication and recovery must be explicit. A committed row prefix is not an fsync guarantee.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
