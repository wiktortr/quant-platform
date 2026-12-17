# ADR-0002: Physical columnar storage

Status: Accepted for MVP specification.

## Context

Market queries frequently select only timestamps and a few columns.

## Decision

Store each column in a separate binary file. A logical segment is a directory, not a monolithic data file.

## Alternatives considered

Row-oriented records or one combined columnar segment file.

## Consequences

Simple fixed-width addressing and selective mmap. More filesystem entries and stricter column consistency requirements.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
