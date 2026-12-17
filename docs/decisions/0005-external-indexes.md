# ADR-0005: External indexes

Status: Accepted for MVP specification.

## Context

Raw columns should be simple binary arrays.

## Decision

Use separate time.idx, integrity.idx and compression.idx files. Keep custom indexes and segment descriptors out of data columns.

## Alternatives considered

Embedded index/footer structures or general-purpose tree indexes.

## Consequences

Selective access and independent index construction. Indexes must be validated and coordinated with committed data.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
