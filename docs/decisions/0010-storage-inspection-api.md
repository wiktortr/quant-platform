# ADR-0010: Storage Inspection API

Status: Accepted for MVP specification.

## Context

Operators need visibility into physical storage and maintenance.

## Decision

Expose instrument, partition, segment, column, index and compression statistics through paginated catalog-backed REST endpoints.

## Alternatives considered

Inspect disk directories directly or scan/decompress files per request.

## Consequences

Useful diagnostics and future administrative UI. Catalog consistency, authorization and response limits are required.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
