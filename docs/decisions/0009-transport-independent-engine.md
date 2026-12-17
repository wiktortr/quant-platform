# ADR-0009: Transport-independent storage engine

Status: Accepted for MVP specification.

## Context

REST is appropriate for the first implementation. ZeroMQ may become useful later.

## Decision

Keep storage operations independent of transport. Place REST DTOs and transport logic outside market-storage.

## Alternatives considered

Embed HTTP or ZeroMQ into the storage library.

## Consequences

The same engine can serve multiple interfaces and embedded clients. Transport adapters require separate contract and integration tests.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
