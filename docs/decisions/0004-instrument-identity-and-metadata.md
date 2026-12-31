# ADR-0004: UUID v7 and local instrument metadata

> M11 changes instrument registry persistence under [ADR 0020](0020-m11-postgres-registry.md). Earlier releases retain this decision.

Status: Accepted for MVP specification.

## Context

The storage engine needs identity and fixed-point scales, not full exchange metadata.

## Decision

Use caller-supplied UUID v7. Persist UUID and immutable scales in metadata.toml. Do not persist UUID inside segment generations.

## Alternatives considered

PostgreSQL from day one, numeric global IDs, or repeated UUID columns.

## Consequences

Self-contained instrument directories with little overhead. Detached generation files cannot identify their instrument. Changing scales requires migration or a new identity.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
