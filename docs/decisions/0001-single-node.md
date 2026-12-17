# ADR-0001: Single-node architecture

Status: Accepted for MVP specification.

## Context

A high-performance local engine is the initial product.

## Decision

Implement one node using a local filesystem and one owning process. Do not implement sharding or replication.

## Alternatives considered

Distributed storage or an external database from day one.

## Consequences

Simpler implementation and testing. Machine failure can cause unavailability. Multi-node ownership and routing are future work.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
