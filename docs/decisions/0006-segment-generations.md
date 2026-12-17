# ADR-0006: Immutable generations and CURRENT

Status: Accepted for MVP specification.

## Context

Sealing, sorting and compression may replace physical files while queries are running.

## Decision

Create replacement generations and select them using atomic CURRENT file publication. Pin old generations until readers finish.

## Alternatives considered

In-place rewriting or replacing non-empty directories.

## Consequences

Safe immutable read views and crash reconciliation. Temporary disk amplification and deferred cleanup.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
