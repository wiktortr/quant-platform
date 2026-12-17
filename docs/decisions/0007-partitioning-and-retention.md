# ADR-0007: Configurable time partitions and retention

Status: Accepted for MVP specification.

## Context

Trade activity varies by instrument and time.

## Decision

Partition by exchange_ts using fixed configurable UTC durations. Version the layout. Apply configurable whole-segment retention.

## Alternatives considered

Hard-coded daily partitions or row-level deletion.

## Consequences

Flexible partition sizing and cheap deletion. Changing layout requires migration or a new layout version. Partially expired segments remain temporarily.

## References

- [Requirements](../requirements.md)
- [Architecture](../architecture.md)
- [Storage format](../storage-format.md)
