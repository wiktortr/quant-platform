# ADR 0013 — Bounded REST adapter and catalog inspection

Status: Accepted (implementation of the prescribed M6 scope)
Date: 2026-12-21

## Context

The existing API specification requires REST, exact integer strings, authenticated
inspection, bounded pagination and lifecycle. The storage owner and query engine
are synchronous and must remain usable without HTTP or an async runtime.

## Decision

Use Axum with a bounded Hyper HTTP/1 accept loop and Tokio blocking workers.
Bound connections, headers, body/response bytes, admitted requests, queries and
manual flushes. Charge network/serialization work to transport-neutral foreground
memory leases. Keep leases/permits inside detached blocking tasks after timeout
and inside encoded response ownership, so timeout/slow consumers cannot bypass
resource bounds. Drain work before explicit engine shutdown.

Keep wire DTOs and integer-string serialization in market-protocol; the server
maps them to domain/storage types. market-client uses bounded Reqwest requests,
standard Rustls verification and disables redirects/retries. Credentials are kept
separate from printable configuration; API failures are sanitized.

Add a transport-neutral owned catalog inspection snapshot and scoped flush to the
engine. Include RAM extrema and retired-generation totals. Cache disk capacity and
temporary lengths during periodic maintenance, not inspection requests. Bind
inspection cursors to normalized query, revision and observed maintenance states.
Persist no new metadata and change no binary layout/publication protocol.

Observed integrity failures make captured generations unavailable and are reflected
in inspection/readiness. Do not repair or silently omit corrupted data. Startup
remains fail closed; repair/reopen is required.

## Consequences

All published REST operations are usable without introducing a database/WAL or
coupling storage to HTTP. Large catalog copies/maximal requests can return explicit
backpressure. Disk samples are approximate and OS I/O can outlive HTTP/shutdown
reply deadlines. No exactly-once or additional durability guarantee is introduced.
The OpenAPI 3.1 document fixes concrete schemas for the previously specified API;
this decision changes no instrument/scales, layout version, committed_rows meaning
or MVP scope. TLS termination/deployment remain documented external/M8 concerns.
