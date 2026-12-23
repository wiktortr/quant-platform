# M6 — REST server and client

`market-data-server` now opens the engine and serves HTTP/1 until Ctrl-C/SIGTERM.
The [OpenAPI 3.1 document](openapi.json) describes all required routes and is also
served at `/openapi.json`. The storage library remains independent of HTTP.
See [M6 report](milestones/m6.md) for measured verification.

## Startup and shutdown

Configuration selection/precedence is unchanged. The CLI loads configuration and
credentials before constructing its runtime, validates listener policy again with
the actual credential, initializes structured JSON/text logging, and opens/rebuilds
the engine on a blocking worker before binding. Invalid configuration, ownership
conflict or startup corruption fails closed with a generic nonzero exit; no
partially initialized listener is exposed. Correct the data/configuration and
restart to recover from failed initialization.

The CLI uses two async runtime threads and at most min(request limit, 64) blocking
threads, with 1 MiB stacks. All storage operations and response construction run
on blocking workers. Embedded applications must call Application::open from an
appropriate blocking context. `runtime::serve` also accepts an already-bound
listener for tests/embedding.

SIGTERM/Ctrl-C stops accepting connections, marks readiness unavailable, drains
connections, waits for admitted blocking work, then explicitly shuts down the
engine (including M5 queued maintenance). Connection draining and work waiting
use the configured shutdown timeout. OS disk I/O cannot be forcibly cancelled;
blocking work/root ownership can outlive an HTTP timeout and runtime teardown
can wait longer for such work. A shutdown failure returns a nonzero process
status. Buffered writes, normal flush and lost replies retain their documented
non-durable/uncertain-acceptance semantics.

## Authentication and transport bounds

`MARKET_API_TOKEN` optionally protects every API, inspection, flush, metrics and
OpenAPI route. A configured token is required even on loopback. Non-loopback
binding still requires a token or explicit isolated-network opt-in. Credentials
must be nonempty visible ASCII, at most 4096 bytes; empty means disabled.
Invalid/non-UTF-8 credentials fail startup. Credentials are excluded from Debug,
logs and error messages. Comparison uses the established subtle constant-time
comparison. Generic `/health/live` and `/health/ready` are public.

The connection cap equals `max_concurrent_requests`; excess accepted sockets are
closed before HTTP service. Connections use a 16 KiB HTTP parser buffer and
configured header timeout. Application URI length is capped at 8192 bytes and
route/query structures have fixed bounds. HTTP syntax errors can be rejected by
the HTTP parser before the JSON API is invoked.

Request, query and single-manual-flush admission use immediate bounded semaphore
acquisition (429 on exhaustion). Bodies are capped before deserialization; unknown
JSON fields, duplicate/unknown query parameters and invalid identifiers/limits
are rejected. JSON POSTs require application/json. HTTP byte bounds must fit a
request/error envelope (minimum request 256, response 1024 bytes).

The engine's foreground budget also charges the network adapter: a conservative
`N * (2 MiB + 64 KiB) + 2 MiB` connection/worker allowance and per-request
`4 * declared_body_bytes + 3 * max_response_bytes + 8192`. Unknown-length POSTs
reserve the full configured body bound. Startup probes that one worst-case HTTP
request can be admitted. These are conservative controlled-work reservations,
not total RSS or kernel-buffer limits; upper concurrency settings are caps, not
a promise that every maximum-sized request fits concurrently.

Request timeout covers body reading, engine work and response construction.
Started blocking operations retain request/query/flush permits and memory after
an HTTP timeout/disconnect; a timed-out write may still accept records. Encoded
response bytes retain their memory/admission lease until released by transport.
Slow response consumers consume bounded connection/memory capacity.

## Operations and errors

Instrument registration persists before 201; identical registration is 200 and
scale conflicts are 409. Every trade field is validated before writer processing.
Timestamps, prices and quantities are decimal i64 strings; counters/byte sizes
use unsigned decimal strings. Quantity must be positive, IDs remain exact UTF-8,
and only selected fields appear in projected query rows.

Range queries use `[from,to)` and engine pagination/tie ordering. Both row and
actual encoded byte bounds apply. Engine byte budgeting can shorten trade pages;
inspection responses that cannot fit return 413 RESPONSE_TOO_LARGE (reduce limit).
Cursors bind normalized filters/projection, limit and view revision; changes
return 409 CURSOR_STALE. Invalid tokens return 400. Tokens are process-bound and
must be replaced with a fresh query after restart.

All application errors use ErrorResponse and generic messages; filesystem paths,
credentials and Rust error details are not returned. Partial writes include exact
accepted input prefix ranges and rejected counts with PARTIAL_WRITE/500. Retention
rejections are 422 DATA_OUTSIDE_RETENTION before any acceptance; resource exhaustion
is 429, OS storage-full is 507, corruption is 500. Request timeout/unavailability
is 503. A lost/timed-out reply must never be treated as proof of zero acceptance.

Manual flush accepts `{}` or an instrument_id. The latter flushes only that
instrument. It captures the owner's accepted-write boundary. `sync_on_flush`
in the response describes configured policy, not a new durability guarantee;
a failed flush can have advanced some committed prefixes and requires recovery
according to the engine error state.

## Catalog inspection and readiness

Every documented storage endpoint is implemented, including instrument-wide and
partition-scoped segment lists/details. Inspection obtains an owned, memory-charged
catalog snapshot, with RAM extrema and counts coordinated by the writer; no request
scans filesystem payloads or decompresses data. The implementation copies bounded
catalog metadata for the full view before filtering; large catalogs can therefore
backpressure inspection even for small output pages. Segment JSON is constructed
only for the selected page. Maintenance progress states are observed advisory
worker status, while row visibility/counts come from the coordinated owner view.

Segment details include all six data files and raw trade-ID offsets, original and
encoded sizes, codec/level, index descriptors, timestamps, integrity provenance,
ratio and retired-generation statistics. Ratios include offsets and exclude indexes;
current/retired generation byte totals include data/offset/index file lengths and
exclude segment.meta. Logical bytes include raw columns/offsets and buffered rows.

Temporary file lengths and OS available capacity are sampled at startup and
periodic cleanup, not per request. A sample may race temporary renames and is
approximate. The global sample/time is also identified on instrument stats; it
is not a per-instrument free-space allocation. These are file lengths, not disk
allocated blocks. Active catalog statistics update with the owner independently
of disk sampling.

Live is 200 while serving. Ready is 503 after shutdown begins, owner failure or
observed query corruption. A failed integrity query conservatively marks its
captured candidate generations unavailable; inspection reports `corrupted`, and
writes to that instrument fail closed until repair/reopen. Other instruments can
remain readable. The integrity inspection label records validation at open or
publication, not a new full verification on every inspection request.

Metrics expose aggregate requests/errors, accepted/rejected trades, query rows,
managed memory, buffers, maintenance queue and retired generations, plus request
duration histogram counters. There are no UUID labels. Disabling metrics returns
404. No throughput/latency performance claim follows from these counters.

## External client and reproduction

`market-client` supplies Client/ClientConfig, registration/read/list, WriteTrades,
TradeQuery paging, scoped flush, inspection, health, metrics and OpenAPI. It uses
Reqwest/Rustls, bounded bodies/responses/URI and immediate concurrency admission.
Redirects, automatic retries and environment proxies are disabled; TLS certificate
verification uses the established library. Partial acceptance remains available
in the typed Api error. Inspect accepts storage path components and returns bounded
JSON; typed trade responses verify instrument, count, projection and domain fields.
The client has no storage/server dependency.

```sh
cargo build --workspace
python3 scripts/m6_smoke.py
```

The smoke script uses only a temporary data root, a local ephemeral port and an
isolated random test credential. It checks the real CLI and SIGTERM. To validate
OpenAPI and actual response schemas as measured in this session:

```sh
python3 -m pip install --target /private/tmp/mdse-openapi-validation openapi-spec-validator==0.7.2
python3 scripts/m6_smoke.py --schema-python-path /private/tmp/mdse-openapi-validation
```

Tests require permission to bind/connect to localhost. Compression/retention
library examples remain available; M7 benchmarks and M8 deployment are not part
of M6.

## Final client response validation

The client validates successful registration against the requested UUID/scales,
checks fetched/listed metadata through the domain rules, and enforces the requested
instrument-page count and cursor bound. A successful write response must report
exactly the submitted count, zero rejected rows and `durability="buffered"`.
Malformed HTTP 200 responses return ClientError::Protocol. They are never retried;
an invalid write response leaves acceptance uncertain just as other lost or
untrustworthy acknowledgments do. Server wire contracts/error shapes are unchanged.
Inline client HTTP tests exercise wrong identities/scales, oversized pages and
inconsistent acknowledgment counts/durability using scripted local peers. See
[final verification](reports/final-verification-2026-12-23.md).
