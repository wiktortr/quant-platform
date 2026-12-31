# REST API Specification

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

Base URL: /api/v1
Transport: HTTP with JSON.
Recommended server: Axum and Tokio.

This document defines the MVP contract.
The implementation must supply matching OpenAPI 3.1 documentation.

## 1. Common conventions

- Instrument IDs are canonical UUID v7 strings.
- Timestamps and signed i64 prices/quantities use decimal JSON strings.
- Large row counters and byte sizes use decimal JSON strings.
- Small counts, scale values and page limits may be JSON numbers.
- Time ranges are half-open [from, to).
- Partition IDs are canonical storage partition names.
- Segment IDs are strings, unique within a partition.
- Responses must not expose absolute filesystem paths.
- Unknown fields in write bodies should be rejected.
- Error responses must follow one documented structure.
- Limit body size, batch rows, query rows, concurrent requests
  and response size.

## 2. Endpoint inventory

| Method | Path |
|---|---|
| POST | /api/v1/instruments |
| GET | /api/v1/instruments |
| GET | /api/v1/instruments/{uuid} |
| POST | /api/v1/trades |
| GET | /api/v1/trades/{uuid} |
| GET | /api/v1/storage/datasets |
| GET | /api/v1/storage/stats |
| GET | /api/v1/storage/trades/{uuid}/stats |
| GET | /api/v1/storage/trades/{uuid}/partitions |
| GET | /api/v1/storage/trades/{uuid}/segments |
| GET | /api/v1/storage/trades/{uuid}/partitions/{partition}/segments |
| GET | /api/v1/storage/trades/{uuid}/partitions/{partition}/segments/{segment} |
| POST | /api/v1/storage/flush |
| GET | /health/live |
| GET | /health/ready |
| GET | /metrics |

No destructive public endpoint is required in MVP.

## 3. Instrument management

### POST /api/v1/instruments

Request:

    {
      "uuid": "019b2a1c-7f10-7000-8000-123456789abc",
      "price_scale": 8,
      "quantity_scale": 6
    }

Responses:
- 201 Created: instrument registered.
- 200 OK: identical registration already exists.
- 409 Conflict: existing UUID has different scales.
- 400 Bad Request: invalid UUID or scale.

Successful response returns the instrument metadata.

Persist metadata before returning success.

### GET /api/v1/instruments

Parameters: limit, cursor.

Response:

    {
      "items": [
        {
          "uuid": "019b2a1c-7f10-7000-8000-123456789abc",
          "price_scale": 8,
          "quantity_scale": 6
        }
      ],
      "next_cursor": null
    }

### GET /api/v1/instruments/{uuid}

Return the registered instrument metadata or 404.

## 4. Batch write

### POST /api/v1/trades

Request:

    {
      "instrument_id": "019b2a1c-7f10-7000-8000-123456789abc",
      "trades": [
        {
          "exchange_ts": "1797465600000000000",
          "receive_ts": "1797465600001000000",
          "price": "105000000",
          "quantity": "15000",
          "side": "buy",
          "trade_id": "exchange-trade-001"
        }
      ]
    }

Side values: buy, sell, unknown.

Validate the complete request before write processing starts.

The example assumes the timestamp is within the current
retention window.

Successful response:

    {
      "accepted": 1,
      "rejected": 0,
      "durability": "buffered"
    }

HTTP 200 means all indicated rows were accepted into the write path.
It does not imply fsync or crash-safe durability.

If operating errors cause partial acceptance, return a structured
error that reports accepted input positions or ranges explicitly.

Example:

    {
      "error": {
        "code": "PARTIAL_WRITE",
        "message": "Storage capacity exceeded",
        "retryable": true
      },
      "accepted": 2,
      "rejected": 1,
      "accepted_ranges": [
        {"start": 0, "end": 2}
      ]
    }

Positions are zero-based, end exclusive.

The client must understand that a lost HTTP response leaves
acceptance uncertain. Blind retries may introduce duplicates.

For the MVP, prefer accepting a fully validated batch atomically
into bounded memory where practical, while documenting that this
is not durable transactional storage.

## 5. Range query

### GET /api/v1/trades/{uuid}

Parameters:

| Parameter | Meaning |
|---|---|
| from | Required exchange_ts lower bound |
| to | Required exchange_ts exclusive upper bound |
| columns | Optional comma-separated field names |
| limit | Maximum returned records |
| cursor | Opaque continuation token |

Require from < to.

Default projection: all trade fields.
Allowed columns: exchange_ts, receive_ts, price, quantity, side,
trade_id.

Example:

    GET /api/v1/trades/{uuid}?from=1797465600000000000&to=1797469200000000000&columns=exchange_ts,price&limit=1000

Response:

    {
      "instrument_id": "019b2a1c-7f10-7000-8000-123456789abc",
      "count": 1,
      "columns": ["exchange_ts", "price"],
      "trades": [
        {
          "exchange_ts": "1797465600000000000",
          "price": "105000000"
        }
      ],
      "next_cursor": null
    }

Only selected columns appear in each record.
The engine may internally read exchange_ts even if not selected.

Clients obtain fixed-point scales through the instrument endpoint.

### Pagination

Order results by exchange_ts, segment identity and logical row ordinal
within a fixed visibility revision.

Use opaque cursors that bind the query, instrument and revision.

If the relevant visibility revision changes between pages,
return 409 CURSOR_STALE and require a fresh query.

This intentionally avoids persistent snapshot sessions in MVP.
It can cause cursor retries on actively written instruments.
Historical pagination and a future streaming transport may reduce
that limitation.

Do not paginate by timestamp alone: multiple rows can share a timestamp.

Enforce a response-byte budget as well as a row limit.

## 6. Storage inspection API

Inspection data must come from consistent catalog snapshots.
Do not perform a full filesystem scan or decompress rows per request.

### GET /api/v1/storage/datasets

    {
      "items": [
        {"name": "trades", "layout_version": 1, "schema_version": 1}
      ]
    }

### GET /api/v1/storage/stats

Return aggregate engine statistics, including:

- uptime_seconds
- instrument_count
- partition_count
- segment counts by lifecycle state
- compression counts by compression state
- committed_rows
- buffered_rows
- logical_data_bytes
- current_generation_bytes
- retired_generation_bytes
- temporary_bytes
- disk_available_bytes
- managed_memory_bytes
- memory_budget_bytes
- compression_queue_size
- maintenance state

Sealed and compressed are separate concepts.
Do not sum cross-category counts as if mutually exclusive.

Disk values must document whether they refer to file lengths,
actual allocated blocks or OS-reported available capacity.

### GET /api/v1/storage/trades/{uuid}/stats

Return the same instrument-specific row, partition, segment
and size statistics where applicable.

### GET /api/v1/storage/trades/{uuid}/partitions

Parameters: from, to, limit, cursor.

Each partition item includes:

- id
- start_ts
- end_ts
- segment_count
- active_segment_count
- compressed_segment_count
- committed_rows
- buffered_rows
- current_generation_bytes
- logical_data_bytes

Empty or missing intervals are not evidence of missing market trades.

### GET /api/v1/storage/trades/{uuid}/segments

Parameters:
- from, to
- partition
- state
- compression_state
- compressed
- limit, cursor

Example:

    {
      "items": [
        {
          "id": "000001",
          "partition": "2026-12-17T00-00-00Z",
          "generation": 2,
          "state": "sealed",
          "compression_state": "compressed",
          "committed_rows": "1000000",
          "buffered_rows": "0",
          "row_count": "1000000",
          "min_exchange_ts": "1797465600000000000",
          "max_exchange_ts": "1797469199999999999",
          "logical_data_bytes": "52000000",
          "current_generation_bytes": "14000000"
        }
      ],
      "next_cursor": null
    }

Numeric values above are illustrative, not measurements.

### GET /api/v1/storage/trades/{uuid}/partitions/{partition}/segments

Same response format and filters, scoped to one partition.

### GET /api/v1/storage/trades/{uuid}/partitions/{partition}/segments/{segment}

Return detailed segment information.

Required fields:

- id, partition, generation
- layout_version, format_version, schema_version
- state, compression_state
- created_at, sealed_at
- committed_rows, buffered_rows, row_count
- min_exchange_ts, max_exchange_ts
- sorted
- compression codec and level
- original and current column sizes
- compression ratio, when defined
- time/index entry counts and sizes
- integrity status
- per-column descriptors
- retired generation count and bytes, if present

Example:

    {
      "id": "000001",
      "partition": "2026-12-17T00-00-00Z",
      "generation": 2,
      "layout_version": 1,
      "format_version": 1,
      "schema_version": 1,
      "state": "sealed",
      "compression_state": "compressed",
      "committed_rows": "1000000",
      "buffered_rows": "0",
      "row_count": "1000000",
      "sorted": true,
      "compression": {
        "codec": "zstd",
        "level": 1
      },
      "indexes": {
        "time": {
          "type": "sparse_min_max",
          "entries": 123,
          "block_rows_max": 8192,
          "size_bytes": "3936"
        },
        "integrity": {
          "algorithm": "crc32"
        },
        "compression": {
          "available": true,
          "entries": 738
        }
      },
      "columns": [
        {
          "name": "price",
          "type": "i64",
          "original_bytes": "8000000",
          "encoded_bytes": "1800000",
          "codec": "zstd"
        }
      ]
    }

The example omits other column descriptors for brevity.
The implemented endpoint must return them all.

### Row count semantics

committed_rows:
    Published disk row prefix.

buffered_rows:
    Accepted rows visible from the memory buffer but not yet part
    of the committed prefix.

row_count:
    committed_rows + buffered_rows at the catalog snapshot.

committed_rows does not mean fsync was completed.

### Segment state

- active
- sealing
- sealed
- deleting
- corrupted

### Compression state

- uncompressed
- queued
- compressing
- compressed
- failed

Empty time ranges and unavailable ratios are represented as null.

## 7. System and maintenance

### POST /api/v1/storage/flush

Optional scope:

    {"instrument_id": "019b2a1c-7f10-7000-8000-123456789abc"}

Empty object means all instruments.

Flush accepted records up to the captured write boundary.

Return explicit success or partial failure.
Do not imply durable fsync unless the response states what was synced.

Limit parallel manual flush operations.

### GET /health/live

200 if the server process is running.

### GET /health/ready

200 if the engine is initialized and ready.
503 when not initialized, shutting down or critically degraded.

### GET /metrics

Prometheus-compatible metrics.
Do not include instrument UUIDs as default labels.

## 8. Error contracts

    {
      "error": {
        "code": "INVALID_TIME_RANGE",
        "message": "from must be less than to",
        "retryable": false
      }
    }

| HTTP status | Example codes |
|---|---|
| 400 | INVALID_UUID, INVALID_TIMESTAMP, INVALID_CURSOR |
| 401 | UNAUTHORIZED |
| 403 | FORBIDDEN |
| 404 | INSTRUMENT_NOT_FOUND, SEGMENT_NOT_FOUND |
| 409 | METADATA_CONFLICT, CURSOR_STALE |
| 413 | BATCH_TOO_LARGE, REQUEST_TOO_LARGE |
| 422 | DATA_OUTSIDE_RETENTION, INVALID_TRADE |
| 429 | BACKPRESSURE, TOO_MANY_REQUESTS |
| 500 | STORAGE_IO_ERROR, CORRUPTED_SEGMENT, PARTIAL_WRITE |
| 503 | ENGINE_UNAVAILABLE, SHUTTING_DOWN |
| 507 | INSUFFICIENT_STORAGE |

Do not leak internal file paths, secrets or stack traces.

## 9. API security

Default host: 127.0.0.1.

M11 exposes administrative HTTP without authentication. Bind loopback or
explicitly isolate the Compose network. See [access rules](catalog-m11/api.md).
Never expose the service to the Internet.

## 10. M9 outbound events

[ZeroMQ notifications](candles-v3/events.md) cover trades, direct snapshots
and derived updates including timer closure. REST handles commands and queries.

Keep commands and result semantics independent of HTTP.
Use versioned contracts that can support future binary encoding.

Keep socket dependencies in the server and console receiver.

## 11. M6 implementation

All endpoint inventory operations are implemented. The matching
[OpenAPI 3.1 document](openapi.json) is served at `/openapi.json` without authentication. See [M6 transport/resource/error details](m6-rest.md).
Application validation additionally identifies INVALID_SCALE, INVALID_COLUMNS,
INVALID_FILTER, INVALID_LIMIT, INVALID_PARTITION, INVALID_SEGMENT, INVALID_REQUEST
and RESPONSE_TOO_LARGE; unknown routes/methods return structured 404/405 errors.
Readiness 503 carries generic health status (or the common unavailable error).

Inspection counts/bytes are unsigned decimal strings; generation/version/scale
values are JSON integers. Details include raw trade-ID offsets as a descriptor.
Disk capacity/temporary lengths are timestamped periodic global samples, while
catalog row/size counts come from the request's owned visibility snapshot.
Cursors are process-bound; restart requires a fresh query. HTTP timeout does not
cancel an already started storage operation or prove that a write was rejected.

## 12. M9 REST extension

Section 2 describes the baseline. The [served OpenAPI](openapi.json) and
[full v3 contract](candles-v3/api.md) extends /api/v1. Follow [ADR 0016](decisions/0016-m9-time-candles.md).
Instrument detail includes candle settings and revision by default. Existing
server access rules apply to all new operations without a new operator role. Update OpenAPI and the Rust client together with the routes.

| Method and relative path | Behavior |
|---|---|
| POST /instruments, GET /instruments/{uuid} | Optional candle registration and revisioned metadata. Repeated registration without candles preserves settings. |
| PUT /instruments/{uuid}/candles | Replace with If-Match, initially "0". Return ETag, revision and effective_from_ns. Missing condition gives 428, mismatch 412. |
| POST /trades, GET /trades/{uuid} | Optional trade_type and sequence_id, explicit new projections. Keep the six-field default. Accept type as alias, reject disagreements with 422. Missing side/type means unknown. |
| POST /candles | One UUID and interval, full direct snapshots. Validate all keys, alignment, OHLC and breakdowns first. Report inserted, updated, unchanged or explicit partial acceptance. |
| GET /candles/{uuid} | Required interval and [from,to) on start_ts, ascending. Default effective, include_open=true, strict=false. Support columns, limit and cursor. |
| POST /candles/{uuid}/rebuild, GET /candles/jobs/{job_id} | Bounded derived repairs over whole windows, dry_run, 202 job ID and bounded status with skipped ranges. |
| PUT /storage/trades/{uuid}/coverage | Require evidence_id and input_revision from trade inspection. Reject changed input with 409. Refresh affected derived windows. |
| GET /storage/candles/{uuid}/stats, /partitions, /segments | Under the same instrument prefix require interval and direct or derived. Count physical versions separately from visible windows. |
| GET /storage/candles/{uuid}/partitions/{partition}/segments/{segment} | Segment details with the same interval and source filters. |

Include candles in dataset listing, aggregate stats and flush. Flush never
forces closure. Encode times, prices, quantities, sequences and large counts
as decimal strings. Positive configuration and candle revisions are JSON
integers up to 2^53−1. Absent configuration has revision zero.

Direct starts at revision 1. Identical retries are unchanged. Older or conflicting
revisions return 409. Closed corrections require a higher revision and
correction_reason. Never reopen or inherit omitted fields. A supplier's overdue
open record becomes stale without changing its revision.

Filter excluded open windows before [source selection](candles-v3/aggregation.md).
Prefer fresh, then closed, then complete > unverified > partial. Break ties
in favor of derived only for complete coverage. Never mix fields. Explicit
sources never fall back. Always retain identity, source, state, revision and
quality in projections. Unknown statistics are null. Return warnings for stale
fallback. Strict reads fail with 409 INCOMPLETE_DATA for stale, non-complete
or known gaps. Bind cursors to UUID, filters and view version. Changed results
give 409 CURSOR_STALE. Refresh by key and compare (source, revision).

## M10 provider input

POST /api/v1/ingest/trades and the optional ROUTER input use the same
[batch and acknowledgment](kraken-m10/engine.md). HTTP 200 includes partial
writes. Check processed before resubmitting a suffix. GET /api/v1/storage/ingest/stats
reports process counters, limits and retention. The Rust client exposes
ingest_trades and ingest_stats. POST /api/v1/trades retains M9 semantics.

## M11 implementation and remaining acceptance checks

The [M11 REST contract](catalog-m11/api.md) lists methods, filters, representations,
errors and concurrency checks. Catalog IDs and registered UUIDs are distinct.
Existing responses keep their default shape. M11 removes Bearer under
[ADR 0022](decisions/0022-m11-rest-access.md). Use [OpenAPI](openapi.json) for the current paths. The Rust client exposes
search_catalog for typed pages of CatalogHit and metadata for other catalog
operations, including conditional writes and idempotent jobs. Keep the listener
isolated even for reads. See [local setup](catalog-m11/runbook.md).
