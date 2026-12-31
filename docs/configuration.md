# Configuration

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

## 1. Configuration sources

Priority, highest first:

1. Environment variables.
2. Selected TOML configuration file.
3. Built-in defaults.

The config file is selected by --config PATH, then MARKET_CONFIG_PATH,
then configs/default.toml.

Load and validate configuration before binding the REST listener.

Restart is required for configuration changes.
Hot reload is outside MVP.

## 2. Environment variables

Prefix: MARKET__
Nested separator: double underscore.

Examples:

    MARKET_CONFIG_PATH=/app/configs/production.toml
    MARKET__SERVER__HOST=0.0.0.0
    MARKET__SERVER__PORT=8080
    MARKET__STORAGE__DATA_DIR=/data
    MARKET__STORAGE__MEMORY_BUDGET_MB=256
    MARKET__DATASETS__TRADES__PARTITIONING__INTERVAL=1h
    MARKET__DATASETS__TRADES__COMPRESSION__ENABLED=true
    MARKET__DATASETS__TRADES__RETENTION__DURATION=30d

Supply the required engine connection string through the secret environment variable below.

    MDSE_DATABASE_URL

Never place credentials into version-controlled config samples.
Do not log resolved secrets.

## 3. Units and parsing

- Duration suffixes: ns, us, ms, s, m, h, d, w.
- d = 24 hours; w = 7 days.
- Partition intervals must be positive whole seconds.
- Configuration fields ending in _mb use MiB (1,048,576 bytes).
- Fields ending in _bytes use bytes.
- Persistent time fields use signed Unix nanoseconds.
- Reject overflow, invalid units and impossible combinations.
- Reject unknown configuration keys to detect misspellings.

## 4. Configuration reference

| Section | Responsibility |
|---|---|
| server | Listener, authentication policy, request/query limits |
| storage | Root directory, I/O, memory, lifecycle |
| datasets.trades | Schema and record limits |
| datasets.trades.partitioning | Partition width and UTC |
| datasets.trades.buffer | Per-buffer thresholds |
| datasets.trades.segment | Physical rotation and block size |
| datasets.trades.compression | Codec, delay and workers |
| datasets.trades.retention | Retention and check frequency |
| maintenance | Worker queue and free-space limits |
| logging | Log level and output format |
| metrics | Metrics endpoint |

See configs/default.toml for initial values.

## 5. Storage and memory validation

- All limits must be positive where applicable.
- Maintenance reservation must be smaller than total memory budget.
- Buffer and query work must fit in the remaining managed budget.
- A single accepted record must fit configured record limits.
- A compression/decompression block must fit its reservation.
- Reject configurations that cannot make progress under their
  own declared memory limits.
- Open-file and mapping limits must be enforced globally.
- Engine may flush or rotate before a nominal threshold when
  necessary for safety.

## 6. Partition changes

Persist the chosen interval, anchor and layout version in layout.toml.

Changing partition interval for an existing layout must fail
startup with a clear migration-required error.

Changing segment size or block size affects future segments.
Existing segments keep their recorded descriptors.

No migration tool is required in MVP.

## 7. Compression and retention

Compression delay is measured from sealing time.

A sealed segment becomes eligible when that delay has elapsed.
Workers process eligible segments periodically.

Retention uses the current wall-clock time and exchange_ts:

    cutoff = now_utc_ns - retention_duration_ns

Reject newly written trades older than cutoff.

Delete only fully expired segments, coordinating with readers,
active writes and compression.

Changing retention to a shorter duration can permanently delete
historical files after restart. Document this clearly.

## 8. Durability configuration

sync_on_flush defaults to false.
The normal buffered API acknowledgement remains non-durable.

sync_on_seal defaults to true.

Generation replacement and retirement metadata must use the
safe publication protocol regardless of normal flush policy.

Operational documentation must explain what each setting actually
synchronizes and which failures can still lose accepted data.

## 9. Docker

The M8 implementation provides:

    infrastructure/docker/market-data-server/Dockerfile
    infrastructure/compose/compose.yaml

Use a multi-stage release build with pinned Rust toolchain.
Run the resulting binary as a non-root user.

Compose must include:
- Persistent data volume.
- Configuration mount.
- Environment variables.
- Health check.
- Resource limit examples.
- Graceful shutdown configuration.
- Correct relative build context from the compose file location.

For Docker, bind the server to 0.0.0.0 inside the container.
Publish its port to localhost by default.
Supply authentication or explicitly configure an isolated trusted network.

Through M9 the deployment excludes PostgreSQL, Redis and Kafka. M9 adds the console receiver. The [M10 configuration](../configs/kraken.toml) isolates PostgreSQL in the Kraken services and is not accepted by the M9 parser.

Launch from the repository root after setting ENGINE_PASSWORD, SYNC_PASSWORD and LIVE_PASSWORD. For the [metadata-only dev project](kraken-m10/operations.md#dev), set only the two passwords.

    docker compose -f infrastructure/compose/compose.yaml up --build

## 10. M1 implementation coverage

The bootstrap CLI loads and validates the complete default configuration.
Selected files must exist; partial TOML files inherit built-in defaults.
Unknown keys are rejected at every level, including environment override
paths. Environment values use the field's type: strings remain literal,
integers are decimal and booleans are `true` or `false`.
Files larger than 1 MiB are rejected and file reads are capped accordingly.
Durations are integer values checked against the signed i64 nanosecond range.
The host is an IPv4 or IPv6 address. Read modes are `mmap` and `buffered`;
Zstd configuration levels are 1 through 22. These are configuration values,
not implemented I/O or compression modes in M1.

Validation checks positive limits and operational intervals, supported
versions, UTC whole-second partitions, required sorting on seal, memory
reservation relationships, frame size limits and non-loopback listener
policy. Compression delay alone may be zero.

For static payload feasibility checks, a worst-case logical row occupies
`41 + max_trade_id_bytes` bytes (including its offset). One maximum batch,
concurrent maximum query payloads and one maximum buffer must fit the
foreground budget. Two logical blocks per compression worker must fit the
maintenance reserve. These checks exclude Rust allocation overhead, catalog
memory, JSON encoding and codec workspace. Runtime memory reservations,
backpressure and actual I/O resource enforcement belong to later milestones;
M1 does not claim that these checks alone enforce process memory usage.

M11 rejects the obsolete API token. Keep the listener isolated per ADR 0022.

## 11. M3 embedded engine

EngineConfig composes storage/trades settings with a transport-independent
max_batch_rows and queue_capacity. The server will compose these from its
request/maintenance settings in M6; it currently only validates configuration.

M3 applies actual bounded buffer/request reservations and a separate ingress
sublimit preserving writer progress. It additionally requires at least 16 file
handles and maintenance scratch of 2 MiB + 2 * max_trade_id_bytes. Invalid
combinations fail before opening the data root. See
[M3 memory, scheduling and failure behavior](m3-write-engine.md).

Flush/rotation/shutdown settings execute starting in M3. M4 synchronizes immutable
generation publication; compression and retention execute starting in M5. A changed block_rows applies to newly created
segments; a recovered active generation retains its recorded block_rows.

## 12. M4 embedded queries and sealing

Read mode, maximum open/mapped files and foreground/maintenance budgets now
execute in the engine query and sealing paths. Only sealed immutable files use
mmap. Query opens share `max_open_files - 16`; mappings also reserve virtual bytes.
Sort workspace admission and disk preflight precede external sorting.
`open_with_disk_headroom` accepts `maintenance.min_free_disk_mb`; plain `open`
uses 128 MiB. The server will compose these settings in M6. See
[M4 behavior and limitations](m4-query-engine.md).

## 13. M5 embedded maintenance

Compression and retention now execute in the library. Compose the full parsed
maintenance section with `StorageEngine::open_with_maintenance`. Existing `open`
uses MaintenanceConfig defaults; `open_with_disk_headroom` overrides only headroom.
Positive worker/queue/timer limits, supported codec/level, codec memory feasibility
and file-handle capacity are validated before use. Scheduling may use fewer than
all configured workers to preserve sealing progress. See [M5 resource formulas,
codec caps, shutdown and failure policy](m5-maintenance.md).

Retention uses wall time, rejects an expired batch before accepting any row, and
retires only fully expired segments including their buffers. Exactly-cutoff rows
are allowed. **Enabling retention or shortening duration may permanently delete
historical files on the next open.** Tombstones preserve identity after cleanup.
Compression delay/check, retention check and periodic cleanup intervals now apply.
Explicit flush/shutdown and retirement also attempt safe cleanup.

## 14. M6 REST composition

The binary now starts a listener and composes all validated storage/maintenance
settings into the engine. MDSE_DATABASE_URL is required for registry startup. HTTP is unauthenticated. Request/query/response limits,
concurrency, timeout, logging level/format and metrics enablement now execute.

The adapter additionally requires request >=256 bytes and response >=1024 bytes,
platform-representable limits and sufficient foreground memory for network/thread
allowances plus one maximum HTTP request. Runtime memory pressure still returns
429; configured maxima are admission caps. See [exact M6 formulas and shutdown
limits](m6-rest.md). The default server persists data and blocks until a termination
signal; `--help` remains a no-I/O usage command. Docker configuration is implemented in M8; see [deployment guide](deployment.md).

## 15. M8 deployment examples

`configs/development.toml` binds loopback, uses ./data/development-m11, text/debug logs,
unsynchronized flush and disabled retention for historical fixtures.
`configs/production.toml` binds 0.0.0.0:8080, requires network isolation, stores under
/var/lib/mdse, enables synchronized flush/seal and 30-day retention, and uses JSON
logs. They are partial overlays over unchanged built-in defaults, with inline unit
checks for policy/validation and environment precedence. Review deletion behavior
before attaching existing historical data; neither config changes buffered-write
acknowledgment durability or the persisted partition layout.

Compose mounts production read-only at /etc/mdse/production.toml and sets
MARKET_CONFIG_PATH. Explicit CLI --config still takes precedence; declared MARKET__
overrides still win over TOML. MDSE_HTTP_PORT changes the localhost host port only;
MDSE_IMAGE selects the server image. MDSE_CONSOLE_IMAGE, MDSE_SYNC_IMAGE and MDSE_LIVE_IMAGE select the other application images. Configuration changes require restart.
The image/Compose health check assumes container port 8080; change health and port
mapping together if overriding the listener. RAM/CPU/PID/FD/stop/log limits are
container examples, distinct from engine managed budgets. See [deployment and
verified smoke commands](deployment.md).

## 16. M9 candle configuration

The [global fragment](candles-v3/examples/config-fragment.toml)
illustrates startup TOML with the usual environment precedence, including
MARKET__DATASETS__CANDLES__CLOSE_TICK=250ms. Its example values enable production,
cap intervals at 16 per UUID, tick every 250ms, bound pending rebuilds at 128
with one worker, partition at 30d, delay compression by 2h and disable candle
retention. Validate memory for the extended row widths, ID cache, windows,
workers and queue. Global enabled=false pauses production, preserves historical
reads and marks the paused range for replay.

[Instrument settings](candles-v3/examples/metadata.toml) change through the
revisioned REST operation without a process restart. Missing section means
off, revision 0 and no intervals. No global interval list applies. Modes are
off, direct (imports), derived (trades) and hybrid (both). Only off permits
an empty list. Support 1m, 5m, 15m, 30m, 1h, 4h, 12h, 1d and 1w. Normalize
60m to 1h before duplicate checks. Reject calendar months, nonpositive,
overflowing or excessive intervals. The default allowed_lateness is 5s.

Serialize changes with writes. For newly enabled derived intervals replay the
current window from one snapshot and apply subsequent changes once. Mark an
incomplete start partial or unverified. Older history requires explicit rebuild.
Removal preserves history and marks interrupted derived windows closed, partial,
reason=disabled. Re-enable by recomputing the current derived window.
See [ADR 0016](decisions/0016-m9-time-candles.md) for direct revision handling.

## 17. M9 ZeroMQ settings

See [example values](candles-v3/examples/config-fragment.toml). The server
binds PUSH and the console connects PULL. Both use the TOML and MARKET__
precedence rules. Override MARKET__EVENTS__ZEROMQ__BIND on the server and
MARKET__EVENTS__ZEROMQ__CONNECT on the console for Compose. Candle mode off
still emits accepted trades. The embedded storage library needs no sockets.

Validate endpoints, positive finite limits and checked allocation sizes.
Bound the application queue by messages and bytes, socket queues by their
respective high-water marks and each frame by max_frame_bytes. Include
in-flight encoding, queue reservations and receiver memory in capacity plans.
Reject impossible single-event configurations. A batch that can never fit
the configured publication budget needs a smaller batch (413 BATCH_TOO_LARGE).
Temporary contention returns 429 BACKPRESSURE. The defaults are starting points for capacity tests.

## M11 implementation and remaining acceptance checks

Use MDSE_DATABASE_URL for the server role, KRAKEN_SYNC_DATABASE_URL for sync
and KRAKEN_LIVE_DATABASE_URL for live. These secrets come from the process
environment. The development launcher writes local profiles from the private
Compose environment file. Do not mix databases and storage directories.

The following server bounds are fixed in this version. The pool permits ten
connections. Connection timeout is 3 s, statement timeout 15 s and lock timeout
5 s. Startup retries use exponential delays from 1 to 15 s. Reconciliation
waits 2 s between passes. Registry capacity is the smaller of 100,000 entries
and floor(memory_budget_mb × 1,048,576 / 16 / 2,048). Each slot reserves
2,048 bytes from the storage budget. Instrument settings are stored in
[PostgreSQL](catalog-m11/engine.md).

M11 rejects obsolete Bearer deployment settings with a redacted migration error.
Only loopback or an explicitly isolated container listener is allowed.
