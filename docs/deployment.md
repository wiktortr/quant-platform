# Linux and Docker deployment

> M11 runtime and verification status are documented in the [runbook](catalog-m11/runbook.md). Earlier milestone sections describe their original baseline.

MDSE runs as one owner of a local filesystem directory. REST is the only MVP
network transport; the storage library remains usable directly. Use a Linux local
filesystem with reliable file locking, atomic same-directory rename and file /
directory synchronization. Network shares and multiple writers are unsupported.
Docker Desktop's Linux VM is suitable for the local smoke; it does not validate
native-Linux physical power-loss behavior.

## Build and start

From the repository root, with Docker Engine and Compose installed/running:

```sh
# Generate once for a fresh deployment. Keep the values for subsequent starts.
export SYNC_PASSWORD="$(openssl rand -hex 24)"
export LIVE_PASSWORD="$(openssl rand -hex 24)"
export ENGINE_PASSWORD="$(openssl rand -hex 32)"
docker compose -f infrastructure/compose/compose.yaml up --build -d --wait
curl --fail http://127.0.0.1:8080/health/ready
curl --fail http://127.0.0.1:8080/api/v1/storage/stats
```

Compose needs three distinct URL-safe database passwords. HTTP permits all administrative writes without authentication. Keep the Docker network private and the published address on loopback.
Use your secret manager for real deployments. Compose does not read the root
`.env.example` automatically; exporting variables as above is sufficient. Docker
administrators can inspect container environment, so restrict daemon access.
Never paste `docker compose config` or complete container inspection/environment
output into public logs because it can contain passwords. Do not bake credentials into
images, build arguments or TOML files.

The build context is `../..` relative to the Compose file, i.e. the repository root.
The full project includes four application images and private PostgreSQL 17.
Use the [metadata-only dev project](kraken-m10/operations.md#dev) for local processes.
Each application has its own Dockerfile and runtime binary. The identical builder
steps let BuildKit reuse a release build across all four images with
Cargo.lock and Rust 1.99.1. Official Rust/Debian base manifest digests are pinned;
Rust toolchain changes must update rust-toolchain.toml and Dockerfile together.
APT packages are resolved at build time, so this is not a bit-identical package
snapshot. Review/rebuild updated base digests regularly. Runtime has the server,
minimal runtime packages and curl for readiness; no Cargo/Rust compiler is copied.
The allowlist .dockerignore excludes local data, .env, Git/IDE state and reports.

The server executable is PID 1 (exec-form ENTRYPOINT), runs as UID/GID **10001:10001**, and
receives SIGTERM directly. Compose drops all capabilities, enables no-new-privileges
and uses a read-only root filesystem. Only `/var/lib/mdse` is writable. The image
prepares this empty directory with the runtime owner; Docker initializes the fresh
named volume from it. Existing/bind-mounted data must already have correct Linux
ownership/permissions. No privileged startup or automatic recursive chown is used.

The health check polls public `/health/ready` on container port 8080 with bounded
curl timeouts. Health only reports state; marking unhealthy does not itself restart
a container. `restart: unless-stopped` restarts exited containers. Do not treat
health failure as authorization to delete/repair storage. Check exit status,
structured logs, disk space and authenticated inspection first.

## Configuration and resources

| Item | Default example |
|---|---|
| Host address | 127.0.0.1:8080 only |
| Container listener | 0.0.0.0:8080, private network required |
| `MDSE_HTTP_PORT` | 8080 (host port only) |
| `MDSE_IMAGE` | mdse:local |
| Config mount | configs/production.toml → /etc/mdse/production.toml, read-only |
| Config selection | MARKET_CONFIG_PATH=/etc/mdse/production.toml |
| Persistent data | project-scoped named volume → /var/lib/mdse |
| Engine managed memory | 256 MiB total, 96 MiB maintenance reserve |
| Container limits | 1 GiB RAM, 2 CPUs, 128 processes/threads, 1024 file descriptors |
| Logs | JSON to stdout; Docker rotates 3 × 10 MiB |
| Stop policy | SIGTERM, 90 s grace before Docker may SIGKILL |

Limits are initial examples, not measured production capacity. Engine reservations
exclude all process/native/allocator/page-cache costs; keep headroom and monitor
container RSS/OOM, page cache, temporary sorting/compression disk growth and pinned
retired generations. Startup catalog memory and workload distribution also matter.
A cgroup OOM kill can lose unflushed data. Use M7 measurements to tune workloads,
not its finite RSS samples as a universal maximum.

The production TOML explicitly uses `sync_on_flush=true`, `sync_on_seal=true`,
30 s storage shutdown timeout, and **30-day retention enabled**. Buffered API
acknowledgments still mean acceptance, not durable commit. There is no WAL or
exactly-once retry guarantee. Synchronization completes at flush/seal boundaries;
process/container/VM/device/power failures can still lose recently accepted data.
committed_rows is a visibility boundary. A persistent volume is not a backup.

**Review retention before attaching existing data.** Enabling or shortening it can
permanently retire expired segments at startup or periodic checks. Development TOML
keeps retention disabled for fixed historical fixtures; production uses current
exchange timestamps. Partition interval/layout/scales must match existing data.
Unsupported interval changes fail startup rather than migrating storage.

Config priority remains CLI --config, then MARKET_CONFIG_PATH, then default file;
MARKET__ environment values override selected TOML fields. The image sets only
MARKET_CONFIG_PATH and keeps the ordinary CLI. Add explicit MARKET__ entries to a
Compose override file to customize fields; shell variables are not automatically
forwarded unless declared by Compose. Restart/recreate after changes. If changing
the container port, update the listener, both health checks and port mapping
together; MDSE_HTTP_PORT changes only the host port. No hot reload is provided.

For direct local development, the following binds loopback and stores separate data:

```sh
cargo run -p market-data-server --release -- --config configs/development.toml
```

For direct Docker use with the embedded production config, create a named volume
and supply a reachable MDSE_DATABASE_URL on an isolated network. A fresh named volume inherits the image directory ownership:

```sh
docker build -t mdse:local -f infrastructure/docker/market-data-server/Dockerfile .
docker volume create mdse-data
docker run -d --name mdse --read-only --cap-drop ALL --security-opt no-new-privileges --memory 1g --cpus 2 --pids-limit 128 --stop-timeout 90 -p 127.0.0.1:8080:8080 -e MDSE_DATABASE_URL -e MARKET__SERVER__ALLOW_UNAUTHENTICATED_NON_LOOPBACK=true --mount source=mdse-data,target=/var/lib/mdse mdse:local
```

For native Linux bind mounts, prepare a dedicated empty directory with UID/GID
10001 ownership (e.g. administrator-managed `install -d -o 10001 -g 10001 -m 0750
/srv/mdse`). Container root must not own/modify arbitrary host paths. Do not apply
recursive permission changes to an existing dataset without reviewing ownership.
The single-owner lock rejects another writer; do not scale replicas against one
volume. Separate hosts/volumes are separate stores, not replication.

## Shutdown, replacement and recovery

```sh
docker compose -f infrastructure/compose/compose.yaml stop
docker compose -f infrastructure/compose/compose.yaml up -d --no-build --force-recreate --wait
```

Normal stop drains HTTP and requests engine shutdown, which flushes accepted buffers.
The 90 s grace exceeds nominal HTTP/storage drain windows but is not a bound on
kernel I/O or large synchronous sealing. Monitor shutdown duration and increase
the grace for measured slow workloads. At grace expiry Docker sends SIGKILL;
unflushed records may be lost. Do not report a killed process as clean shutdown.

Container replacement keeps the named volume, metadata, layout, CURRENT-selected
generations and committed prefixes. Recovery validates selected data and committed
prefixes and rejects detected corruption; do not delete checksums/indexes/CURRENT
to make readiness pass. Preserve a stopped copy for diagnosis and restore a verified
backup if needed. Engine-owned cleanup handles eligible retired generations;
never edit live mapped files or selectively copy generation files into the store.

`docker compose down` removes the containers/network while preserving the named
volume. **`docker compose down --volumes` deletes its data**; it is only appropriate
for deliberately disposable test projects. Keep the same Compose project name
when reusing data: `-p another-name` creates a different named volume. Before upgrades,
record image ID/digest, configuration, layout/scales and copy the full stopped root.
No format migration/downgrade tool is supplied. Roll back binaries only when format
compatibility is established; do not assume future versions share this MVP format.

For backup, stop cleanly first, verify exit code zero, and copy the entire root to
separate storage while no owner runs. For example `docker cp CONTAINER:/var/lib/mdse/.
./backup` from the stopped container. Preserve the whole directory tree and metadata;
keep backup timestamps/config/image information alongside it. Restore to a new empty
volume/directory, set runtime ownership, start with matching settings and verify
instrument/row/inspection results before accepting writes. A successful smoke is
not a tested backup rotation/restore service, replication or power-loss guarantee.

## Network and operations

The sample publishes only localhost. All Docker-network peers can access every endpoint without credentials. Isolate that network. Never publish port 8080 to untrusted clients.

Use `/health/live`, `/health/ready`, `/metrics` and Storage Inspection
for operations. Error JSON and logs do not include storage paths/credentials.
Monitor failures/backpressure, available disk/temporary and retired bytes, compression
queue/failures and process health. A failure is not an implicit authorization to
remove data, disable integrity validation or change identity/scales.

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo build --workspace --release
docker compose -f infrastructure/compose/compose.yaml build
python3 scripts/m8_smoke.py --image mdse:local
sh scripts/m10_compose.sh
python3 scripts/coverage.py
```

The Docker smoke creates a unique Compose project and random credentials/localhost port.
It checks effective non-root UID, PID 1, health, read-only config/root, capabilities,
authentication, exact signed i64/UTF-8 values, OpenAPI, flush, SIGTERM exit zero,
container replacement and metadata/rows surviving on the same volume. Tail rows
accepted after manual flush are verified after normal shutdown/reopen as well.
Only this newly generated project's containers/network/volume are deleted in cleanup;
user projects/volumes are never touched. Results are saved in
`target/deployment/m8-smoke.json`; performance and coverage are separate runs.
CI builds the image and runs this smoke on Linux in addition to the Rust gates.

[M8 implementation report](milestones/m8.md) records actual checks/platforms and
remaining limits; [coverage report](reports/coverage-m8-2026-12-23.md) records both
independent scopes. Docker reference semantics: [Compose services](https://docs.docker.com/reference/compose-file/services/),
[volumes](https://docs.docker.com/engine/storage/volumes/) and
[official Rust images](https://hub.docker.com/_/rust).

Final verification additionally checks smoke-report outcomes with
`python3 -m unittest scripts.m8_smoke -v`. The JSON status is successful only after
all verification and cleanup complete. Errors, including a cleanup exception after
otherwise successful HTTP checks, remain failures in both process outcome and the
saved report. [Final verification](reports/final-verification-2026-12-23.md) records
actual normal and injected-failure runs; this does not change server behavior.

## M9 first deployment and restart

Start with an empty directory or a fresh Compose volume and the updated client.
Keep previous roots separate. An unsupported format must fail explicitly.
Conversion belongs to a future tool. On subsequent starts reuse the same M9
volume and verify metadata, raw and compressed reads, pending repairs and
coverage. Monitor blocked trade expiry and disk space.

Use a trusted environment. Existing access controls apply equally to imports,
coverage and rebuild. The separate periodic provider client will use REST
and must never write the engine files directly.

### M9 console receiver

Build both binaries and run market-data-server and market-event-console as
separate non-root Compose services. Bind PUSH to tcp://0.0.0.0:5556 inside
the private Compose network. Connect PULL to tcp://market-data-server:5556.
Keep this port unpublished on the host. Only the server mounts the data
volume. Bound console resources and log rotation. Console logs contain market
data. Keep access restricted and exclude credentials.

Verify output with
`docker compose -f infrastructure/compose/compose.yaml logs --no-log-prefix market-event-console`.
Allow either startup order. On shutdown stop ingress first, drain the publisher
within its deadline while the console runs, then stop the receiver. Report
outstanding sends on timeout. A blocked stdout can eventually throttle writes.

Monitor `mdse_events_pending`, `mdse_events_pending_bytes`, their high-water
marks `mdse_events_peak_pending` and `mdse_events_peak_bytes`, plus
`mdse_events_retries_total` and `mdse_events_rejected_batches_total`.
Compare `mdse_events_accepted_total` and `mdse_events_sent_total` by event type
with console output. A successful socket send does not prove receipt.
The console has no durable offset. Reconcile gaps with REST reads.
Size storage.shutdown_timeout and the container grace period for the
number of active instruments. The 100-instrument benchmark exceeded the
default 30-second storage deadline on the development host.

## M10 service topology

See the [M10 specification](milestones/m10.md). See the [operator guide](kraken-m10/operations.md) for deployment and current limitations.

## M11 implementation and remaining acceptance checks

Follow the [migration and rollback plan](catalog-m11/migration.md) only during
an authorized cutover. Both Compose variants use metadata. Dev starts only
PostgreSQL. Full Compose waits for migration and server readiness and exposes
only loopback HTTP. Keep PostgreSQL and ZeroMQ private. Regenerate RustRover
profiles with distinct database credentials for the server and adapters.
[ADR 0022](decisions/0022-m11-rest-access.md) removes HTTP authentication.
Every client with network access can administer M11. Do not publish it to an
untrusted network. The M10 commands above still require their existing credentials.
