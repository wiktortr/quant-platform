#!/bin/sh
set -eu
# Keep the deployment smoke offline even if the host has provider settings.
export KRAKEN_SPOT_REST=http://127.0.0.1:1
export KRAKEN_DERIVATIVES_REST=http://127.0.0.1:1
export KRAKEN_CHARTS=http://127.0.0.1:1
export KRAKEN_DERIVATIVES_WS=ws://127.0.0.1:1
export ENGINE_PASSWORD="$(openssl rand -hex 24)"
export LIVE_PASSWORD="$(openssl rand -hex 24)"
export SYNC_PASSWORD="$(openssl rand -hex 24)"
export MDSE_HTTP_PORT=0
project="mdse-m10-$(openssl rand -hex 8)"
compose_m10() {
    docker compose -p "$project" -f infrastructure/compose/compose.yaml "$@"
}
compose_dev() {
    METADATA_PORT=0 docker compose -p "$project-dev" -f infrastructure/compose/compose.dev.yaml "$@"
}
trap 'compose_dev down -v; compose_m10 down -v' EXIT
[ "$(compose_dev config --services)" = metadata ]
compose_dev up -d --wait --wait-timeout 90
compose_dev port metadata 5432 | grep '^127[.]0[.]0[.]1:'
compose_dev exec -T metadata psql -U mdse_sync -d metadata -Atqc 'SELECT max(version) FROM system.schema_versions' | grep -x 2
compose_dev exec -T -e PGPASSWORD="$LIVE_PASSWORD" metadata psql -h 127.0.0.1 -U mdse_live -d metadata -Atqc 'SELECT count(*) FROM subscriptions' | grep -x 0
compose_dev exec -T metadata psql -U mdse_admin -d metadata -Atqc "SELECT bool_and(NOT has_schema_privilege(rolname,nspname,'CREATE')) FROM pg_roles CROSS JOIN pg_namespace WHERE rolname IN ('mdse_engine','mdse_live','mdse_sync') AND nspname IN ('public','engine','catalog','system','collection')" | grep -x t
compose_dev exec -T metadata psql -U mdse_admin -d metadata -Atqc "SELECT NOT has_table_privilege('mdse_live','catalog.assets','SELECT') AND NOT has_table_privilege('mdse_sync','engine.instrument_registry','UPDATE') AND NOT has_table_privilege('mdse_engine','system.schema_versions','UPDATE')" | grep -x t
compose_dev up -d --force-recreate --wait --wait-timeout 90
compose_dev exec -T metadata psql -U mdse_sync -d metadata -Atqc 'SELECT max(version) FROM system.schema_versions' | grep -x 2
compose_m10 up --no-build -d --wait --wait-timeout 120
for app in market-data-server market-event-console market-kraken-sync market-kraken-live; do
    [ "$(compose_m10 exec -T "$app" sh -c 'echo /usr/local/bin/market-*')" = "/usr/local/bin/$app" ]
done
compose_m10 exec -T market-kraken-sync market-kraken-sync migrate
compose_m10 exec -T metadata psql -U mdse_sync -d metadata -Atqc "SELECT has_table_privilege('mdse_live','subscriptions','SELECT') AND NOT has_table_privilege('mdse_live','instrument_policy','UPDATE')" | grep -x t
compose_m10 up --no-build -d --force-recreate --wait --wait-timeout 120 market-kraken-live
compose_m10 exec -T market-kraken-live curl -fsS http://127.0.0.1:8092/health/ready
