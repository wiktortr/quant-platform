#!/bin/sh
set -eu
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --single-transaction -f - -v ON_ERROR_STOP=1 <<'SQL'
\getenv pass LIVE_PASSWORD
\getenv sync SYNC_PASSWORD
\getenv engine ENGINE_PASSWORD
CREATE ROLE mdse_sync LOGIN PASSWORD :'sync';
CREATE ROLE mdse_engine LOGIN PASSWORD :'engine';
CREATE ROLE mdse_live LOGIN PASSWORD :'pass';
ALTER ROLE mdse_live SET default_transaction_read_only = on;
\i /docker-entrypoint-initdb.d/sql/001.sql
\i /docker-entrypoint-initdb.d/sql/002.sql
INSERT INTO system.schema_versions(version,checksum)
SELECT v,encode(sha256(pg_read_binary_file('/docker-entrypoint-initdb.d/sql/00'||v||'.sql')),'hex')
FROM generate_series(1,2) v;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA engine,system,collection,catalog TO mdse_engine,mdse_sync;
GRANT SELECT ON ALL TABLES IN SCHEMA public,system,collection,catalog,engine TO mdse_engine,mdse_sync;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA public,system,collection,catalog TO mdse_engine,mdse_sync;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA engine TO mdse_engine;
GRANT INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA engine TO mdse_engine;
GRANT INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA public TO mdse_sync;
GRANT INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA catalog,collection TO mdse_engine,mdse_sync;
GRANT INSERT,UPDATE ON system.sync_jobs TO mdse_engine,mdse_sync;
GRANT INSERT,UPDATE ON system.catalog_runs TO mdse_sync;
GRANT INSERT,UPDATE ON public.control,public.instrument_policy,public.selection_versions TO mdse_engine;
SQL
