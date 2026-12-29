#!/bin/sh
set -eu
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --single-transaction -f - -v ON_ERROR_STOP=1 <<'SQL'
\getenv pass LIVE_PASSWORD
CREATE ROLE mdse_live LOGIN PASSWORD :'pass';
ALTER ROLE mdse_live SET default_transaction_read_only = on;
\i /docker-entrypoint-initdb.d/sql/001.sql
SQL
