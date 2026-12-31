SELECT pg_advisory_xact_lock(9485361);
CREATE TABLE IF NOT EXISTS schema_versions
(
    version int PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS assets
(
    id         text PRIMARY KEY,
    code       text UNIQUE NOT NULL,
    kind       text        NOT NULL DEFAULT 'unknown'
        CHECK (kind IN ('unknown', 'crypto', 'stablecoin', 'wrapped', 'leveraged', 'fiat')),
    ranking_id text UNIQUE
);
CREATE TABLE IF NOT EXISTS instruments
(
    id                text PRIMARY KEY CHECK (id ~
                                              '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'),
    market            text        NOT NULL CHECK (market IN ('spot', 'derivatives')),
    product           text        NOT NULL,
    series            text        NOT NULL,
    base              text        NOT NULL REFERENCES assets,
    quote             text        NOT NULL REFERENCES assets,
    kind              text        NOT NULL,
    settlement        text,
    expiry            text,
    multiplier        numeric     NOT NULL CHECK (multiplier > 0),
    unit              text        NOT NULL,
    tick              numeric     NOT NULL CHECK (tick > 0),
    qty_step          numeric     NOT NULL CHECK (qty_step > 0),
    ps                int         NOT NULL CHECK (ps BETWEEN 0 AND 18),
    qs                int         NOT NULL CHECK (qs BETWEEN 0 AND 18),
    status            text        NOT NULL,
    registration      text        NOT NULL DEFAULT 'pending',
    settings_revision bigint      NOT NULL DEFAULT 0,
    generation        bigint      NOT NULL,
    observed_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (market, product, series)
);
CREATE TABLE IF NOT EXISTS instrument_aliases
(
    id          text REFERENCES instruments ON UPDATE CASCADE,
    market      text        NOT NULL,
    protocol    text        NOT NULL CHECK (protocol IN ('rest', 'ws')),
    symbol      text        NOT NULL,
    valid_from  timestamptz NOT NULL DEFAULT now(),
    valid_until timestamptz,
    PRIMARY KEY (id, protocol, valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS active_alias ON instrument_aliases (market, protocol, symbol) WHERE valid_until IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS current_symbol ON instrument_aliases (id, protocol) WHERE valid_until IS NULL;
CREATE TABLE IF NOT EXISTS instrument_policy
(
    id           text PRIMARY KEY REFERENCES instruments ON UPDATE CASCADE,
    live_enabled boolean NOT NULL DEFAULT false,
    sync_enabled boolean NOT NULL DEFAULT false,
    history_from bigint,
    intervals    text[]  NOT NULL DEFAULT ARRAY ['1m','1h','4h'],
    mode         text    NOT NULL DEFAULT 'hybrid',
    source       text    NOT NULL DEFAULT 'default',
    manual       boolean NOT NULL DEFAULT false,
    revision     bigint  NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS active_policy ON instrument_policy (id) WHERE live_enabled OR sync_enabled;
CREATE TABLE IF NOT EXISTS control
(
    singleton bool PRIMARY KEY DEFAULT true CHECK (singleton),
    revision  bigint NOT NULL  DEFAULT 0
);
INSERT INTO control(singleton)
VALUES (true)
ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS selection_versions
(
    revision   bigint PRIMARY KEY,
    as_of      timestamptz NOT NULL,
    source     text        NOT NULL,
    method     text        NOT NULL,
    ranking    text[]      NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sync_progress
(
    id           text REFERENCES instruments ON UPDATE CASCADE,
    dataset      text NOT NULL,
    period       text NOT NULL DEFAULT '',
    cursor_text  text,
    verified_to  bigint,
    state        text NOT NULL,
    lease_until  timestamptz,
    attempted_at timestamptz   DEFAULT now(),
    error_code   text,
    PRIMARY KEY (id, dataset, period)
);
ALTER TABLE sync_progress
    ADD COLUMN IF NOT EXISTS window_start   bigint,
    ADD COLUMN IF NOT EXISTS window_end     bigint,
    ADD COLUMN IF NOT EXISTS input_revision text;
CREATE TABLE IF NOT EXISTS sync_gaps
(
    id       text REFERENCES instruments ON UPDATE CASCADE,
    dataset  text   NOT NULL,
    from_ns  bigint NOT NULL,
    to_ns    bigint NOT NULL,
    status   text   NOT NULL DEFAULT 'pending',
    reason   text   NOT NULL,
    evidence text,
    CHECK (from_ns < to_ns),
    PRIMARY KEY (id, dataset, from_ns, reason)
);
CREATE INDEX IF NOT EXISTS pending_gaps ON sync_gaps (id, from_ns) WHERE status = 'pending';
CREATE OR REPLACE VIEW subscriptions AS
SELECT i.id,
       i.market,
       ws.symbol,
       rest.symbol                                                         AS rest,
       i.ps,
       i.qs,
       i.settings_revision,
       p.revision,
       p.intervals,
       p.mode,
       p.history_from,
       p.live_enabled AND i.status = 'online' AND i.market = 'derivatives' AS live,
       p.live_enabled AND i.market = 'spot'                                AS spot_live_unavailable,
       p.sync_enabled                                                      AS sync
FROM instruments i
         JOIN instrument_policy p USING (id)
         JOIN instrument_aliases ws ON ws.id = i.id AND ws.protocol = 'ws' AND ws.valid_until IS NULL
         JOIN instrument_aliases rest ON rest.id = i.id AND rest.protocol = 'rest' AND rest.valid_until IS NULL
WHERE i.registration = 'ready'
  AND i.status IN ('online', 'expired')
  AND (p.live_enabled OR p.sync_enabled);
INSERT INTO schema_versions
VALUES (1)
ON CONFLICT DO NOTHING;
DO
$$
    BEGIN
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'mdse_live') THEN
            GRANT SELECT ON subscriptions TO mdse_live;
        END IF;
    END
$$;
