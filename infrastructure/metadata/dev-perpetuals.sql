-- Optional initial selection for an unconfigured dev database.
-- Review the ten specific Kraken contracts before executing the whole DO block.
-- Static selection, independent of the Spot ranking and schema migrations.
DO $selection$
DECLARE
    symbols text[] := ARRAY[
        'PF_XBTUSD', 'PF_ETHUSD', 'PF_BNBUSD', 'PF_XRPUSD', 'PF_SOLUSD',
        'PF_TRXUSD', 'PF_HYPEUSD', 'PF_ZECUSD', 'PF_DOGEUSD', 'PF_XMRUSD'
    ];
    ids text[];
    current_rev bigint;
    changed int;
BEGIN
    SELECT revision INTO STRICT current_rev FROM control FOR UPDATE;
    IF current_rev <> 0 OR EXISTS (
        SELECT 1 FROM instrument_policy WHERE manual OR live_enabled OR sync_enabled
    ) THEN
        RAISE EXCEPTION 'Existing selection or revision %. Use sync set for subsequent edits', current_rev;
    END IF;

    SELECT array_agg(id) INTO ids FROM (
        SELECT i.id FROM instruments i JOIN instrument_aliases a ON a.id = i.id
        WHERE i.market = 'derivatives' AND i.kind = 'perpetual' AND i.quote = 'USD'
          AND i.status = 'online' AND i.registration IN ('pending', 'ready')
          AND a.market = i.market AND a.protocol = 'ws' AND a.valid_until IS NULL
          AND a.symbol = ANY(symbols)
        FOR UPDATE OF i, a
    ) selected;
    IF cardinality(ids) IS DISTINCT FROM 10 OR
       (SELECT count(DISTINCT base) FROM instruments WHERE id = ANY(ids)) <> 10 THEN
        RAISE EXCEPTION 'Expected ten eligible contracts on distinct assets. Check catalog and symbols';
    END IF;

    UPDATE instrument_policy SET live_enabled = true, sync_enabled = true,
        manual = true, source = 'manual', revision = current_rev + 1
    WHERE id = ANY(ids);
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed <> 10 THEN
        RAISE EXCEPTION 'Expected ten policy rows, found %', changed;
    END IF;
    UPDATE control SET revision = current_rev + 1;
END
$selection$;
