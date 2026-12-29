SELECT i.base, a.symbol, i.id, i.status, i.registration,
       p.live_enabled, p.sync_enabled, p.revision,
       t.state AS history_state, t.error_code, t.attempted_at,
       (SELECT count(*) FROM sync_gaps g WHERE g.id = i.id AND g.status = 'pending') AS gaps
FROM instruments i
JOIN instrument_policy p USING (id)
LEFT JOIN instrument_aliases a ON a.id = i.id AND a.protocol = 'ws' AND a.valid_until IS NULL
LEFT JOIN sync_progress t ON t.id = i.id AND t.dataset = 'trades' AND t.period = ''
WHERE p.live_enabled OR p.sync_enabled
ORDER BY i.base, i.market;
