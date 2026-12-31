use super::*;
use market_protocol::IngestAck;
use market_types::Interval;
use postgres::Client as Db;
use std::collections::HashSet;

fn fetch(c: &Config, h: &Client, url: &str, params: &[(&str, String)]) -> Result<Value> {
    for attempt in 0..=c.max_retries {
        let res = h.get(url).query(params).send();
        let mut delay = 1u64 << attempt.min(5);
        if let Ok(resp) = res {
            if resp.status().as_u16() != 429 && !resp.status().is_server_error() {
                return response(resp, c.max_page_bytes);
            }
            if let Some(wait) = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
            {
                ensure!(wait <= 60, "long rate limit");
                delay = delay.max(wait)
            }
        }
        if attempt < c.max_retries {
            for _ in 0..delay * 10 {
                ensure!(!c.stopping.load(Ordering::Acquire), "stopping");
                std::thread::sleep(Duration::from_millis(100))
            }
        }
    }
    bail!("history retry limit")
}
fn verify(c: &Config, h: &Client, i: &Instrument, rows: &[TradeRecord]) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut missing = rows
        .iter()
        .map(|t| t.trade_id.as_str())
        .collect::<HashSet<_>>();
    let times = rows.iter().map(|t| t.exchange_ts.0);
    let a = times.clone().min().context("empty")?;
    let b = times
        .max()
        .context("empty")?
        .checked_add(1)
        .context("time overflow")?;
    let path = format!(
        "trades/{}?from={a}&to={b}&columns=trade_id&limit=1000",
        i.id
    );
    let mut url = path.clone();
    for _ in 0..c.max_pages {
        let v = mdse(c, h, "GET", &url, None)?;
        for r in v["trades"].as_array().context("missing trades")? {
            missing.remove(r["trade_id"].as_str().context("missing id")?);
        }
        if missing.is_empty() {
            return Ok(());
        }
        let Some(cursor) = v["next_cursor"].as_str() else {
            break;
        };
        ensure!(
            cursor
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        );
        url = format!("{path}&cursor={cursor}")
    }
    bail!("unverified write")
}
fn write(c: &Config, h: &Client, i: &Instrument, rows: &[TradeRecord]) -> Result<()> {
    let mut offset = 0;
    let mut cap = c.batch_rows;
    while offset < rows.len() {
        let end = rows.len().min(offset + cap);
        let batch = i.batch(rows[offset..end].to_vec());
        let mut done = 0;
        for n in 0..=c.max_retries {
            let res = mdse(c, h, "POST", "ingest/trades", Some(json!(batch)));
            match res {
                Ok(v) => {
                    let ack: IngestAck = serde_json::from_value(v)?;
                    ensure!(ack.matches(&batch.batch_id, end - offset), "bad ACK");
                    done = ack.processed;
                    if !ack.retryable && ack.error.is_some() {
                        bail!("partial conflict")
                    }
                    break;
                }
                Err(e) => {
                    match e
                        .downcast_ref::<reqwest::Error>()
                        .and_then(|e| e.status())
                        .map(|s| s.as_u16())
                    {
                        Some(413) if cap > 1 => {
                            cap = cap.div_ceil(2);
                            break;
                        }
                        Some(429 | 503) | None if n < c.max_retries => {
                            std::thread::sleep(Duration::from_millis(100 << n))
                        }
                        _ => return Err(e),
                    }
                }
            }
        }
        offset += done;
    }
    if !rows.is_empty() {
        mdse(
            c,
            h,
            "POST",
            "storage/flush",
            Some(json!({"instrument_id":i.id})),
        )?;
        verify(c, h, i, rows)?;
    }
    Ok(())
}
fn current(db: &mut Db, c: &Config, i: &Instrument) -> Result<()> {
    ensure!(!c.stopping.load(Ordering::Acquire), "stopping");
    ensure!(
        !db.query(
            "SELECT 1 FROM subscriptions WHERE id=$1 AND revision=$2 AND sync",
            &[&i.id, &i.policy]
        )?
        .is_empty(),
        "policy changed"
    );
    Ok(())
}
fn revision(c: &Config, h: &Client, i: &Instrument) -> Result<u64> {
    let stats = mdse(c, h, "GET", &format!("storage/trades/{}/stats", i.id), None)?;
    Ok(text(&stats["input_revision"])?.parse()?)
}
fn trades(
    job: Option<(&str, i64)>,
    db: &mut Db,
    c: &Config,
    h: &Client,
    i: &Instrument,
    from: i64,
    to: i64,
) -> Result<usize> {
    let mut cursor = if i.spot() {
        from.saturating_sub(1).to_string()
    } else {
        chrono::DateTime::from_timestamp_nanos(to).to_rfc3339()
    };
    if job.is_none() {
        let checkpoint = db.query_one(
            "SELECT cursor_text,window_start,window_end,input_revision FROM sync_progress
        WHERE id=$1 AND dataset='trades'",
            &[&i.id],
        )?;
        if let (Some(saved), Some(a), Some(b), Some(rev)) = (
            checkpoint.get::<_, Option<String>>(0),
            checkpoint.get::<_, Option<i64>>(1),
            checkpoint.get::<_, Option<i64>>(2),
            checkpoint.get::<_, Option<String>>(3),
        ) && a <= from
            && b == to
            && revision(c, h, i)? >= rev.parse()?
        {
            cursor = saved;
        }
    }
    let mut total = 0;
    let mut previous = None;
    for page in 0..c.max_pages {
        current(db, c, i)?;
        if let Some((id, generation)) = job {
            ensure!(db.execute("UPDATE system.sync_jobs SET lease_until=now()+interval '10 minutes' WHERE id::text=$1 AND lease_generation=$2 AND state='running' AND lease_until>now()",&[&id,&generation])?==1,"lost job");
        }
        if page > 0 {
            std::thread::sleep(Duration::from_millis(1100))
        }
        let v = if i.spot() {
            fetch(
                c,
                h,
                &format!("{}/Trades", c.spot_rest),
                &[("pair", i.rest.clone()), ("since", cursor.clone())],
            )?
        } else {
            fetch(
                c,
                h,
                &format!("{}/history", c.derivatives_rest),
                &[("symbol", i.rest.clone()), ("lastTime", cursor.clone())],
            )?
        };
        let entries = if i.spot() {
            v["result"][&i.rest].as_array()
        } else {
            v["history"].as_array()
        }
        .context("invalid history")?;
        ensure!(!entries.is_empty(), "no evidence of history");
        let mut rows = entries
            .iter()
            .map(|v| trade(i, v, false))
            .collect::<Result<Vec<_>>>()?;
        rows.sort_by_key(|r| (r.exchange_ts.0, r.sequence_id.map(|x| x.0)));
        let oldest = rows[0].exchange_ts.0;
        let latest = rows[rows.len() - 1].exchange_ts.0;
        let boundary = if i.spot() { latest } else { oldest };
        if let Some(prev) = previous {
            ensure!(
                if i.spot() {
                    boundary > prev
                } else {
                    boundary < prev
                },
                "no page progress"
            )
        }
        previous = Some(boundary);
        rows.retain(|t| t.exchange_ts.0 >= from && t.exchange_ts.0 < to);
        current(db, c, i)?;
        if let Some((id, generation)) = job {
            ensure!(db.execute("UPDATE system.sync_jobs SET lease_until=now()+interval '10 minutes' WHERE id::text=$1 AND lease_generation=$2 AND state='running' AND lease_until>now()",&[&id,&generation])?==1,"lost job");
        }
        write(c, h, i, &rows)?;
        total += rows.len();
        let next = if i.spot() {
            text(&v["result"]["last"])?
        } else {
            chrono::DateTime::from_timestamp_nanos(oldest.checked_add(1).context("overflow")?)
                .to_rfc3339()
        };
        if (i.spot() && (latest >= to || entries.len() < 1000)) || (!i.spot() && oldest <= from) {
            return Ok(total);
        }
        ensure!(next != cursor, "cursor stalled");
        if job.is_none() {
            db.execute("UPDATE sync_progress SET cursor_text=$2,window_start=$3,window_end=$4,input_revision=$5
            WHERE id=$1 AND dataset='trades'",&[&i.id,&next,&from,&to,&revision(c,h,i)?.to_string()])?;
        }
        cursor = next;
    }
    bail!("page limit")
}
fn direct(
    db: &mut Db,
    c: &Config,
    h: &Client,
    i: &Instrument,
    name: &str,
    a: i64,
    b: i64,
) -> Result<()> {
    let d = Interval::parse(name).context("unsupported interval")?;
    let mut from = d.window(a).context("time")?.0;
    for _ in 0..c.max_pages {
        current(db, c, i)?;
        let v = if i.spot() {
            fetch(
                c,
                h,
                &format!("{}/OHLC", c.spot_rest),
                &[
                    ("pair", i.rest.clone()),
                    ("interval", (d.0 / 60000000000).to_string()),
                    ("since", (from / 1000000000).to_string()),
                ],
            )?
        } else {
            fetch(
                c,
                h,
                &format!("{}/{}/{}", c.charts, i.rest, name),
                &[
                    ("from", (from / 1000000000).to_string()),
                    ("to", (b / 1000000000).to_string()),
                ],
            )?
        };
        let list = if i.spot() {
            v["result"][&i.rest].as_array()
        } else {
            v["candles"].as_array()
        }
        .context("no candles")?;
        ensure!(!list.is_empty(), "no candle history");
        let mut next = from;
        let mut changed = Vec::new();
        for (pos, x) in list.iter().enumerate() {
            let get = |idx: usize, k: &str| if i.spot() { &x[idx] } else { &x[k] };
            let ts = fixed(get(0, "time"), if i.spot() { 9 } else { 6 })?;
            if ts < from || ts >= b {
                continue;
            }
            let (start, end) = d.window(ts).context("window")?;
            ensure!(start == ts, "misaligned candle");
            next = next.max(end);
            let state = if end > b || i.spot() && pos + 1 == list.len() {
                "open"
            } else {
                "closed"
            };
            let mut row = json!({"start_ts":ts.to_string(),"state":state,"revision":1});
            for (idx, k) in [
                (1, "open"),
                (2, "high"),
                (3, "low"),
                (4, "close"),
                (6, "volume"),
            ] {
                row[k] =
                    json!(fixed(get(idx, k), if k == "volume" { i.qs } else { i.ps })?.to_string());
            }
            let old = mdse(
                c,
                h,
                "GET",
                &format!(
                    "candles/{}?interval={name}&from={ts}&to={end}&source=direct",
                    i.id
                ),
                None,
            )?;
            if let Some(r) = old["items"].as_array().context("candle page")?.first() {
                if ["open", "high", "low", "close", "volume", "state"]
                    .iter()
                    .all(|k| r[*k] == row[*k])
                {
                    continue;
                }
                row["revision"] = json!(
                    r["revision"]
                        .as_u64()
                        .context("revision")?
                        .checked_add(1)
                        .context("overflow")?
                );
                if r["state"] == "closed" {
                    ensure!(state == "closed", "reopen");
                    row["correction_reason"] = json!("Kraken history reconciliation")
                }
            }
            current(db, c, i)?;
            changed.push((ts, end, row.clone()));
            mdse(
                c,
                h,
                "POST",
                "candles",
                Some(json!({"instrument_id":i.id,"interval":name,"candles":[row]})),
            )?;
        }
        mdse(
            c,
            h,
            "POST",
            "storage/flush",
            Some(json!({"instrument_id":i.id})),
        )?;
        for (start, end, expected) in changed {
            let v = mdse(
                c,
                h,
                "GET",
                &format!(
                    "candles/{}?interval={name}&from={start}&to={end}&source=direct",
                    i.id
                ),
                None,
            )?;
            let r = &v["items"][0];
            ensure!(
                [
                    "open", "high", "low", "close", "volume", "state", "revision"
                ]
                .iter()
                .all(|k| r[*k] == expected[*k]),
                "direct read-back failed"
            );
        }
        ensure!(next > from, "stalled candles");
        if v["more_candles"] != true || next >= b {
            return Ok(());
        }
        ensure!(next > from, "stalled candles");
        from = next;
    }
    bail!("candle page limit")
}
pub fn run(db: &mut Db, c: &Config, h: &Client, i: &Instrument) -> Result<usize> {
    let locked: bool = db
        .query_one(
            "SELECT pg_try_advisory_lock(hashtextextended($1,610))",
            &[&i.id],
        )?
        .get(0);
    ensure!(locked, "history leased");
    let result = run_locked(db, c, h, i);
    if result.is_err() {
        db.execute("UPDATE sync_progress SET state='interrupted',lease_until=NULL WHERE id=$1 AND state='running'",&[&i.id])?;
    }
    db.execute(
        "SELECT pg_advisory_unlock(hashtextextended($1,610))",
        &[&i.id],
    )?;
    result
}
fn run_locked(db: &mut Db, c: &Config, h: &Client, i: &Instrument) -> Result<usize> {
    let now_ns = db
        .query_one(
            "SELECT least(history_until,$2) FROM instrument_policy WHERE id=$1",
            &[&i.id, &now()],
        )?
        .get::<_, i64>(0);
    let first = i.start.unwrap_or(now_ns - c.lookback_seconds * 1000000000);
    ensure!(first < now_ns, "future start");
    let state=db.query_one("INSERT INTO sync_progress(id,dataset,state,lease_until) VALUES($1,'trades','running',now()+interval '10 minutes') ON CONFLICT(id,dataset,period) DO UPDATE SET state='running',attempted_at=now(),lease_until=excluded.lease_until RETURNING verified_to,window_end,input_revision",&[&i.id])?;
    let mut from = state.get::<_, Option<i64>>(0).map_or(first, |n| {
        first.max(n.saturating_sub(c.overlap_seconds * 1000000000))
    });
    let mut end = now_ns;
    if let Some(saved) = state.get::<_, Option<String>>(2) {
        if revision(c, h, i)? < saved.parse()? {
            from = first;
            db.execute("UPDATE sync_progress SET cursor_text=NULL,verified_to=NULL,window_end=NULL,input_revision=NULL WHERE id=$1 AND dataset='trades'",&[&i.id])?;
        } else if let Some(bound) = state.get::<_, Option<i64>>(1)
            && bound > from
            && bound < now_ns
        {
            end = bound;
        }
    }
    let gap: Option<i64> = db
        .query_one(
            "SELECT min(from_ns) FROM sync_gaps WHERE id=$1 AND dataset='trades' AND status='pending' AND reason<>'retention'",
            &[&i.id],
        )?
        .get(0);
    if let Some(g) = gap {
        from = from.min(g.max(first))
    }
    let stats = mdse(c, h, "GET", "storage/ingest/stats", None)?;
    if stats["retention_enabled"] == true {
        let cutoff = now_ns
            .saturating_sub(text(&stats["retention_ns"])?.parse::<i64>()?)
            .saturating_add(5_000_000_000);
        if cutoff > from {
            catalog::gap(db, &i.id, from, cutoff.min(end), "retention")?;
            from = cutoff;
        }
    }
    if end <= from && from < now_ns {
        end = now_ns;
    }
    let result = if from < end {
        trades(None, db, c, h, i, from, end)
    } else {
        Err(anyhow::anyhow!("outside retention"))
    };
    current(db, c, i)?;
    if result.is_err() && from < end {
        catalog::gap(db, &i.id, from, end, "unverified_history")?
    }
    let mut failed = false;
    if matches!(i.mode.as_str(), "hybrid" | "direct") {
        for d in &i.intervals {
            current(db, c, i)?;
            let prev=db.query_one("INSERT INTO sync_progress(id,dataset,period,state) VALUES($1,'direct',$2,'running')
               ON CONFLICT(id,dataset,period) DO UPDATE SET attempted_at=now(),state='running' RETURNING verified_to",
               &[&i.id,d])?.get::<_,Option<i64>>(0);
            let start = prev.map_or(first, |v| {
                first.max(v.saturating_sub(c.overlap_seconds * 1000000000))
            });
            let write = direct(db, c, h, i, d, start, now_ns);
            current(db, c, i)?;
            db.execute("UPDATE sync_progress SET state=CASE WHEN $3 THEN 'unverified' ELSE 'partial' END,
                verified_to=CASE WHEN $3 THEN $4 ELSE verified_to END WHERE id=$1 AND dataset='direct' AND period=$2",
                &[&i.id,d,&write.is_ok(),&now_ns])?;
            if let Err(e) = write {
                failed = true;
                eprintln!("direct {} {d} {e}", i.id);
                db.execute("INSERT INTO sync_gaps(id,dataset,from_ns,to_ns,reason) VALUES($1,$2,$3,$4,'unavailable') ON CONFLICT DO NOTHING",&[&i.id,&format!("direct:{d}"),&start,&now_ns])?;
            }
        }
    }
    let state = if result.is_err() || failed || gap.is_some() {
        "partial"
    } else {
        "unverified"
    };
    db.execute("UPDATE sync_progress SET lease_until=NULL,state=$2,last_success_at=CASE WHEN $3 THEN now() ELSE last_success_at END,error_code=CASE WHEN $2='partial' THEN 'history_gap' END,verified_to=CASE WHEN $3 THEN $4 ELSE verified_to END,
        window_end=CASE WHEN $3 THEN NULL ELSE window_end END,
        cursor_text=CASE WHEN $3 THEN NULL ELSE cursor_text END,
        input_revision=CASE WHEN $3 THEN $5 ELSE input_revision END WHERE id=$1 AND dataset='trades' ",&[&i.id,&state,&result.is_ok(),&end,&revision(c,h,i)?.to_string()])?;
    ensure!(!failed, "direct gaps");
    result
}

/// Execute one bounded job. Manual ranges never advance the periodic cursor.
pub fn process_job(db: &mut Db, c: &Config, h: &Client) -> Result<()> {
    db.execute("UPDATE system.sync_jobs SET state='cancelled',finished_at=now() WHERE state='cancel_requested' AND lease_until<now()",&[])?;
    db.execute("UPDATE system.sync_jobs SET state='failed',finished_at=now(),error_code='LEASE_EXHAUSTED' WHERE state='running' AND attempts>=3 AND lease_until<now()",&[])?;
    let Some(row)=db.query_opt("WITH candidate AS (SELECT id FROM system.sync_jobs WHERE feed_id IN (1,2) AND (state='queued' OR (state='running' AND lease_until<now())) ORDER BY created_at,id FOR UPDATE SKIP LOCKED LIMIT 1)
 UPDATE system.sync_jobs j SET state='running',lease_generation=lease_generation+1,lease_owner=pg_backend_pid()::text,lease_until=now()+interval '10 minutes',started_at=coalesce(started_at,now()),attempts=attempts+1 FROM candidate WHERE j.id=candidate.id
 RETURNING j.id::text,lease_generation,listing_id::text,j.from_ns,j.to_ns,policy_revision,feed_id",&[])? else{return Ok(())};
    let id: String = row.try_get(0)?;
    let generation: i64 = row.try_get(1)?;
    let result = (|| -> Result<()> {
        if let Some(listing) = row.try_get::<_, Option<String>>(2)? {
            let i = selected(db, false, c.max_active)?
                .into_iter()
                .find(|i| i.id == listing && i.policy == row.get::<_, i64>(5))
                .context("policy changed")?;
            ensure!(
                db.query_one(
                    "SELECT pg_try_advisory_lock(hashtextextended($1,610))",
                    &[&listing]
                )?
                .get::<_, bool>(0),
                "leased"
            );
            let result = trades(
                Some((&id, generation)),
                db,
                c,
                h,
                &i,
                row.try_get(3)?,
                row.try_get(4)?,
            );
            db.execute(
                "SELECT pg_advisory_unlock(hashtextextended($1,610))",
                &[&listing],
            )?;
            result?;
        } else {
            catalog::refresh_job(
                db,
                c,
                h,
                row.try_get::<_, i32>(6)? == 1,
                Some((&id, generation)),
            )?;
        }
        Ok(())
    })();
    db.execute("UPDATE system.sync_jobs SET state=CASE WHEN state='cancel_requested' THEN 'cancelled' WHEN $3 THEN 'succeeded' ELSE 'failed' END,error_code=CASE WHEN NOT $3 AND state='running' THEN 'SYNC_FAILED' END,finished_at=now(),lease_until=NULL WHERE id::text=$1 AND lease_generation=$2 AND state IN ('running','cancel_requested') AND lease_until>now()",&[&id,&generation,&result.is_ok()])?;
    result
}
