use anyhow::{Context, Result, bail, ensure};
use market_kraken::*;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
fn main() -> Result<()> {
    let c = Config::load()?;
    let http = client()?;
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let cmd = args.first().map_or("serve", String::as_str);
    let arg = |i: usize| args.get(i).map(String::as_str).context("missing argument");
    if cmd != "serve" {
        let mut conn = db(false)?;
        catalog::migrate(&mut conn)?;
        match cmd {
            "migrate" => {}
            "reindex" => {
                let feed = arg(1)?.parse::<i32>()?;
                println!("{}", market_metadata::api::rebuild(&mut conn, feed)?);
            }
            "search" => {
                let mut q = market_metadata::api::Query::new();
                for a in &args[1..] {
                    let (k, v) = a.split_once('=').context("search key=value")?;
                    q.insert(k.into(), v.into());
                }
                println!("{}", market_metadata::api::search(&mut conn, &q)?);
            }
            "job" => history::process_job(&mut conn, &c, &http)?,
            "catalog" => {
                let mut failed = false;
                for spot in [true, false] {
                    match catalog::refresh(&mut conn, &c, &http, spot) {
                        Ok(n) => println!("catalog {n}"),
                        Err(e) => {
                            eprintln!("catalog spot={spot} {e}");
                            failed = true
                        }
                    }
                }
                ensure!(!failed, "incomplete catalog");
            }
            "list" => {
                println!(
                    "revision {}",
                    conn.query_one("SELECT revision FROM control", &[])?
                        .get::<_, i64>(0)
                );
                let offset = args
                    .get(1)
                    .map(|s| s.parse::<i64>())
                    .transpose()?
                    .unwrap_or(0);
                ensure!(offset >= 0);
                for row in conn.query("SELECT row_to_json(entry)::text FROM (
                    SELECT i.id,market,base,quote,product,series,status,registration,
                    live_enabled,sync_enabled,revision,live_enabled AND market='spot' AS spot_live_unavailable,
                    (SELECT min(from_ns) FROM sync_gaps WHERE id=i.id AND status='pending') AS oldest_gap_ns,
                    (SELECT state FROM sync_progress WHERE id=i.id AND dataset='trades') AS history_state
                    FROM instruments i JOIN instrument_policy USING(id) ORDER BY i.id LIMIT 1000 OFFSET $1
                ) entry",&[&offset])? {
                    println!("{}",row.get::<_,String>(0));
                }
            }
            "classify" => {
                let (kind, sub, key) = match arg(2)? {
                    k @ ("stablecoin" | "wrapped" | "leveraged") => ("crypto", Some(k), arg(3)?),
                    k if args.len() == 5 => (k, Some(arg(3)?), arg(4)?),
                    k => (k, None, arg(3)?),
                };
                ensure!(conn.execute("UPDATE catalog.assets SET kind_id=(SELECT id FROM catalog.asset_kinds WHERE code=$2),sub_kind_id=(SELECT id FROM catalog.asset_sub_kinds WHERE code=$3),ranking_id=$4,revision=revision+1 WHERE (kraken_key=$1 OR id::text=$1) AND ($3::text IS NULL OR EXISTS(SELECT FROM catalog.asset_sub_kinds WHERE code=$3))",&[&arg(1)?,&kind,&sub,&key])?==1,"unknown asset or kind");
            }
            "preview" | "apply" => {
                catalog::top(&mut conn, arg(1)?, arg(2)?.parse()?, cmd == "apply")?
            }
            "bind" => catalog::bind(&mut conn, &c, &http, arg(1)?, arg(2)?, arg(3)?.parse()?)?,
            "set" => catalog::set(
                &mut conn,
                arg(1)?,
                arg(2)?.parse()?,
                arg(3)?.parse()?,
                arg(4)?.parse()?,
            )?,
            "register" => catalog::register(&mut conn, &c, &http)?,
            "once" => {
                // A scoped retry only runs for a ready, policy-enabled UUID.
                let scope = args
                    .get(1)
                    .map(|s| s.parse::<market_types::InstrumentId>())
                    .transpose()?
                    .map(|u| u.to_string());
                if scope.is_none() {
                    catalog::register(&mut conn, &c, &http)?;
                }
                let mut failed = false;
                let mut instruments = selected(&mut conn, false, c.max_active)?;
                if let Some(uid) = scope {
                    instruments.retain(|i| i.id == uid);
                    ensure!(!instruments.is_empty(), "instrument not ready for history");
                }
                for i in instruments {
                    match history::run(&mut conn, &c, &http, &i) {
                        Ok(n) => println!("{} {n}", i.id),
                        Err(e) => {
                            eprintln!("{} {e}", i.id);
                            failed = true
                        }
                    }
                }
                ensure!(!failed, "incomplete history")
            }
            "confirm" => {
                let uid = arg(1)?.parse::<market_types::InstrumentId>()?.to_string();
                let (a, b) = (arg(2)?.parse::<i64>()?, arg(3)?.parse::<i64>()?);
                ensure!(a < b);
                let d = market_types::Interval::parse(arg(4)?).context("invalid interval")?;
                ensure!(
                    d.window(a).is_some_and(|x| x.0 == a) && d.window(b).is_some_and(|x| x.0 == b)
                );
                let body = json!({"from":a.to_string(),"to":b.to_string(),"status":"complete","input_revision":arg(5)?,"evidence_id":arg(6)?});
                mdse(
                    &c,
                    &http,
                    "PUT",
                    &format!("storage/trades/{uid}/coverage"),
                    Some(body),
                )?;
                let job = mdse(
                    &c,
                    &http,
                    "POST",
                    &format!("candles/{uid}/rebuild"),
                    Some(
                        json!({"from":a.to_string(),"to":b.to_string(),"interval":d.name(),"dry_run":false}),
                    ),
                )?;
                let job = text(&job["job_id"])?.parse::<u64>()?;
                for _ in 0..100 {
                    let r = mdse(&c, &http, "GET", &format!("candles/jobs/{job}"), None)?;
                    match r["status"].as_str() {
                        Some("completed") => {
                            mdse(
                                &c,
                                &http,
                                "POST",
                                "storage/flush",
                                Some(json!({"instrument_id":uid})),
                            )?;
                            conn.execute("UPDATE sync_gaps SET status='resolved',evidence=$4 WHERE id=$1 AND dataset='trades' AND from_ns>=$2 AND to_ns<=$3",&[&uid,&a,&b,&arg(6)?])?;
                            return Ok(());
                        }
                        Some("running" | "queued") => {
                            std::thread::sleep(Duration::from_millis(100))
                        }
                        _ => bail!("repair incomplete"),
                    }
                }
                bail!("job timeout")
            }
            _ => bail!(
                "expected serve, migrate, catalog, job, search, reindex, list, classify, preview, apply, bind, set, register, once or confirm"
            ),
        }
        return Ok(());
    }
    let (stop, health) = lifecycle(&c, false)?;
    let mut catalog_due = Instant::now();
    let mut history_due = catalog_due;
    let mut pending: Option<std::thread::JoinHandle<()>> = None;
    while !stop.load(Ordering::Acquire) {
        let result = (|| -> Result<()> {
            let mut conn = db(false)?;
            catalog::migrate(&mut conn)?;
            let mut errors = 0;
            if Instant::now() >= catalog_due {
                for spot in [true, false] {
                    if let Err(e) = catalog::refresh(&mut conn, &c, &http, spot) {
                        eprintln!("catalog spot={spot} {e}");
                        errors += 1
                    }
                }
                catalog_due = Instant::now()
                    + Duration::from_secs(if errors > 0 {
                        c.policy_seconds
                    } else {
                        c.catalog_seconds
                    });
            }
            catalog::register(&mut conn, &c, &http)?;
            let mut instruments = selected(&mut conn, false, c.max_active)?;
            health
                .desired
                .store(instruments.len() as u64, Ordering::Relaxed);
            let rev: i64 = conn.query_one("SELECT revision FROM control", &[])?.get(0);
            let changed = health.revision.swap(rev as u64, Ordering::Relaxed) != rev as u64;
            if changed {
                history_due = Instant::now()
            }
            let scheduled=conn.query("SELECT p.id FROM instrument_policy p LEFT JOIN sync_progress s ON s.id=p.id AND s.dataset='trades'
                WHERE p.sync_interval_seconds IS NOT NULL AND p.sync_enabled AND (s.attempted_at IS NULL OR s.attempted_at+make_interval(secs=>p.sync_interval_seconds)<=now())
                ORDER BY p.priority DESC,p.id LIMIT $1",&[&(c.max_active as i64)])?.into_iter().map(|r|r.get::<_,String>(0)).collect::<std::collections::BTreeSet<_>>();
            let global_due = Instant::now() >= history_due;
            let periodic = global_due || !scheduled.is_empty();
            if !changed {
                let custom=conn.query("SELECT id FROM instrument_policy WHERE sync_interval_seconds IS NOT NULL AND sync_enabled ORDER BY priority DESC,id LIMIT $1",&[&(c.max_active as i64)])?.into_iter().map(|r|r.get::<_,String>(0)).collect::<std::collections::BTreeSet<_>>();
                instruments.retain(|i| {
                    scheduled.contains(&i.id) || (global_due && !custom.contains(&i.id))
                });
            }
            let queued:bool=conn.query_one("SELECT EXISTS(SELECT FROM system.sync_jobs WHERE state='queued' OR (state IN ('running','cancel_requested') AND lease_until<now()))",&[])?.get(0);
            if (periodic || queued) && pending.as_ref().is_none_or(|t| t.is_finished()) {
                let h = health.clone();
                let config = c.clone();
                let client = http.clone();
                let stopping = stop.clone();
                pending = Some(std::thread::spawn(move || {
                    if let Err(e) =
                        db(false).and_then(|mut db| history::process_job(&mut db, &config, &client))
                    {
                        eprintln!("job: {e}");
                    }
                    if !periodic {
                        return;
                    }
                    for i in instruments {
                        if stopping.load(Ordering::Acquire) {
                            break;
                        }
                        h.active.store(1, Ordering::Release);
                        match db(false)
                            .and_then(|mut db| history::run(&mut db, &config, &client, &i))
                        {
                            Ok(n) => {
                                h.received.fetch_add(n as u64, Ordering::Relaxed);
                            }
                            Err(e) => {
                                eprintln!("history {} {e}", i.id);
                                h.errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        h.active.store(0, Ordering::Release);
                    }
                }));
                if global_due {
                    history_due = Instant::now() + Duration::from_secs(c.history_seconds);
                }
            }
            let gaps = conn.query_one(
                "SELECT count(*),coalesce(min(from_ns),0) FROM sync_gaps WHERE status='pending'",
                &[],
            )?;
            health
                .gaps
                .store(gaps.get::<_, i64>(0) as u64, Ordering::Relaxed);
            health
                .oldest_gap_ns
                .store(gaps.get::<_, i64>(1).max(0) as u64, Ordering::Relaxed);
            ensure!(errors == 0, "catalog degraded");
            Ok(())
        })();
        health.ready.store(result.is_ok(), Ordering::Release);
        if let Err(e) = result {
            health.errors.fetch_add(1, Ordering::Relaxed);
            eprintln!("sync {e}")
        }
        for _ in 0..c.policy_seconds * 10 {
            if stop.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100))
        }
    }
    if let Some(worker) = pending {
        let _ = worker.join();
    }
    Ok(())
}
