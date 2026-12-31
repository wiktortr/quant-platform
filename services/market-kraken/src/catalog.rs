use super::*;
use postgres::{Client as Db, Transaction};
use uuid::Uuid;
pub fn migrate(db: &mut Db) -> Result<()> {
    if db
        .query_one(
            "SELECT to_regclass('system.schema_versions') IS NOT NULL",
            &[],
        )?
        .get::<_, bool>(0)
    {
        market_metadata::verify(db)
    } else {
        market_metadata::migrate(db)
    }
}
fn canonical(s: &str) -> &str {
    match s {
        "XBT" => "BTC",
        "XDG" => "DOGE",
        _ => s,
    }
}
fn field<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .filter(|s| !s.is_empty() && s.len() < 128)
        .context("invalid instrument field")
}
fn rows(v: &Value, spot: bool) -> Result<Vec<Value>> {
    let mut out = vec![];
    if spot {
        for (rest, x) in v["result"].as_object().context("missing Spot result")? {
            let name = field(x, "wsname")?;
            let (base, quote) = name.split_once('/').context("spot symbol")?;
            let (base, quote) = (canonical(base), canonical(quote));
            let ps = x["pair_decimals"].as_u64().context("price precision")?;
            let qs = x["lot_decimals"].as_u64().context("quantity precision")?;
            ensure!(ps <= 18 && qs <= 18);
            let tick = text(&x["tick_size"]).unwrap_or_else(|_| format!("1e-{ps}"));
            let status = field(x, "status")?;
            out.push(json!({"product":rest,"series":"","rest":rest,"ws":format!("{base}/{quote}"),"base":base,"quote":quote,"kind":"spot","unit":base,"tick":tick,"qty_step":format!("1e-{qs}"),"multiplier":"1","ps":ps,"qs":qs,"status":status,"settlement":quote}));
        }
    } else {
        ensure!(v["result"] == "success");
        for x in v["instruments"].as_array().context("missing derivatives")? {
            let sym = field(x, "symbol")?;
            let kind = if sym.starts_with("PF_") || sym.starts_with("PI_") {
                "perpetual"
            } else if sym.starts_with("FI_") || sym.starts_with("FF_") {
                "future"
            } else {
                "unsupported"
            };
            let tick = text(&x["tickSize"])?;
            let ps = (0..=18)
                .find(|n| fixed(&x["tickSize"], *n).is_ok_and(|v| v > 0))
                .context("tick precision")?;
            let qs = x["contractValueTradePrecision"].as_i64().unwrap_or(0);
            let base = canonical(x["base"].as_str().unwrap_or("UNKNOWN"));
            let quote = x["quote"].as_str().unwrap_or("UNKNOWN");
            let status = if kind == "unsupported"
                || base == "UNKNOWN"
                || quote == "UNKNOWN"
                || !(0..=18).contains(&qs)
                || x["contractSize"].is_null()
            {
                "unsupported"
            } else if x["isExpired"] == true {
                "expired"
            } else if x["tradeable"] == true && x["suspended"] != true {
                "online"
            } else {
                "suspended"
            };
            let qs = qs.clamp(0, 18);
            out.push(json!({"product":x["isin"].as_str().unwrap_or(sym),"series":x["openingDate"].as_str().unwrap_or(sym),"rest":sym,"ws":sym,"base":base,"quote":quote,"kind":kind,"unit":"contract","tick":tick,"qty_step":format!("1e-{qs}"),"multiplier":text(&x["contractSize"]).unwrap_or("1".into()),"ps":ps,"qs":qs,"status":status,"expiry":x["lastTradingTime"],"settlement":x["settlementCurrency"]}));
        }
    }
    ensure!(
        !out.is_empty() && out.len() <= 50000,
        "empty or excessive catalog"
    );
    Ok(out)
}
pub fn refresh(db: &mut Db, c: &Config, h: &Client, spot: bool) -> Result<usize> {
    refresh_job(db, c, h, spot, None)
}
pub(super) fn refresh_job(
    db: &mut Db,
    c: &Config,
    h: &Client,
    spot: bool,
    lease: Option<(&str, i64)>,
) -> Result<usize> {
    let feed = if spot { 1_i32 } else { 2 };
    let attempt:i64=db.query_one("INSERT INTO system.catalog_runs(feed_id,status) SELECT $1,'running' FROM catalog.feeds f JOIN catalog.providers p ON p.id=f.provider_id WHERE f.id=$1 AND f.enabled AND p.enabled RETURNING id",&[&feed])?.get(0);
    let result = refresh_inner(db, c, h, spot, attempt, lease);
    if result.is_err() {
        db.execute("UPDATE system.catalog_runs SET status='failed',finished_at=now(),error_code='REFRESH_FAILED' WHERE id=$1",&[&attempt])?;
    }
    result
}
fn refresh_inner(
    db: &mut Db,
    c: &Config,
    h: &Client,
    spot: bool,
    attempt: i64,
    lease: Option<(&str, i64)>,
) -> Result<usize> {
    let (market, url) = if spot {
        ("spot", format!("{}/AssetPairs", c.spot_rest))
    } else {
        ("derivatives", format!("{}/instruments", c.derivatives_rest))
    };
    let data = response(h.get(url).send()?, c.max_page_bytes)?;
    ensure!(
        data["more"] != true && data["next"].is_null(),
        "incomplete catalog"
    );
    let mut list = rows(&data, spot)?;
    if let Some(total) = data["count"].as_u64() {
        ensure!(total == list.len() as u64, "incomplete catalog")
    }
    for v in &mut list {
        v["id"] = json!(Uuid::now_v7().to_string())
    }
    let mut tx = db.transaction()?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(9485361); CREATE TEMP TABLE incoming (id text,product text,series text,rest text UNIQUE,ws text UNIQUE,base text,quote text,kind text,unit text,tick numeric,qty_step numeric,multiplier numeric,ps int,qs int,status text,expiry text,settlement text, UNIQUE(product,series)) ON COMMIT DROP")?;
    if let Some((id, generation)) = lease {
        ensure!(tx.query_opt("SELECT id FROM system.sync_jobs WHERE id::text=$1 AND lease_generation=$2 AND state='running' AND lease_until>now() FOR UPDATE",&[&id,&generation])?.is_some(),"lost catalog lease");
    }
    let fresh=tx.query_one("SELECT NOT EXISTS(SELECT FROM system.catalog_runs x JOIN system.catalog_runs r USING(feed_id) WHERE r.id=$1 AND x.id>r.id AND x.status='success')",&[&attempt])?.get::<_,bool>(0);
    if !fresh {
        tx.execute(
            "UPDATE system.catalog_runs SET status='superseded',finished_at=now() WHERE id=$1",
            &[&attempt],
        )?;
        tx.commit()?;
        return Ok(0);
    }
    tx.execute("INSERT INTO incoming SELECT * FROM jsonb_populate_recordset(NULL::incoming,$1::text::jsonb)",&[&serde_json::to_string(&list)?])?;
    let created:i32=tx.query_one("SELECT count(*)::int FROM incoming n WHERE NOT EXISTS(SELECT FROM instruments i WHERE i.market=$1 AND (i.product,i.series)=(n.product,n.series))",&[&market])?.get(0);
    tx.batch_execute("INSERT INTO assets(id,code) SELECT base,base FROM incoming UNION SELECT quote,quote FROM incoming ON CONFLICT DO NOTHING")?;
    tx.execute("UPDATE instruments SET status='missing' WHERE market=$1 AND NOT EXISTS (SELECT 1 FROM incoming n WHERE (n.product,n.series)=(instruments.product,instruments.series))",&[&market])?;
    tx.execute("INSERT INTO instruments AS i(id,market,product,series,base,quote,kind,unit,tick,qty_step,multiplier,ps,qs,status,expiry,settlement,generation)
 SELECT id,$1,product,series,base,quote,kind,unit,tick,qty_step,multiplier,ps,qs,status,expiry,settlement,txid_current() FROM incoming
 ON CONFLICT(market,product,series) DO UPDATE SET status=excluded.status,observed_at=now(),generation=txid_current(),tick=excluded.tick,qty_step=excluded.qty_step,expiry=excluded.expiry,
 registration=CASE WHEN (i.ps,i.qs,i.base,i.quote,i.unit,i.multiplier,i.settlement) IS DISTINCT FROM (excluded.ps,excluded.qs,excluded.base,excluded.quote,excluded.unit,excluded.multiplier,excluded.settlement) THEN 'conflict' ELSE i.registration END",&[&market])?;
    tx.execute("UPDATE incoming n SET id=i.id FROM instruments i WHERE i.market=$1 AND (i.product,i.series)=(n.product,n.series)",&[&market])?;
    tx.execute("UPDATE instrument_aliases a SET valid_until=now() WHERE a.market=$1 AND valid_until IS NULL AND NOT EXISTS (SELECT 1 FROM incoming n WHERE n.id=a.id AND a.symbol=CASE WHEN a.protocol='ws' THEN n.ws ELSE n.rest END)",&[&market])?;
    tx.execute("INSERT INTO instrument_aliases(id,market,protocol,symbol) SELECT id,$1,'rest',rest FROM incoming UNION ALL SELECT id,$1,'ws',ws FROM incoming ON CONFLICT(id,protocol) WHERE valid_until IS NULL DO NOTHING",&[&market])?;
    tx.batch_execute(
        "INSERT INTO instrument_policy(id) SELECT id FROM incoming ON CONFLICT DO NOTHING",
    )?;
    tx.execute("SELECT catalog.publish_kraken($1)", &[&market])?;
    tx.execute("UPDATE system.catalog_runs SET status='success',finished_at=now(),instruments_received=$2,instruments_created=$3,instruments_updated=$2::int-$3::int,
      instruments_missing=(SELECT count(*) FROM instruments WHERE market=$1 AND status='missing') WHERE id=$4",&[&market,&i32::try_from(list.len())?,&created,&attempt])?;
    tx.commit()?;
    Ok(list.len())
}
/// Explicitly bind an inactive catalog entry to an existing M9 registration.
pub fn bind(
    db: &mut Db,
    c: &Config,
    h: &Client,
    old: &str,
    existing: &str,
    rev: i64,
) -> Result<()> {
    let uid = existing.parse::<market_types::InstrumentId>()?.to_string();
    let info = mdse(c, h, "GET", &format!("instruments/{uid}"), None)?;
    let mut tx = db.transaction()?;
    let next = lock(&mut tx, rev)?;
    let r = tx.query_one(
        "SELECT ps,qs FROM instruments JOIN instrument_policy USING(id)
        WHERE id=$1 AND registration='pending' AND NOT (live_enabled OR sync_enabled) FOR UPDATE",
        &[&old],
    )?;
    ensure!(
        info["uuid"] == uid
            && info["price_scale"] == r.get::<_, i32>(0)
            && info["quantity_scale"] == r.get::<_, i32>(1),
        "incompatible registration"
    );
    let settings: market_types::Settings = serde_json::from_value(json!({
        "mode":info["candles"]["mode"],"intervals":info["candles"]["intervals"],
        "allowed_lateness":info["candles"]["allowed_lateness"]}))?;
    ensure!(settings.allowed_lateness == "5s", "unsupported lateness");
    tx.execute("UPDATE instruments SET id=$2 WHERE id=$1", &[&old, &uid])?;
    tx.execute(
        "UPDATE instrument_policy SET revision=$2,mode=$3,intervals=$4 WHERE id=$1",
        &[
            &uid,
            &next,
            &text(&info["candles"]["mode"])?,
            &settings.intervals,
        ],
    )?;
    tx.execute("UPDATE control SET revision=$1", &[&next])?;
    tx.commit()?;
    Ok(())
}

pub fn register(db: &mut Db, c: &Config, h: &Client) -> Result<()> {
    let selected = db.query(
        "SELECT i.id,ps,qs,coalesce(cs.mode,p.mode),CASE WHEN cs.instrument_id IS NULL THEN p.intervals ELSE ARRAY(SELECT interval_code FROM engine.candle_intervals WHERE instrument_id=cs.instrument_id AND enabled ORDER BY interval_code) END,generation,registration FROM instruments i
        JOIN instrument_policy p USING(id) LEFT JOIN engine.candle_settings cs ON cs.instrument_id=i.id::uuid WHERE (live_enabled OR sync_enabled)
        AND status IN ('online','expired') AND registration!='conflict' LIMIT $1",
        &[&(c.max_active as i64 + 1)],
    )?;
    ensure!(selected.len() <= c.max_active, "active limit exceeded");
    for row in selected {
        let id: String = row.get(0);
        let generation: i64 = row.get(5);
        let settings = json!({"mode":row.get::<_,String>(3),"intervals":row.get::<_,Vec<String>>(4),"allowed_lateness":"5s"});
        let body = json!({"uuid":id,"price_scale":row.get::<_,i32>(1),"quantity_scale":row.get::<_,i32>(2),"candles":settings});
        if row.get::<_, String>(6) == "pending"
            && let Err(e) = mdse(c, h, "POST", "instruments", Some(body.clone()))
        {
            if e.downcast_ref::<reqwest::Error>()
                .and_then(|e| e.status())
                .is_some_and(|s| s == 409)
            {
                db.execute(
                    "UPDATE instruments SET registration='conflict' WHERE id=$1 AND generation=$2",
                    &[&id, &generation],
                )?;
                eprintln!("registration conflict {id}");
                continue;
            }
            return Err(e);
        }
        let info = mdse(c, h, "GET", &format!("instruments/{id}"), None)?;
        if info["uuid"] != id
            || info["price_scale"] != body["price_scale"]
            || info["quantity_scale"] != body["quantity_scale"]
            || info["candles"]["mode"] != settings["mode"]
            || info["candles"]["intervals"].as_array().is_none_or(|a| {
                a.len() != settings["intervals"].as_array().map_or(0, Vec::len)
                    || a.iter().any(|v| {
                        !settings["intervals"]
                            .as_array()
                            .is_some_and(|b| b.contains(v))
                    })
            })
        {
            db.execute(
                "UPDATE instruments SET registration='conflict' WHERE id=$1 AND generation=$2",
                &[&id, &generation],
            )?;
            eprintln!("registration mismatch {id}");
            continue;
        }
        db.execute(
            "UPDATE instruments SET registration='ready',settings_revision=$2
          WHERE id=$1 AND generation=$3 AND (registration='pending' OR settings_revision<>$2)",
            &[
                &id,
                &info["candles"]["revision"].as_i64().context("revision")?,
                &generation,
            ],
        )?;
    }
    Ok(())
}
fn lock(tx: &mut Transaction<'_>, rev: i64) -> Result<i64> {
    let r: i64 = tx
        .query_one("SELECT revision FROM control FOR UPDATE", &[])?
        .get(0);
    ensure!(r == rev, "stale revision, current {r}");
    r.checked_add(1).context("revision overflow")
}
pub fn set(db: &mut Db, id: &str, live: bool, sync: bool, rev: i64) -> Result<()> {
    market_metadata::api::policy(
        db,
        "PATCH",
        id,
        json!({"expected_revision":rev,"live_enabled":live,"sync_enabled":sync}),
    )?;
    Ok(())
}
pub fn top(db: &mut Db, path: &str, rev: i64, apply: bool) -> Result<()> {
    ensure!(std::fs::metadata(path)?.len() <= 1048576);
    let result = market_metadata::api::selection(
        db,
        json!({"expected_revision":rev,"csv":std::fs::read_to_string(path)?}),
        apply,
    )?;
    println!("{result}");
    ensure!(result["blocked"] == false, "selection blocked");
    Ok(())
}
#[derive(Deserialize)]
pub struct Gap {
    instrument_id: String,
    session_id: String,
    from: String,
    to: String,
    reason: String,
}
pub fn report_gap(v: Gap) -> Result<()> {
    ensure!(
        !v.session_id.is_empty()
            && matches!(
                v.reason.as_str(),
                "disconnect" | "timeout" | "overflow" | "restart" | "policy_expired"
            )
    );
    gap(
        &mut db(false)?,
        &v.instrument_id,
        v.from.parse()?,
        v.to.parse()?,
        &v.reason,
    )
}
pub fn gap(db: &mut Db, id: &str, a: i64, b: i64, reason: &str) -> Result<()> {
    ensure!(a < b);
    let mut tx = db.transaction()?;
    tx.query_one("SELECT id FROM instruments WHERE id=$1 FOR UPDATE", &[&id])?;
    let (mut lo, mut hi) = (a, b);
    for r in tx.query("DELETE FROM sync_gaps WHERE id=$1 AND dataset='trades' AND status='pending' AND reason=$2 AND from_ns<=$4 AND to_ns>=$3 RETURNING from_ns,to_ns",&[&id,&reason,&a,&b])?{lo=lo.min(r.get(0));hi=hi.max(r.get(1))}
    tx.execute("INSERT INTO sync_gaps(id,dataset,from_ns,to_ns,reason) VALUES($1,'trades',$2,$3,$4) ON CONFLICT(id,dataset,from_ns,reason) DO UPDATE SET status='pending',to_ns=excluded.to_ns",&[&id,&lo,&hi,&reason])?;
    tx.commit()?;
    Ok(())
}
