use super::*;
use postgres::{Client as Db, Transaction};
use std::collections::{BTreeSet, HashSet};
use uuid::Uuid;
pub fn migrate(db: &mut Db) -> Result<()> {
    let mut tx = db.transaction()?;
    tx.batch_execute(include_str!(
        "../../../infrastructure/migrations/metadata/001.sql"
    ))?;
    tx.commit()?;
    Ok(())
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
    tx.execute("INSERT INTO incoming SELECT * FROM jsonb_populate_recordset(NULL::incoming,$1::text::jsonb)",&[&serde_json::to_string(&list)?])?;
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
        "SELECT id,ps,qs,mode,intervals,generation,registration FROM instruments
        JOIN instrument_policy USING(id) WHERE (live_enabled OR sync_enabled)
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
            || info["candles"]["intervals"] != settings["intervals"]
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
    let mut tx = db.transaction()?;
    let next = lock(&mut tx, rev)?;
    ensure!(tx.execute("UPDATE instrument_policy SET live_enabled=$2,sync_enabled=$3,manual=true,source='manual',revision=$4 WHERE id=$1",&[&id,&live,&sync,&next])?==1,"unknown UUID");
    tx.execute("UPDATE control SET revision=$1", &[&next])?;
    tx.commit()?;
    Ok(())
}
#[derive(Deserialize)]
struct Rank {
    as_of_utc: String,
    source: String,
    rank: u32,
    asset_id: String,
}
pub fn top(db: &mut Db, path: &str, rev: i64, apply: bool) -> Result<()> {
    top_at(db, path, rev, apply, now())
}
fn top_at(db: &mut Db, path: &str, rev: i64, apply: bool, at: i64) -> Result<()> {
    let file = std::fs::File::open(path)?;
    ensure!(file.metadata()?.len() <= 1048576);
    let mut rows = csv::Reader::from_reader(file)
        .deserialize::<Rank>()
        .collect::<Result<Vec<_>, _>>()?;
    rows.sort_by(|a, b| (a.rank, &a.asset_id).cmp(&(b.rank, &b.asset_id)));
    let first = rows.first().context("empty ranking")?;
    let stamp = iso(&json!(first.as_of_utc))?;
    ensure!(
        (0..=86400000000000).contains(&(i128::from(at) - i128::from(stamp))),
        "ranking expired"
    );
    ensure!(
        !first.source.is_empty()
            && rows
                .iter()
                .all(|r| r.rank > 0 && r.source == first.source && r.as_of_utc == first.as_of_utc)
    );
    let mut tx = db.transaction()?;
    let next = lock(&mut tx, rev)?;
    let mut seen = HashSet::new();
    let mut ids = BTreeSet::new();
    for r in &rows {
        if !seen.insert(&r.asset_id) {
            continue;
        }
        let result=tx.query("SELECT i.id FROM instruments i JOIN assets a ON i.base=a.id WHERE a.ranking_id=$1 AND a.kind='crypto' AND i.market='spot' AND i.quote='USD' AND i.status='online' AND i.registration!='conflict'",&[&r.asset_id])?;
        if result.len() == 1 {
            ids.insert(result[0].get::<_, String>(0));
        } else {
            eprintln!("excluded {} (missing, ambiguous or ineligible)", r.asset_id)
        }
        if ids.len() == 10 {
            break;
        }
    }
    ensure!(ids.len() == 10, "fewer than ten eligible assets");
    let ids: Vec<_> = ids.into_iter().collect();
    let ranking: Vec<_> = rows
        .iter()
        .map(|r| format!("{}:{}", r.rank, r.asset_id))
        .collect();
    let changes=tx.query("SELECT id,manual FROM instrument_policy WHERE live_enabled IS DISTINCT FROM (id=ANY($1)) OR sync_enabled IS DISTINCT FROM (id=ANY($1))",&[&ids])?;
    for r in &changes {
        let id: String = r.get(0);
        println!("{id} live=sync={}", ids.contains(&id));
        ensure!(!r.get::<_, bool>(1), "manual override {id}")
    }
    if !apply {
        return Ok(());
    }
    if changes.is_empty() && !tx.query("SELECT 1 FROM selection_versions WHERE revision=$1 AND source=$2 AND as_of=$3::text::timestamptz AND ranking=$4",&[&rev,&first.source,&first.as_of_utc,&ranking])?.is_empty(){return Ok(())}
    tx.execute("UPDATE instrument_policy SET live_enabled=(id=ANY($1)),sync_enabled=(id=ANY($1)),source='market_cap',revision=$2 WHERE NOT manual",&[&ids,&next])?;
    tx.execute("INSERT INTO selection_versions(revision,source,as_of,method,ranking) VALUES($1,$2,$3::text::timestamptz,'market_cap',$4)",&[&next,&first.source,&first.as_of_utc,&ranking])?;
    tx.execute("UPDATE control SET revision=$1", &[&next])?;
    tx.commit()?;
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

#[test]
#[ignore = "run by scripts/m10_smoke.py with a disposable migrated PostgreSQL"]
fn ranking_at_fixture_time() -> Result<()> {
    let mut conn = db(false)?;
    // Only shadow tables in this connection. The real policy is checked separately.
    conn.batch_execute("
      CREATE TEMP TABLE control AS SELECT 0::bigint AS revision;
      CREATE TEMP TABLE selection_versions (LIKE public.selection_versions INCLUDING ALL);
      CREATE TEMP TABLE assets AS SELECT 'A'||lpad(n::text,2,'0') AS id,
        'A'||lpad(n::text,2,'0') AS ranking_id,CASE WHEN n=2 THEN 'stablecoin' ELSE 'crypto' END AS kind
        FROM generate_series(1,12) AS n;
      CREATE TEMP TABLE instruments AS SELECT id||market AS id,id AS base,market,'USD' AS quote,
        'online' AS status,'pending' AS registration FROM assets CROSS JOIN (VALUES('spot'),('derivatives')) m(market)
        WHERE market='derivatives' OR id<>'A04';
      CREATE TEMP TABLE instrument_policy AS SELECT id,false AS manual,false AS live_enabled,false AS sync_enabled,
        'default'::text AS source,0::bigint AS revision FROM instruments;")?;
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/kraken-m10/ranking.csv"
    );
    let at = iso(&json!("2026-12-17T01:00:00Z"))?;
    top_at(&mut conn, fixture, 0, true, at)?;
    top_at(&mut conn, fixture, 1, true, at)?;
    assert!(top_at(&mut conn, fixture, 0, true, at).is_err());
    assert!(top_at(&mut conn, fixture, 1, true, at + 86_400_000_000_000).is_err());
    let active: Vec<String> = conn
        .query(
            "SELECT id FROM instrument_policy WHERE live_enabled OR sync_enabled ORDER BY id",
            &[],
        )?
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        active,
        [1, 3, 5, 6, 7, 8, 9, 10, 11, 12].map(|n| format!("A{n:02}spot"))
    );
    assert_eq!(
        conn.query_one(
            "SELECT count(*) FROM instrument_policy WHERE live_enabled AND sync_enabled",
            &[]
        )?
        .get::<_, i64>(0),
        10
    );
    conn.execute("DELETE FROM instruments WHERE base='A12'", &[])?;
    assert!(top_at(&mut conn, fixture, 1, true, at).is_err());
    assert_eq!(
        conn.query_one("SELECT revision FROM control", &[])?
            .get::<_, i64>(0),
        1
    );
    Ok(())
}
