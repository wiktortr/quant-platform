//! Shared, parameterised catalog queries. Table names are selected from a closed list.
use super::*;
use anyhow::bail;
use serde_json::{Value, json};
use std::collections::BTreeMap;
pub type Query = BTreeMap<String, String>;
fn parse(s: &str) -> Result<Value> {
    fn exact(v: &mut Value) {
        match v {
            Value::Object(map) => {
                for (field, v) in map.iter_mut() {
                    if v.is_number()
                        && (field.ends_with("_ns")
                            || matches!(
                                field.as_str(),
                                "history_from"
                                    | "history_until"
                                    | "base_value"
                                    | "contract_multiplier"
                                    | "contract_size"
                                    | "coupon_rate"
                                    | "expense_ratio"
                                    | "face_value"
                                    | "leverage_factor"
                                    | "minimum_quantity"
                                    | "quantity_step"
                                    | "spread_bps"
                                    | "strike_price"
                                    | "tick_size"
                            ))
                    {
                        *v = Value::String(v.to_string());
                    } else {
                        exact(v);
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(exact),
            _ => {}
        }
    }
    let mut value: Value = serde_json::from_str(s)?;
    exact(&mut value);
    if let Some(obj) = value.as_object_mut()
        && obj.contains_key("job_type")
    {
        for k in ["idempotency_key", "lease_owner", "request_hash"] {
            obj.remove(k);
        }
    }
    Ok(value)
}
fn one(db: &mut Client, sql: &str, id: &str) -> Result<Value> {
    let row = db.query_opt(sql, &[&id])?.context("missing")?;
    parse(row.try_get(0)?)
}
fn limit(q: &Query) -> Result<i64> {
    let n = q
        .get("limit")
        .map_or(Some(25), |s| s.parse().ok())
        .context("invalid")?;
    ensure!((1..=100).contains(&n), "invalid");
    Ok(n)
}
fn page(mut items: Vec<Value>, n: i64, cursor: String) -> Value {
    let next = if items.len() > n as usize {
        items.pop();
        Some(cursor)
    } else {
        None
    };
    json!({"items":items,"next_cursor":next})
}
pub fn search(db: &mut Client, q: &Query) -> Result<Value> {
    let n = limit(q)?;
    let mut filters = q.clone();
    let cursor = filters.remove("cursor");
    filters.remove("limit");
    let text = filters.get("q").map_or("", String::as_str).trim();
    ensure!(
        text.chars().count() <= 128 && (!text.is_empty() || filters.keys().any(|k| k != "q")),
        "invalid"
    );
    let mut where_sql = Vec::new();
    for (key, value) in &filters {
        let col = match key.as_str() {
            "q" => continue,
            "provider" => "p.code",
            "exchange" => "x.code",
            "feed" => "f.code",
            "asset_class" => "ac.code",
            "instrument_type" => "t.code",
            "kind" => "ak.code",
            "sub_kind" => "sk.code",
            "currency" => "cur.code",
            "country" => "i.country_code",
            "issuer" => "i.issuer_id::text",
            "active" => "s.is_active::text",
            "tradable" => "s.is_tradable::text",
            "status" => "l.exchange_status",
            "live" => "(l.supports_live AND f.supports_live AND f.enabled AND p.enabled)::text",
            "history" => {
                "(l.supports_history AND f.supports_history AND f.enabled AND p.enabled)::text"
            }
            "underlying_id" => "d.underlying_instrument_id::text",
            "option_type" => "opt.option_type",
            "strike_from" | "strike_to" | "expiry_from" | "expiry_to" => {
                let (col, ty) = if key.starts_with("strike") {
                    ("opt.strike_price", "numeric")
                } else {
                    ("d.expiration_at", "timestamptz")
                };
                let op = if key.ends_with("from") { ">=" } else { "<" };
                where_sql.push(format!("{col}{op}($2::text::jsonb->>'{key}')::{ty}"));
                continue;
            }
            _ => bail!("invalid"),
        };
        ensure!(!value.is_empty() && value.len() <= 256, "invalid");
        where_sql.push(format!(
            "{col}=ANY(string_to_array($2::text::jsonb->>'{key}',','))"
        ));
    }
    if !filters.contains_key("active") && !filters.contains_key("status") {
        where_sql.push("s.is_active".to_owned());
    }
    if where_sql.is_empty() {
        where_sql.push("true".into())
    }
    let filter = serde_json::to_string(&filters)?;
    let mut tx = db.transaction()?;
    tx.batch_execute(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL jit=off",
    )?;
    let revision: i64 = tx
        .query_one("SELECT search_revision FROM system.control", &[])?
        .get(0);
    let prefix = digest(&format!("{revision}:{filter}"));
    let after = if let Some(ref cursor) = cursor {
        let (sig, key) = cursor.split_once(':').context("invalid")?;
        ensure!(sig == digest(&format!("{prefix}:{key}")), "stale");
        key
    } else {
        ""
    };
    let normalized=tx.query_one("SELECT lower(unaccent($1::text)),regexp_replace(lower(unaccent($1::text)),'[[:space:]/._-]','','g')",&[&text])?;
    let v: String = normalized.try_get(0)?;
    let norm: String = normalized.try_get(1)?;
    ensure!(!norm.is_empty() || text.is_empty(), "invalid");
    // Separate index paths keep an expensive similarity predicate from forcing
    // a sequential scan on exact symbols, identifiers or transport aliases.
    let projection = if text.is_empty() {
        "catalog.instrument_search s"
    } else {
        r#"(SELECT DISTINCT listing_id FROM (
         SELECT listing_id FROM catalog.instrument_search WHERE identifiers @> ARRAY[$1::text]
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE aliases @> ARRAY[$1::text]
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE normalized_symbol LIKE $6 ESCAPE '!'
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE normalized_name LIKE $7 ESCAPE '!'
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE length($1::text)>=3 AND search_vector @@ plainto_tsquery('simple',$1)
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE length($1::text)>=3 AND normalized_name LIKE $8 ESCAPE '!'
         UNION ALL SELECT listing_id FROM catalog.instrument_search WHERE length($1::text)>=3 AND description_normalized LIKE $8 ESCAPE '!'
         UNION ALL (SELECT listing_id FROM catalog.instrument_search WHERE length($1::text)>=3 AND normalized_name % $1 ORDER BY similarity(normalized_name,$1) DESC,listing_id LIMIT 512)
        ) ids) candidates CROSS JOIN LATERAL
        (SELECT * FROM catalog.instrument_search WHERE listing_id=candidates.listing_id LIMIT 1) s"#
    };
    let escape = |s: &str| {
        format!(
            "{}%",
            s.replace('!', "!!").replace('%', "!%").replace('_', "!_")
        )
    };
    let sql = format!(
        r#"WITH term AS (SELECT $1::text v,$5::text norm),matches AS MATERIALIZED (
 SELECT s.*,p.code provider,f.code feed,x.code exchange,t.code instrument_type,ac.code asset_class,
 l.exchange_status,l.unsupported_reason,coalesce(o.description,i.description) description,
 CASE WHEN o.name IS NOT NULL THEN 'override' ELSE 'catalog' END name_source,i.value_unit,
 l.supports_live AND f.supports_live AND f.enabled AND p.enabled live_available,
 l.supports_history AND f.supports_history AND f.enabled AND p.enabled history_available,
 coalesce(pol.live_enabled,false) live_enabled,coalesce(pol.sync_enabled,false) sync_enabled,
 CASE WHEN v='' THEN 0 WHEN s.identifiers @> ARRAY[v] THEN 1 WHEN s.normalized_symbol=norm THEN 2
 WHEN s.aliases @> ARRAY[v] THEN 3 WHEN norm<>'' AND starts_with(s.normalized_symbol,norm) THEN 4
 WHEN starts_with(s.normalized_name,v) THEN 5 WHEN length(v)<3 THEN 99
 WHEN s.search_vector @@ plainto_tsquery('simple',v) THEN 6 WHEN strpos(s.normalized_name,v)>0 THEN 7
 WHEN s.normalized_name % v THEN 8 WHEN strpos(s.description_normalized,v)>0 THEN 9 ELSE 99 END AS rank,
 round(1000*similarity(s.search_text,v))::int score
 FROM {projection} CROSS JOIN term
 JOIN catalog.instrument_listings l ON l.id=s.listing_id JOIN catalog.instruments i ON i.id=s.instrument_id
 JOIN catalog.providers p ON p.id=s.provider_id JOIN catalog.feeds f ON f.id=s.feed_id
 JOIN catalog.instrument_types t ON t.id=s.instrument_type_id JOIN catalog.asset_classes ac ON ac.id=s.asset_class_id
 LEFT JOIN catalog.exchanges x ON x.id=s.exchange_id LEFT JOIN catalog.assets a ON a.id=i.base_asset_id
 LEFT JOIN catalog.assets cur ON cur.id=i.currency_id LEFT JOIN catalog.asset_kinds ak ON ak.id=a.kind_id
 LEFT JOIN catalog.asset_sub_kinds sk ON sk.id=a.sub_kind_id LEFT JOIN catalog.instrument_overrides o ON o.instrument_id=i.id
 LEFT JOIN catalog.derivative_details d ON d.instrument_id=i.id LEFT JOIN catalog.option_details opt ON opt.instrument_id=i.id
 LEFT JOIN public.instrument_policy pol ON pol.id=s.listing_id::text
 WHERE $2::text IS NOT NULL AND $6::text IS NOT NULL AND $7::text IS NOT NULL AND $8::text IS NOT NULL AND {}),
 ranked AS (SELECT m.*,rank::text||lpad((1000-score)::text,4,'0')||normalized_symbol||':'||listing_id::text k FROM matches m WHERE rank<10)
 SELECT (to_jsonb(r)-ARRAY['k','search_vector','search_text','normalized_name','description_normalized'])::text,k FROM ranked r WHERE k>$3 ORDER BY k LIMIT $4"#,
        where_sql.join(" AND ")
    );
    let rows = tx.query(
        &sql,
        &[
            &v,
            &filter,
            &after,
            &(n + 1),
            &norm,
            &escape(&norm),
            &escape(&v),
            &format!("%{}", escape(&v)),
        ],
    )?;
    let mut items = Vec::new();
    let mut last = String::new();
    for row in rows {
        if items.len() < n as usize {
            last = row.try_get(1)?;
        }
        items.push(parse(row.try_get(0)?)?);
    }
    tx.commit()?;
    Ok(page(
        items,
        n,
        format!("{}:{last}", digest(&format!("{prefix}:{last}"))),
    ))
}
fn table(path: &[&str]) -> Option<(&'static str, &'static str)> {
    Some(match path {
        ["instruments"] => (
            "(SELECT r.instrument_id AS uuid,r.price_scale,r.quantity_scale,r.listing_id,r.status,p.code provider,x.code exchange,t.code instrument_type FROM engine.instrument_registry r LEFT JOIN catalog.instrument_listings l ON l.id=r.listing_id LEFT JOIN catalog.feeds f ON f.id=l.feed_id LEFT JOIN catalog.providers p ON p.id=f.provider_id LEFT JOIN catalog.exchanges x ON x.id=l.exchange_id LEFT JOIN catalog.instruments i ON i.id=l.instrument_id LEFT JOIN catalog.instrument_types t ON t.id=i.instrument_type_id WHERE r.applied_revision=r.revision)",
            "uuid",
        ),
        ["providers"] => ("catalog.providers", "id"),
        ["exchanges"] => ("catalog.exchanges", "id"),
        ["assets"] => ("catalog.assets", "id"),
        ["issuers"] => ("catalog.issuers", "id"),
        ["asset-classes"] => ("catalog.asset_classes", "id"),
        ["asset-kinds"] => ("catalog.asset_kinds", "id"),
        ["asset-sub-kinds"] => ("catalog.asset_sub_kinds", "id"),
        ["instrument-types"] => ("catalog.instrument_types", "id"),
        ["catalog", "instruments"] => ("catalog.instruments", "id"),
        ["catalog", "listings"] => ("catalog.instrument_listings", "id"),
        ["collection", "subscriptions"] => ("collection.subscriptions", "listing_id"),
        ["collection", "policies"] => ("collection.instrument_policy", "listing_id"),
        ["collection", "selections"] => ("collection.selection_versions", "revision"),
        ["sync", "progress"] => ("system.sync_progress", "listing_id"),
        ["sync", "gaps"] => ("system.sync_gaps", "id"),
        ["sync", "catalog-runs"] => ("system.catalog_runs", "id"),
        ["sync", "jobs"] => ("system.sync_jobs", "id"),
        _ => return None,
    })
}
fn read(db: &mut Client, path: &[&str], q: &Query) -> Result<Value> {
    if path == ["catalog", "search"] {
        return search(db, q);
    }
    if path == ["sync", "status"] {
        return Ok(
            json!({"items":db.query("SELECT state,count(*) FROM system.sync_progress GROUP BY state ORDER BY state LIMIT 100",&[])?.iter().map(|r|json!({"state":r.get::<_,String>(0),"count":r.get::<_,i64>(1)})).collect::<Vec<_>>()}),
        );
    }
    if let ["instruments", uid] = path {
        let mut value = one(
            db,
            "SELECT h.new_value::text FROM engine.instrument_registry r JOIN engine.configuration_history h ON h.instrument_id=r.instrument_id AND h.revision=r.applied_revision WHERE r.instrument_id=$1::text::uuid",
            uid,
        )?;
        let details=one(db,"SELECT jsonb_build_object('catalog',to_jsonb(i),'provider',jsonb_build_object('code',p.code,'feed',f.code,'exchange',x.code),'collection',to_jsonb(pol))::text FROM catalog.instrument_listings l JOIN catalog.instruments i ON i.id=l.instrument_id JOIN catalog.feeds f ON f.id=l.feed_id JOIN catalog.providers p ON p.id=f.provider_id LEFT JOIN catalog.exchanges x ON x.id=l.exchange_id LEFT JOIN collection.instrument_policy pol ON pol.listing_id=l.id WHERE l.id=$1::text::uuid",uid).or_else(|e|if e.to_string()=="missing"{Ok(Value::Null)}else{Err(e)})?;
        let mut out = json!({"uuid":uid,"price_scale":value["price_scale"],"quantity_scale":value["quantity_scale"],"candles":value["candles"]});
        for k in q.get("include").context("invalid")?.split(',') {
            match k {
                "settings" => {
                    for key in ["uuid", "price_scale", "quantity_scale", "candles"] {
                        value.as_object_mut().context("missing")?.remove(key);
                    }
                    out[k] = value.clone()
                }
                "catalog" | "provider" | "collection" => out[k] = details[k].clone(),
                _ => bail!("invalid"),
            }
        }
        return Ok(out);
    }
    let n = limit(q)?;
    let (source, key, criteria, bind, single) = match path {
        ["instruments", v, "configuration-history"] => (
            "engine.configuration_history",
            "id",
            "t.instrument_id::text=$1",
            *v,
            false,
        ),
        ["providers", v, "feeds"] => ("catalog.feeds", "id", "t.provider_id::text=$1", *v, false),
        ["providers", v, "instruments"] => (
            "catalog.instrument_listings",
            "id",
            "t.feed_id IN (SELECT id FROM catalog.feeds WHERE provider_id::text=$1)",
            *v,
            false,
        ),
        ["exchanges", v, "instruments"] => (
            "catalog.instrument_listings",
            "id",
            "t.exchange_id::text=$1",
            *v,
            false,
        ),
        ["catalog", "instruments", v, "listings"] => (
            "catalog.instrument_listings",
            "id",
            "t.instrument_id::text=$1",
            *v,
            false,
        ),
        ["catalog", "instruments", v, "identifiers"] => (
            "catalog.instrument_identifiers",
            "id",
            "t.instrument_id::text=$1",
            *v,
            false,
        ),
        ["catalog", "instruments", v, "derivatives"] => (
            "catalog.derivative_details",
            "instrument_id",
            "t.underlying_instrument_id::text=$1",
            *v,
            false,
        ),
        ["catalog", "instruments", v, "options"] => (
            "(SELECT o.*,d.underlying_instrument_id,d.expiration_at FROM catalog.option_details o JOIN catalog.derivative_details d USING(instrument_id))",
            "instrument_id",
            "t.underlying_instrument_id::text=$1",
            *v,
            false,
        ),
        ["sync", "progress", v] => (
            "system.sync_progress",
            "listing_id",
            "t.listing_id::text=$1",
            *v,
            false,
        ),
        _ => {
            if let Some((src, key)) = table(path) {
                (src, key, "$1::text IS NOT NULL", "", false)
            } else {
                let (v, prefix) = path.split_last().context("missing")?;
                let (src, key) = table(prefix).context("missing")?;
                (src, key, "", *v, true)
            }
        }
    };
    let mut condition = if single {
        format!("t.{key}::text=$1")
    } else {
        criteria.to_owned()
    };
    let mut args = q.clone();
    args.remove("limit");
    let cursor = args.remove("cursor");
    for k in args.keys() {
        if path == ["instruments"]
            && matches!(
                k.as_str(),
                "provider" | "exchange" | "status" | "listing_id" | "instrument_type"
            )
        {
            condition.push_str(&format!(" AND t.{k}::text=($2::text::jsonb->>'{k}')"));
            continue;
        }
        let clause = match (source, k.as_str()) {
            ("catalog.assets", "kind") | ("catalog.asset_sub_kinds", "kind") => {
                "t.kind_id IN (SELECT id FROM catalog.asset_kinds WHERE code=$2::text::jsonb->>'kind')"
            }
            ("catalog.assets", "sub_kind") => {
                "t.sub_kind_id IN (SELECT id FROM catalog.asset_sub_kinds WHERE code=$2::text::jsonb->>'sub_kind')"
            }
            ("engine.configuration_history", "operation_id") => {
                "t.operation_id::text=$2::text::jsonb->>'operation_id'"
            }
            _ => bail!("invalid"),
        };
        condition.push_str(" AND ");
        condition.push_str(clause);
    }
    let params = serde_json::to_string(&args)?;
    let version: i64 = db
        .query_one("SELECT search_revision FROM system.control", &[])?
        .try_get(0)?;
    let prefix = digest(&format!("{path:?}{params}:{version}"));
    let offset = if let Some(c) = cursor {
        let (hash, num) = c.split_once(':').context("invalid")?;
        ensure!(hash == prefix, "stale");
        num.parse::<i64>()
            .ok()
            .filter(|x| (0..=100_000_000).contains(x))
            .context("invalid")?
    } else {
        0
    };
    let order = match source {
        "system.sync_progress" => "listing_id,dataset,interval_code",
        _ if path.last() == Some(&"options") => {
            "expiration_at,strike_price,option_type,instrument_id"
        }
        _ => key,
    };
    let projection = match source {
        "system.sync_jobs" => {
            "to_jsonb(t)-ARRAY['idempotency_key','request_hash','lease_owner']||jsonb_build_object('from_ns',t.from_ns::text,'to_ns',t.to_ns::text)"
        }
        "engine.configuration_history" => {
            "to_jsonb(t)||jsonb_build_object('activation_ns',t.activation_ns::text)"
        }
        "collection.instrument_policy" => {
            "to_jsonb(t)||jsonb_build_object('history_from_ns',t.history_from_ns::text,'history_until_ns',t.history_until_ns::text)"
        }
        "collection.selection_versions" => {
            "to_jsonb(t)||jsonb_build_object('items',(SELECT jsonb_agg(a) FROM (SELECT * FROM collection.selection_items WHERE selection_id=t.id ORDER BY ordinal LIMIT 100) a))"
        }
        "catalog.instruments" => {
            "to_jsonb(t)||jsonb_build_object('overrides',(SELECT to_jsonb(o) FROM catalog.instrument_overrides o WHERE o.instrument_id=t.id),'derivative_details',(SELECT to_jsonb(v) FROM catalog.derivative_details v WHERE v.instrument_id=t.id),'details',coalesce((SELECT to_jsonb(v) FROM catalog.option_details v WHERE v.instrument_id=t.id),(SELECT to_jsonb(v) FROM catalog.bond_details v WHERE v.instrument_id=t.id),(SELECT to_jsonb(v) FROM catalog.fund_details v WHERE v.instrument_id=t.id),(SELECT to_jsonb(v) FROM catalog.index_details v WHERE v.instrument_id=t.id),(SELECT to_jsonb(v) FROM catalog.economic_details v WHERE v.instrument_id=t.id)),'identifiers',(SELECT jsonb_agg(a) FROM (SELECT * FROM catalog.instrument_identifiers WHERE instrument_id=t.id ORDER BY id LIMIT 100) a))"
        }
        "catalog.instrument_listings" => {
            "to_jsonb(t)||jsonb_build_object('aliases',(SELECT jsonb_agg(a) FROM (SELECT * FROM catalog.instrument_aliases WHERE listing_id=t.id LIMIT 128) a))"
        }
        _ => "to_jsonb(t)",
    };
    let sql = format!(
        "SELECT ({projection})::text FROM {source} t WHERE {condition} AND $2::text IS NOT NULL ORDER BY {order} LIMIT $3 OFFSET $4"
    );
    let mut out = Vec::new();
    for r in db.query(&sql, &[&bind, &params, &(n + 1), &offset])? {
        out.push(parse(r.try_get(0)?)?);
    }
    if single {
        return out.pop().context("missing");
    }
    Ok(page(out, n, format!("{prefix}:{}", offset + n)))
}
pub fn handle(
    db: &mut Client,
    method: &str,
    path: &[&str],
    q: &Query,
    tag: Option<&str>,
    body: Value,
) -> Result<(u16, Value)> {
    if method == "GET" {
        return Ok((200, read(db, path, q)?));
    }
    ensure!(q.is_empty(), "invalid");
    if matches!(path, ["sync", "jobs", _, "cancel"]) {
        ensure!(body.is_null() || body == json!({}), "invalid");
    }
    match (method, path) {
        ("POST", ["collection", "selections", op @ ("apply" | "preview")]) => {
            Ok((200, selection(db, body, *op == "apply")?))
        }
        ("POST", ["sync", "jobs"]) => Ok((202, job(db, body, tag.context("invalid")?)?)),
        ("POST", ["sync", "jobs", id, "cancel"]) => Ok((
            202,
            one(
                db,
                "UPDATE system.sync_jobs AS j SET state=CASE state WHEN 'queued' THEN 'cancelled' WHEN 'running' THEN 'cancel_requested' ELSE state END,finished_at=CASE WHEN state='queued' THEN now() ELSE finished_at END,cancel_requested_at=CASE WHEN state IN ('queued','running') THEN now() ELSE cancel_requested_at END WHERE id::text=$1 RETURNING to_jsonb(j)::text",
                id,
            )?,
        )),
        ("POST", ["collection", "policies", "batch"])
        | ("PUT" | "PATCH", ["collection", "policies", _]) => {
            Ok((200, policy(db, method, path[2], body)?))
        }
        ("POST" | "PATCH", _) => Ok((
            if method == "POST" { 201 } else { 200 },
            mutate(db, method, path, tag, body)?,
        )),
        _ => bail!("missing"),
    }
}

fn allowed(value: &Value, keys: &[&str]) -> Result<()> {
    ensure!(
        value
            .as_object()
            .is_some_and(|o| !o.is_empty() && o.keys().all(|k| keys.contains(&k.as_str()))),
        "invalid"
    );
    Ok(())
}
fn timestamp(v: &Value) -> Result<Option<i64>> {
    if v.is_null() {
        return Ok(None);
    }
    let time = chrono::DateTime::parse_from_rfc3339(v.as_str().context("invalid")?)
        .map_err(|_| anyhow::anyhow!("invalid"))?;
    Ok(Some(time.timestamp_nanos_opt().context("invalid")?))
}
pub fn policy(db: &mut Client, method: &str, id: &str, v: Value) -> Result<Value> {
    let batch = id == "batch";
    let changes = if batch {
        allowed(&v, &["expected_revision", "items"])?;
        v["items"].as_array().context("invalid")?.clone()
    } else {
        vec![v.clone()]
    };
    ensure!((1..=100).contains(&changes.len()), "invalid");
    let mut tx = db.transaction()?;
    let current: i64 = tx
        .query_one("SELECT revision FROM control FOR UPDATE", &[])?
        .get(0);
    ensure!(
        v["expected_revision"].as_i64().context("invalid")? == current,
        "conflict"
    );
    let next = current.checked_add(1).context("conflict")?;
    let mut ids = std::collections::BTreeSet::new();
    for row in changes {
        allowed(
            &row,
            &[
                "expected_revision",
                "listing_id",
                "live_enabled",
                "sync_enabled",
                "history_from",
                "history_until",
                "priority",
                "sync_interval_seconds",
            ],
        )?;
        let key = if batch {
            row["listing_id"].as_str().context("invalid")?
        } else {
            id
        };
        ensure!(
            ids.insert(key.to_owned()) && row.get("listing_id").is_none_or(|x| x == key),
            "invalid"
        );
        if method == "PUT" {
            ensure!(
                row["live_enabled"].is_boolean() && row["sync_enabled"].is_boolean(),
                "invalid"
            )
        }
        for field in ["live_enabled", "sync_enabled"] {
            ensure!(row.get(field).is_none_or(Value::is_boolean), "invalid")
        }
        let from = timestamp(&row["history_from"])?;
        let until = timestamp(&row["history_until"])?;
        let r=tx.execute("UPDATE instrument_policy p SET live_enabled=coalesce((v->>'live_enabled')::boolean,live_enabled),sync_enabled=coalesce((v->>'sync_enabled')::boolean,sync_enabled),
 history_from=CASE WHEN v?'history_from' OR $6 THEN $3 ELSE history_from END, history_until=CASE WHEN v?'history_until' OR $6 THEN $4 ELSE history_until END,
 priority=coalesce((v->>'priority')::smallint,CASE WHEN $6 THEN 0 ELSE priority END),
 sync_interval_seconds=CASE WHEN v?'sync_interval_seconds' OR $6 THEN (v->>'sync_interval_seconds')::int ELSE sync_interval_seconds END,
 source='manual',manual=true,revision=$5,updated_at=now() FROM (SELECT $2::text::jsonb v) j WHERE p.id=$1",
 &[&key,&row.to_string(),&from,&until,&next,&(method=="PUT")])?;
        ensure!(r == 1, "missing")
    }
    tx.execute(
        "UPDATE control SET revision=$1,search_revision=search_revision+1",
        &[&next],
    )?;
    tx.commit()?;
    Ok(json!({"revision":next,"listing_ids":ids,"state":"pending"}))
}
fn job(db: &mut Client, v: Value, key: &str) -> Result<Value> {
    allowed(
        &v,
        &[
            "feed_id",
            "job_type",
            "listing_id",
            "history_from",
            "history_until",
            "dataset",
        ],
    )?;
    ensure!(
        (1..=128).contains(&key.len()) && key.bytes().all(|x| x.is_ascii_graphic()),
        "invalid"
    );
    let hash = digest(&v.to_string());
    let mut tx = db.transaction()?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(9485362)")?;
    if let Some(old) = tx.query_opt(
        "SELECT request_hash,to_jsonb(j)::text FROM system.sync_jobs j WHERE idempotency_key=$1",
        &[&key],
    )? {
        ensure!(old.get::<_, String>(0) == hash, "conflict");
        return parse(old.try_get(1)?);
    }
    let feed = i32::try_from(v["feed_id"].as_i64().context("invalid")?)
        .map_err(|_| anyhow::anyhow!("invalid"))?;
    let kind = v["job_type"].as_str().context("invalid")?;
    let listing = v["listing_id"].as_str();
    let from = timestamp(&v["history_from"])?;
    let until = timestamp(&v["history_until"])?;
    ensure!(v.get("dataset").is_none_or(|v| v == "trades"), "invalid");
    ensure!(tx.query_opt("SELECT f.id FROM catalog.feeds f JOIN catalog.providers p ON p.id=f.provider_id WHERE f.id=$1 AND f.enabled AND p.enabled AND p.code='KRAKEN' AND f.code IN ('SPOT','DERIVATIVES')",&[&feed])?.is_some(),"conflict");
    let rev = match kind {
        "catalog" => {
            ensure!(
                listing.is_none() && from.is_none() && until.is_none(),
                "invalid"
            );
            0_i64
        }
        "history" => {
            ensure!(
                from.is_some() && from < until && listing.is_some(),
                "invalid"
            );
            tx.query_opt("SELECT revision FROM collection.subscriptions WHERE sync AND listing_id::text=$1 AND feed_id=$2 AND (history_from IS NULL OR history_from<=$3) AND (history_until IS NULL OR history_until>=$4)",&[&listing,&feed,&from,&until])?.context("conflict")?.get(0)
        }
        _ => bail!("invalid"),
    };
    ensure!(tx.query_one("SELECT count(*)<1024 FROM system.sync_jobs WHERE state IN ('queued','running','cancel_requested')",&[])?.get::<_,bool>(0),"limit");
    let r=tx.query_one("INSERT INTO system.sync_jobs AS j(id,idempotency_key,request_hash,job_type,feed_id,listing_id,dataset,from_ns,to_ns,policy_revision)
 VALUES(system.new_id(),$1,$2,$3,$4,$5::text::uuid,'trades',$6,$7,$8) RETURNING to_jsonb(j)::text",&[&key,&hash,&kind,&feed,&listing,&from,&until,&rev])?;
    tx.commit()?;
    parse(r.try_get(0)?)
}

fn mutate(
    db: &mut Client,
    method: &str,
    path: &[&str],
    tag: Option<&str>,
    v: Value,
) -> Result<Value> {
    let (resource, identifier) = if method == "PATCH" {
        let (i, r) = path.split_last().context("missing")?;
        (r, Some(*i))
    } else {
        (path, None)
    };
    let (src, _) = table(resource).context("missing")?;
    let fields = match src {
        "catalog.providers" => vec![
            "code",
            "name",
            "description",
            "provider_type",
            "website",
            "enabled",
        ],
        "catalog.exchanges" => vec![
            "code",
            "name",
            "description",
            "mic",
            "country_code",
            "timezone",
            "website",
            "active",
        ],
        "catalog.assets" => vec![
            "code",
            "name",
            "description",
            "kind_id",
            "sub_kind_id",
            "asset_class_id",
            "ranking_id",
            "iso_code",
            "active",
        ],
        "catalog.instruments" => vec![
            "symbol",
            "name",
            "description",
            "short_name",
            "asset_class_id",
            "instrument_type_id",
            "issuer_id",
            "base_asset_id",
            "quote_asset_id",
            "currency_id",
            "country_code",
            "is_tradable",
            "value_unit",
            "inception_date",
            "termination_date",
            "status",
            "details",
            "derivative_details",
        ],
        _ => bail!("missing"),
    };
    allowed(&v, &fields)?;
    let mut tx = db.transaction()?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(9485361)")?;
    let result = if let Some(id) = identifier {
        let expected = tag
            .context("required")?
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .context("invalid")?
            .parse::<i64>()
            .map_err(|_| anyhow::anyhow!("invalid"))?;
        let current = tx
            .query_opt(
                &format!("SELECT revision FROM {src} WHERE id::text=$1 FOR UPDATE"),
                &[&id],
            )?
            .context("missing")?
            .get::<_, i64>(0);
        ensure!(expected == current, "precondition");
        let keys = fields
            .iter()
            .copied()
            .filter(|k| v.get(k).is_some())
            .collect::<Vec<_>>();
        if src == "catalog.instruments" {
            allowed(&v, &["name", "description", "short_name"])?;
            tx.execute("INSERT INTO catalog.instrument_overrides AS o(instrument_id,name,description,short_name) SELECT $1::text::uuid,x->>'name',x->>'description',x->>'short_name' FROM (SELECT $2::text::jsonb x) j
 ON CONFLICT(instrument_id) DO UPDATE SET name=CASE WHEN $2::text::jsonb?'name' THEN excluded.name ELSE o.name END,description=CASE WHEN $2::text::jsonb?'description' THEN excluded.description ELSE o.description END,short_name=CASE WHEN $2::text::jsonb?'short_name' THEN excluded.short_name ELSE o.short_name END,updated_at=now()",&[&id,&v.to_string()])?;
            tx.query_one("UPDATE catalog.instruments AS t SET revision=revision+1,updated_at=now() WHERE id::text=$1 RETURNING to_jsonb(t)::text",&[&id])?
        } else {
            ensure!(!keys.contains(&"code"), "invalid");
            let changes = keys
                .iter()
                .map(|k| format!("{k}=x.{k}"))
                .collect::<Vec<_>>()
                .join(",");
            tx.query_one(&format!("UPDATE {src} t SET {changes},revision=t.revision+1 FROM jsonb_populate_record(NULL::{src},$2::text::jsonb) x WHERE t.id::text=$1 RETURNING to_jsonb(t)::text"),&[&id,&v.to_string()])?
        }
    } else {
        let mut keys = fields
            .iter()
            .copied()
            .filter(|k| v.get(k).is_some() && !k.ends_with("details"))
            .collect::<Vec<_>>();
        let mut input = v.clone();
        if matches!(src, "catalog.assets" | "catalog.instruments") {
            keys.push("id");
            input["id"] = json!(Uuid::now_v7().to_string());
        }
        let fields = keys.join(",");
        let row=tx.query_one(&format!("INSERT INTO {src} AS t({fields}) SELECT {fields} FROM jsonb_populate_record(NULL::{src},$1::text::jsonb) RETURNING to_jsonb(t)::text"),&[&input.to_string()])?;
        if src == "catalog.instruments" {
            let code: String = tx
                .query_one(
                    "SELECT code FROM catalog.instrument_types WHERE id::int=$1",
                    &[&i32::try_from(
                        v["instrument_type_id"].as_i64().context("invalid")?,
                    )?],
                )?
                .get(0);
            for field in ["derivative_details", "details"] {
                if let Some(details) = v.get(field) {
                    let table = if field == "derivative_details" {
                        "derivative_details"
                    } else {
                        match code.as_str() {
                            "OPTION" => "option_details",
                            "ETF" | "MUTUAL_FUND" => "fund_details",
                            "BOND" | "TREASURY_BILL" => "bond_details",
                            "INDEX" => "index_details",
                            "REFERENCE_RATE" | "YIELD" | "ECONOMIC_INDICATOR" | "INTEREST_RATE" => {
                                "economic_details"
                            }
                            _ => bail!("invalid"),
                        }
                    };
                    let mut d = details.clone();
                    ensure!(d.is_object() && d.get("instrument_id").is_none(), "invalid");
                    let known:bool=tx.query_one("SELECT NOT EXISTS(SELECT FROM jsonb_object_keys($1::text::jsonb) k WHERE NOT EXISTS(SELECT FROM pg_attribute WHERE attrelid=('catalog.'||$2::text)::regclass AND attname=k AND attnum>0 AND NOT attisdropped))",&[&d.to_string(),&table])?.try_get(0)?;
                    ensure!(known, "invalid");
                    d["instrument_id"] = input["id"].clone();
                    tx.execute(&format!("INSERT INTO catalog.{table} SELECT * FROM jsonb_populate_record(NULL::catalog.{table},$1::text::jsonb)"),&[&d.to_string()])?;
                }
            }
        }
        row
    };
    if let Some(id) = identifier
        && src == "catalog.instruments"
    {
        tx.execute("DELETE FROM catalog.instrument_search s WHERE instrument_id=$1::text::uuid OR EXISTS(SELECT FROM catalog.derivative_details d WHERE d.underlying_instrument_id=$1::text::uuid AND d.instrument_id=s.instrument_id)",&[&id])?;
        tx.execute("INSERT INTO catalog.instrument_search SELECT * FROM catalog.search_source s WHERE instrument_id=$1::text::uuid OR EXISTS(SELECT FROM catalog.derivative_details d WHERE d.underlying_instrument_id=$1::text::uuid AND d.instrument_id=s.instrument_id)",&[&id])?;
    }
    if let Some(id) = identifier
        && src == "catalog.providers"
        && v.get("enabled").is_some()
    {
        tx.execute("UPDATE catalog.instrument_search s SET is_active=q.is_active,updated_at=now() FROM catalog.search_source q WHERE s.listing_id=q.listing_id AND s.provider_id::text=$1",&[&id])?;
    }
    tx.execute("UPDATE control SET search_revision=search_revision+1", &[])?;
    tx.commit()?;
    parse(result.try_get(0)?)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Rank {
    as_of_utc: String,
    source: String,
    rank: i32,
    asset_id: String,
}

pub fn selection(db: &mut Client, v: Value, apply: bool) -> Result<Value> {
    allowed(
        &v,
        &[
            "expected_revision",
            "csv",
            "preview_id",
            "exclude_liquid_staking",
        ],
    )?;
    let csv = v["csv"].as_str().context("invalid")?;
    ensure!(csv.len() <= 1048576, "limit");
    let mut rows = csv::Reader::from_reader(csv.as_bytes())
        .deserialize::<Rank>()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| anyhow::anyhow!("invalid"))?;
    rows.sort_by(|a, b| (a.rank, &a.asset_id).cmp(&(b.rank, &b.asset_id)));
    let first = rows.first().context("invalid")?;
    let stamp = timestamp(&json!(first.as_of_utc))?.context("invalid")?;
    let now = chrono::Utc::now()
        .timestamp_nanos_opt()
        .context("invalid")?;
    ensure!(
        first.as_of_utc.ends_with('Z')
            && (0..=86400000000000).contains(&(i128::from(now) - i128::from(stamp)))
            && !first.source.is_empty()
            && rows.iter().all(|r| r.rank > 0
                && !r.asset_id.is_empty()
                && r.source == first.source
                && r.as_of_utc == first.as_of_utc),
        "invalid"
    );
    let mut excluded = vec!["stablecoin", "wrapped", "leveraged"];
    if v["exclude_liquid_staking"] == true {
        excluded.push("liquid_staking");
    }
    let mut tx = db.transaction()?;
    tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
    let rev: i64 = tx
        .query_one("SELECT revision FROM control FOR UPDATE", &[])?
        .get(0);
    ensure!(Some(rev) == v["expected_revision"].as_i64(), "conflict");
    let keys = rows.iter().map(|r| r.asset_id.as_str()).collect::<Vec<_>>();
    let mut candidates = BTreeMap::new();
    for r in tx.query("SELECT a.ranking_id,a.id::text,k.code,s.code,array_remove(array_agg(l.id::text ORDER BY l.id),NULL)
 FROM catalog.assets a JOIN catalog.asset_kinds k ON k.id=a.kind_id LEFT JOIN catalog.asset_sub_kinds s ON s.id=a.sub_kind_id
 LEFT JOIN public.instruments i ON i.base=a.kraken_key AND i.market='spot' AND i.quote='USD' AND i.status='online' AND i.registration!='conflict'
 LEFT JOIN catalog.instrument_listings l ON l.id=i.id::uuid AND l.feed_id=1 AND l.supports_history
 WHERE a.active AND a.ranking_id=ANY($1) GROUP BY a.id,k.code,s.code",&[&keys])?{
 candidates.insert(r.get::<_,String>(0),(r.get::<_,String>(1),r.get::<_,String>(2),r.get::<_,Option<String>>(3),r.get::<_,Vec<String>>(4)));
 }
    let mut seen = std::collections::BTreeSet::new();
    let mut ids = Vec::new();
    let mut items = Vec::new();
    for r in &rows {
        let mut asset = None;
        let mut listing = None;
        let mut selected = false;
        let reason = if let Some((id, k, s, pairs)) = candidates.get(&r.asset_id) {
            asset = Some(id);
            if !seen.insert(id) {
                "duplicate"
            } else if k != "crypto" || s.as_deref().is_some_and(|x| excluded.contains(&x)) {
                "excluded"
            } else if pairs.len() != 1 {
                "missing_or_ambiguous"
            } else if ids.len() == 10 {
                "outside_top"
            } else {
                listing = pairs.first();
                ids.push(pairs[0].clone());
                selected = true;
                if s.is_none() {
                    "unspecified_sub_kind"
                } else {
                    "selected"
                }
            }
        } else {
            "unknown"
        };
        items.push(json!({"position":r.rank,"external_asset_id":r.asset_id,"asset_id":asset,"listing_id":listing,"selected":selected,"reason":reason}));
    }
    let mut changes = vec![];
    let mut blocked = ids.len() != 10;
    for row in tx.query("SELECT p.id,p.manual FROM instrument_policy p JOIN instruments i USING(id) WHERE i.market='spot' AND i.quote='USD' AND (live_enabled IS DISTINCT FROM (id=ANY($1)) OR sync_enabled IS DISTINCT FROM (id=ANY($1))) ORDER BY p.id LIMIT 101",&[&ids])?{
 let id:String=row.get(0);let manual:bool=row.get(1);blocked|=manual;
 changes.push(json!({"id":id,"enable":ids.contains(&id),"manual":manual}));
 }
    ensure!(changes.len() <= 100, "limit");
    let preview = digest(&json!([rev, csv, items, changes, excluded]).to_string());
    let mut next = rev;
    if apply {
        ensure!(
            !blocked && v["preview_id"].as_str().is_none_or(|x| x == preview),
            "conflict"
        );
        let ranking = rows
            .iter()
            .map(|r| format!("{}:{}", r.rank, r.asset_id))
            .collect::<Vec<_>>();
        if !changes.is_empty()||tx.query_opt("SELECT 1 FROM selection_versions WHERE revision=$1 AND source=$2 AND as_of=$3::text::timestamptz AND ranking=$4 AND excluded_sub_kinds=$5",&[&rev,&first.source,&first.as_of_utc,&ranking,&excluded])?.is_none(){
 next=rev.checked_add(1).context("conflict")?;
 tx.execute("UPDATE instrument_policy p SET live_enabled=(p.id=ANY($1)),sync_enabled=(p.id=ANY($1)),source='market_cap',revision=$2,updated_at=now() FROM instruments i WHERE p.id=i.id AND i.market='spot' AND i.quote='USD' AND NOT manual AND (live_enabled IS DISTINCT FROM (p.id=ANY($1)) OR sync_enabled IS DISTINCT FROM (p.id=ANY($1)))",&[&ids,&next])?;
 tx.execute("INSERT INTO selection_versions(revision,source,as_of,method,ranking,excluded_sub_kinds) VALUES($1,$2,$3::text::timestamptz,'market_cap',$4,$5)",&[&next,&first.source,&first.as_of_utc,&ranking,&excluded])?;
 tx.execute("INSERT INTO collection.selection_items SELECT (SELECT id FROM selection_versions WHERE revision=$1),n::int,(r->>'position')::int,r->>'external_asset_id',(r->>'asset_id')::uuid,(r->>'listing_id')::uuid,(r->>'selected')::boolean,r->>'reason' FROM jsonb_array_elements($2::text::jsonb) WITH ORDINALITY AS t(r,n)",&[&next,&json!(items).to_string()])?;
 tx.execute("UPDATE control SET revision=$1,search_revision=search_revision+1",&[&next])?;
 tx.commit()?;
 }
    }
    Ok(
        json!({"preview_id":preview,"revision":next,"blocked":blocked,"changes":changes,"items":items,"spot_live_unavailable":true}),
    )
}

/// Build a shadow generation and swap its rows under MVCC. Concurrent readers
/// retain the previous generation. A failed batch rolls back the entire rebuild.
pub fn rebuild(db: &mut Client, feed: i32) -> Result<i64> {
    let mut tx = db.transaction()?;
    tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SET LOCAL statement_timeout='5min'; SELECT pg_advisory_xact_lock(9485361); CREATE TEMP TABLE shadow (LIKE catalog.instrument_search) ON COMMIT DROP")?;
    ensure!(
        tx.query_opt("SELECT id FROM catalog.feeds WHERE id=$1", &[&feed])?
            .is_some(),
        "missing"
    );
    let mut last = Uuid::nil().to_string();
    loop {
        let row=tx.query_one("WITH page AS (INSERT INTO shadow SELECT * FROM catalog.search_source WHERE feed_id=$1 AND listing_id>$2::text::uuid ORDER BY listing_id LIMIT 4096 RETURNING listing_id) SELECT max(listing_id::text) FROM page",&[&feed,&last])?;
        let Some(id) = row.try_get::<_, Option<String>>(0)? else {
            break;
        };
        last = id;
    }
    tx.execute(
        "DELETE FROM catalog.instrument_search WHERE feed_id=$1",
        &[&feed],
    )?;
    tx.batch_execute("INSERT INTO catalog.instrument_search SELECT * FROM shadow")?;
    let revision = tx
        .query_one(
            "UPDATE control SET search_revision=search_revision+1 RETURNING search_revision",
            &[],
        )?
        .try_get(0)?;
    tx.commit()?;
    Ok(revision)
}
