use super::*;
use market_storage::engine::candles::{Coverage, Scan, normalize};
use market_types::{CandleSource, Interval, Settings};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
#[derive(Default)]
pub(super) struct Jobs {
    next: AtomicU64,
    items: Mutex<BTreeMap<u64, Value>>,
}
fn interval(s: &str) -> Result<Interval, Failure> {
    Interval::parse(s).ok_or_else(|| Failure::invalid("INVALID_INTERVAL"))
}
pub(super) fn failure(code: &str) -> Failure {
    let status = match code {
        "REVISION_CONFLICT" | "SOURCE_DISABLED" | "INCOMPLETE_DATA" | "TRADE_ID_CONFLICT" => {
            StatusCode::CONFLICT
        }
        "PRECONDITION_FAILED" => StatusCode::PRECONDITION_FAILED,
        "INVALID_INTERVAL" | "INVALID_REQUEST" | "INVALID_TIME_RANGE" => StatusCode::BAD_REQUEST,
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    };
    Failure::new(status, code, "Candle request failed validation")
}
pub(super) fn etag(mut r: Response, n: u64) -> Result<Response, Failure> {
    r.headers_mut().insert(
        header::ETAG,
        format!("\"{n}\"")
            .parse()
            .map_err(|_| Failure::unavailable())?,
    );
    Ok(r)
}
pub(super) fn detail(s: &AppState, g: Arc<Guard>, uuid: &str) -> Result<Response, Failure> {
    let uid = id(uuid)?;
    let m = s.engine.instrument_metadata(uid)?;
    let c = s.engine.candle_settings(uid)?;
    etag(
        encoded(
            s,
            g,
            StatusCode::OK,
            &json!({"uuid":uuid,"price_scale":m.price_scale.get(),"quantity_scale":m.quantity_scale.get(),"candles":c}),
        )?,
        c.revision,
    )
}
pub(super) fn registration(
    s: &AppState,
    body: &[u8],
) -> Result<(RegisterInstrument, Option<Settings>), Failure> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        uuid: String,
        listing_id: Option<String>,
        price_scale: u8,
        quantity_scale: u8,
        candles: Option<Settings>,
    }
    let x: Input = json_body(body)?;
    if let Some(listing) = &x.listing_id {
        if listing != &x.uuid {
            return Err(Failure::invalid("INVALID_UUID"));
        }
        s.metadata
            .as_ref()
            .ok_or_else(Failure::unavailable)?
            .validate_listing(listing, x.price_scale, x.quantity_scale)?;
    }
    let cfg = x
        .candles
        .map(|v| normalize(v, s.config.datasets.candles.max_intervals_per_instrument))
        .transpose()?;
    Ok((
        RegisterInstrument {
            uuid: x.uuid,
            price_scale: x.price_scale,
            quantity_scale: x.quantity_scale,
        },
        cfg,
    ))
}
pub(super) fn route(
    s: &Arc<AppState>,
    g: Arc<Guard>,
    method: &str,
    path: &str,
    raw: Option<&str>,
    body: &[u8],
    tag: Option<&str>,
) -> Result<Response, Failure> {
    let pieces = path
        .trim_start_matches("/api/v1/")
        .split('/')
        .collect::<Vec<_>>();
    let mut args = BTreeMap::new();
    for (k, v) in serde_urlencoded::from_str::<Vec<(String, String)>>(raw.unwrap_or(""))
        .map_err(|_| Failure::invalid("INVALID_REQUEST"))?
    {
        if method != "GET" || args.insert(k, v).is_some() {
            return Err(Failure::invalid("INVALID_REQUEST"));
        }
    }
    let arg = |k: &str| args.get(k).map(String::as_str);
    let ok = |v: Value| encoded(s, g.clone(), StatusCode::OK, &v);
    match (method, pieces.as_slice()) {
        ("PUT", ["instruments", uuid, "candles"]) => {
            let tag = tag.ok_or_else(|| {
                Failure::new(
                    StatusCode::PRECONDITION_REQUIRED,
                    "PRECONDITION_REQUIRED",
                    "If-Match required",
                )
            })?;
            let rev = tag
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| failure("PRECONDITION_FAILED"))?;
            let cfg = if let Some(control) = &s.metadata {
                control.configure(s, id(uuid)?, rev, json_body(body)?)?
            } else {
                s.engine
                    .configure_candles(id(uuid)?, rev, json_body(body)?)?
            };
            etag(ok(json!(cfg))?, cfg.revision)
        }
        ("POST", ["candles"]) => {
            let input: CandleBatch = json_body(body)?;
            let d = interval(&input.interval)?;
            if input.candles.len() > s.config.server.max_batch_rows as usize {
                return Err(Failure::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "BATCH_TOO_LARGE",
                    "Too many candles",
                ));
            }
            let rows = input
                .candles
                .into_iter()
                .enumerate()
                .map(|(i, c)| {
                    c.candle(d).map_err(|code| {
                        Failure::new(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            code,
                            &format!("candles[{i}] invalid OHLC, time or breakdown"),
                        )
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let _access = metadata::access(s, id(&input.instrument_id)?, true)?;
            let r = s.engine.import_candles(id(&input.instrument_id)?, rows)?;
            ok(
                json!({"inserted":r.inserted,"updated":r.updated,"unchanged":r.unchanged,"durability":"buffered"}),
            )
        }
        ("PUT", ["storage", "trades", uuid, "coverage"]) => {
            let _access = metadata::access(s, id(uuid)?, true)?;
            let e: DeclareCoverage = json_body(body)?;
            s.engine.declare_coverage(
                id(uuid)?,
                Coverage {
                    from: e.from.0,
                    to: e.to.0,
                    status: e.status,
                    evidence_id: e.evidence_id,
                    input_revision: e.input_revision.0,
                },
            )?;
            ok(json!({"status":"accepted"}))
        }
        ("POST", ["candles", uuid, "rebuild"]) => {
            let uid = id(uuid)?;
            s.engine.instrument_metadata(uid)?;
            let _access = metadata::access(s, uid, true)?;
            let req: Rebuild = json_body(body)?;
            let d = interval(&req.interval)?;
            if req.from.0 >= req.to.0
                || [req.from.0, req.to.0]
                    .iter()
                    .any(|&a| d.window(a).is_none_or(|x| x.0 != a))
            {
                return Err(failure("MISALIGNED_WINDOW"));
            }
            let mut jobs = s.jobs.items.lock().map_err(|_| Failure::unavailable())?;
            let cap = s.config.datasets.candles.max_pending_rebuilds;
            if jobs.len() >= cap {
                let old = jobs
                    .iter()
                    .find(|(_, v)| v["status"] != "queued" && v["status"] != "running")
                    .map(|(k, _)| *k)
                    .ok_or_else(Failure::limit)?;
                jobs.remove(&old);
            }
            let job = s.jobs.next.fetch_add(1, Ordering::Relaxed);
            jobs.insert(job, json!({"status":"queued"}));
            drop(jobs);
            let worker = s.clone();
            tokio::spawn(async move {
                let Ok(permit) = worker.rebuild.clone().acquire_owned().await else {
                    return;
                };
                let owner = worker.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    if let Ok(mut j) = owner.jobs.items.lock() {
                        j.insert(job, json!({"status":"running"}));
                    }
                    owner
                        .engine
                        .rebuild_candles(uid, d, req.from.0, req.to.0, req.dry_run)
                })
                .await;
                let status = match result {
                    Ok(Ok(r)) => json!({
                        "status":if r.skipped.is_empty(){"completed"}else{"partial"},
                        "changed":r.changed,"skipped":r.skipped,"dry_run":r.dry_run
                    }),
                    Ok(Err(e)) => json!({"status":"failed","error":Failure::from(e).body}),
                    Err(_) => json!({"status":"failed","error":Failure::unavailable().body}),
                };
                if let Ok(mut j) = worker.jobs.items.lock() {
                    j.insert(job, status);
                }
            });
            encoded(
                s,
                g,
                StatusCode::ACCEPTED,
                &json!({"job_id":job.to_string()}),
            )
        }
        ("GET", ["candles", "jobs", job]) => {
            let n = job
                .parse()
                .map_err(|_| Failure::invalid("INVALID_REQUEST"))?;
            let v = s
                .jobs
                .items
                .lock()
                .map_err(|_| Failure::unavailable())?
                .get(&n)
                .cloned()
                .ok_or_else(|| {
                    Failure::new(StatusCode::NOT_FOUND, "JOB_NOT_FOUND", "Unknown job")
                })?;
            ok(v)
        }
        ("GET", ["candles", uuid]) | ("GET", ["storage", "candles", uuid, ..]) => {
            let uid = id(uuid)?;
            let inspect = pieces[0] == "storage";
            for k in args.keys() {
                if !matches!(
                    k.as_str(),
                    "interval" | "from" | "to" | "source" | "limit" | "cursor"
                ) && !(if inspect {
                    matches!(
                        k.as_str(),
                        "state" | "partition" | "compressed" | "compression_state"
                    )
                } else {
                    matches!(k.as_str(), "strict" | "include_open" | "columns")
                }) {
                    return Err(Failure::invalid("INVALID_REQUEST"));
                }
            }
            let d = interval(arg("interval").unwrap_or(""))?;
            let source = match arg("source").unwrap_or("effective") {
                "direct" => Some(CandleSource::Direct),
                "derived" => Some(CandleSource::Derived),
                "effective" if !inspect => None,
                _ => return Err(Failure::invalid("INVALID_FILTER")),
            };
            let from = arg("from")
                .map(integer)
                .transpose()?
                .or(inspect.then_some(i64::MIN))
                .ok_or_else(|| Failure::invalid("INVALID_TIME_RANGE"))?;
            let to = arg("to")
                .map(integer)
                .transpose()?
                .or(inspect.then_some(i64::MAX))
                .ok_or_else(|| Failure::invalid("INVALID_TIME_RANGE"))?;
            if from >= to {
                return Err(Failure::invalid("INVALID_TIME_RANGE"));
            }
            let cap = if inspect {
                s.config.server.max_inspection_items
            } else {
                s.config.server.max_query_rows
            } as usize;
            let limit = arg("limit")
                .map_or(
                    Some((s.config.server.default_query_rows as usize).min(cap)),
                    |v| v.parse::<usize>().ok(),
                )
                .filter(|n| *n > 0 && *n <= cap)
                .ok_or_else(|| Failure::invalid("INVALID_LIMIT"))?;
            let flag = |name: &str, default: bool| {
                arg(name)
                    .map(str::parse::<bool>)
                    .transpose()
                    .map(|v| v.unwrap_or(default))
                    .map_err(|_| Failure::invalid("INVALID_FILTER"))
            };
            let binding = format!(
                "{path}{:?}",
                args.iter()
                    .filter(|(k, _)| k.as_str() != "cursor")
                    .collect::<Vec<_>>()
            );
            let cursor = arg("cursor");
            if inspect {
                let stats = s.engine.candle_stats(uid, Some(d), source)?;
                let rev = fingerprint(s, &s.engine.inspection_snapshot()?);
                let offset = offset_cursor(s, &binding, rev, cursor)?;
                let mut items = vec![];
                for seg in &stats.segments {
                    if seg.min_start_ts >= to
                        || seg.max_start_ts < from
                        || arg("partition").is_some_and(|p| p != seg.partition)
                        || arg("compressed").is_some()
                            && flag("compressed", false)? != seg.compressed
                        || arg("state").is_some_and(|v| v != "sealed")
                        || arg("compression_state").is_some_and(|v| {
                            v != if seg.compressed {
                                "compressed"
                            } else {
                                "uncompressed"
                            }
                        })
                    {
                        continue;
                    }
                    match &pieces[3..]{
 ["partitions"]=>items.push(json!({"id":seg.partition,"segment_count":1,"committed_rows":seg.committed_rows.to_string()})),
 ["segments"]=>items.push(json!(seg)),
 ["partitions",part,"segments",key] if *part==seg.partition&&*key==seg.id=>return ok(json!(seg)),
 _=>()
 }
                }
                return match &pieces[3..] {
                    ["stats"] => {
                        let mut v = json!(stats);
                        v["segments"] = json!(stats.segments.len());
                        ok(v)
                    }
                    ["segments"] | ["partitions"] => {
                        let next = (items.len() > offset.saturating_add(limit))
                            .then(|| page_cursor(s, &binding, rev, offset + limit));
                        ok(
                            json!({"items":items.into_iter().skip(offset).take(limit).collect::<Vec<_>>(),"next_cursor":next}),
                        )
                    }
                    _ => Err(Failure::new(
                        StatusCode::NOT_FOUND,
                        "SEGMENT_NOT_FOUND",
                        "Segment not found",
                    )),
                };
            }
            let columns = arg("columns").map(|x| x.split(',').collect::<BTreeSet<_>>());
            if columns.as_ref().is_some_and(|set| {
                set.iter().any(|v| {
                    !matches!(
                        *v,
                        "open"
                            | "close"
                            | "high"
                            | "low"
                            | "volume"
                            | "trade_count"
                            | "buy_volume"
                            | "sell_volume"
                            | "unknown_volume"
                            | "delta_volume"
                            | "buy_count"
                            | "sell_count"
                            | "unknown_count"
                            | "by_type"
                            | "state"
                            | "revision"
                            | "start_ts"
                            | "end_ts"
                            | "source"
                            | "coverage"
                            | "stale"
                            | "interval"
                            | "reason"
                    )
                })
            }) {
                return Err(Failure::invalid("INVALID_COLUMNS"));
            }
            let revision = cursor
                .map(|c| {
                    c.get(..16)
                        .and_then(|p| u64::from_str_radix(p, 16).ok())
                        .ok_or_else(|| Failure::invalid("INVALID_CURSOR"))
                })
                .transpose()?;
            let after = revision
                .map(|r| offset_cursor(s, &binding, r, cursor).map(|n| n as i64))
                .transpose()?;
            let page = s.engine.scan_candles(
                uid,
                Scan {
                    interval: d,
                    source,
                    from,
                    to,
                    after,
                    revision,
                    limit: limit.min((s.config.server.max_response_bytes as usize / 8192).max(1)),
                    strict: flag("strict", false)?,
                    include_open: flag("include_open", true)?,
                },
            )?;
            let next = if page.more {
                page.rows
                    .last()
                    .map(|v| page_cursor(s, &binding, page.revision, v.start as usize))
            } else {
                None
            };
            let items = page
                .rows
                .iter()
                .map(|c| {
                    let mut v = candle_json(c);
                    if let Some(cols) = &columns
                        && let Some(o) = v.as_object_mut()
                    {
                        o.retain(|k, _| {
                            matches!(
                                k.as_str(),
                                "start_ts"
                                    | "end_ts"
                                    | "interval"
                                    | "source"
                                    | "state"
                                    | "revision"
                                    | "coverage"
                                    | "stale"
                                    | "reason"
                            ) || cols.contains(k.as_str())
                        });
                    }
                    v
                })
                .collect::<Vec<_>>();
            ok(
                json!({"instrument_id":uuid,"interval":d.name(),"items":items,"next_cursor":next,"warnings":if page.incomplete{vec!["INCOMPLETE_DATA"]}else{vec![]}}),
            )
        }
        _ => Err(Failure::invalid("INVALID_REQUEST")),
    }
}
