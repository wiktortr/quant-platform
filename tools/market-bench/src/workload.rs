use crate::{
    Error, Options,
    generator::{Generator, VERSION},
    latency::Latencies,
};
use market_data_server::Config;
use market_storage::{
    EngineConfig, StorageEngine,
    query::{Column, ProjectedTrade, Projection, Query},
};
use market_types::{InstrumentMetadata, Trade};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
const DEFAULTS: &str = include_str!("../../../configs/default.toml");
pub fn configure(options: &Options, root: &Path) -> Result<(Config, String), Error> {
    let root = root.to_str().ok_or("non-UTF8 benchmark root")?;
    let buffer_rows = (options.batch as u64).max(8192);
    let buffer_mb = if options.batch > 8192 { 32 } else { 4 };
    let overrides = format!(
        r#"
[storage]
data_dir={root}
memory_budget_mb={memory}
maintenance_memory_reserve_mb={maintenance}
max_active_buffers=16
read_mode="{read}"
sync_on_flush={sync}
[datasets.trades.partitioning]
interval="{partition}s"
[datasets.trades.buffer]
max_rows={buffer_rows}
max_size_mb={buffer_mb}
flush_interval="60s"
[datasets.trades.segment]
max_rows={segment_rows}
block_rows={block_rows}
[datasets.trades.compression]
enabled=false
level={level}
delay="0s"
check_interval="20ms"
workers=1
[datasets.trades.retention]
enabled=false
[maintenance]
max_pending_tasks=8
cleanup_interval="200ms"
[server]
max_concurrent_requests=4
max_concurrent_queries=2
max_query_rows=100000
default_query_rows=1000
max_inspection_items=1000
"#,
        root = serde_json::to_string(root)?,
        memory = options.memory_mb,
        maintenance = options.maintenance_mb,
        read = options.read_mode,
        sync = options.sync_on_flush,
        partition = options.partition_seconds,
        segment_rows = options.segment_rows,
        block_rows = options.block_rows,
        level = options.compression_level.max(1)
    );
    Ok((Config::from_toml(&overrides, [])?, overrides))
}
fn engine(config: &Config) -> Result<StorageEngine, Error> {
    Ok(StorageEngine::open_with_maintenance(
        EngineConfig {
            storage: config.storage.clone(),
            trades: config.datasets.trades.clone(),
            max_batch_rows: 100_000,
            queue_capacity: 8,
        },
        config.maintenance.clone(),
    )?)
}
fn generator(options: &Options) -> Generator {
    Generator {
        seed: options.seed,
        instruments: options.instruments,
        order: options.ordering,
    }
}
fn projected(g: Generator, index: u64, kind: &str) -> Result<ProjectedTrade, Error> {
    let t = g.trade(index)?;
    Ok(ProjectedTrade {
        execution: Default::default(),
        exchange_ts: (kind != "price").then_some(t.exchange_ts().0),
        receive_ts: (kind == "all").then_some(t.receive_ts().0),
        price: Some(t.price().0),
        quantity: (kind == "all").then_some(t.quantity().0),
        side: (kind == "all").then_some(t.side()),
        trade_id: (kind == "all").then(|| t.trade_id().to_owned()),
    })
}
fn projection(kind: &str) -> Result<Projection, Error> {
    Ok(match kind {
        "price" => Projection::new(&[Column::Price])?,
        "ts-price" => Projection::new(&[Column::ExchangeTs, Column::Price])?,
        "all" => Projection::ALL,
        _ => return Err("invalid projection".into()),
    })
}
struct Reference {
    indices: Vec<(i64, u64)>,
    from: i64,
    to: i64,
}
impl Reference {
    fn new(options: &Options, g: Generator) -> Result<Self, Error> {
        let count = usize::try_from(options.rows)?;
        let mut indices = Vec::new();
        indices.try_reserve_exact(count)?;
        for i in 0..options.rows {
            if g.instrument(i) == 0 {
                indices.push((g.timestamp(i)?, i));
            }
        }
        indices.sort_unstable();
        let min = indices.first().ok_or("primary instrument is empty")?.0;
        let max = indices
            .last()
            .ok_or("primary instrument is empty")?
            .0
            .checked_add(1)
            .ok_or("range overflow")?;
        let width = (i128::from(max) - i128::from(min)) * i128::from(options.range_percent) / 100;
        let width = width.max(1);
        let from = i64::try_from((i128::from(min) + i128::from(max) - width) / 2)?;
        let to = i64::try_from(i128::from(from) + width)?;
        indices.retain(|(ts, _)| *ts >= from && *ts < to);
        Ok(Self { indices, from, to })
    }
    fn query(&self, options: &Options) -> Result<Query, Error> {
        Ok(Query {
            from: self.from,
            to: self.to,
            columns: projection(&options.projection)?,
            limit: options.query_rows.min(options.page_rows),
            max_bytes: 16 * 1_048_576,
            cursor: None,
        })
    }
    fn check(
        &self,
        g: Generator,
        kind: &str,
        start: usize,
        rows: &[ProjectedTrade],
    ) -> Result<(), Error> {
        let end = start.checked_add(rows.len()).ok_or("row count overflow")?;
        let expected = self
            .indices
            .get(start..end)
            .ok_or("query returned extra rows")?;
        for (row, (_, i)) in rows.iter().zip(expected) {
            if *row != projected(g, *i, kind)? {
                return Err(
                    format!("query differs from stable naive reference at input row {i}").into(),
                );
            }
        }
        Ok(())
    }
}
fn progress(phase: &str) {
    eprintln!("MDSE_PHASE {phase}");
}
fn read(
    engine: &StorageEngine,
    metadata: InstrumentMetadata,
    options: &Options,
    g: Generator,
    reference: &Reference,
    label: &str,
) -> Result<Value, Error> {
    progress(label);
    let base = reference.query(options)?;
    let warm = engine.scan_trades(metadata.uuid, base.clone())?;
    reference.check(g, &options.projection, 0, &warm.rows)?;
    drop(warm);
    let mut whole = Latencies::default();
    let mut pages = Latencies::default();
    let mut total = 0u64;
    let mut read_blocks = 0u64;
    let mut pruned = 0u64;
    let mut mapped = 0u64;
    let mut segments = 0u64;
    let target = options.query_rows.min(reference.indices.len());
    let mut actual = 0;
    for _ in 0..options.repeats {
        let mut query = base.clone();
        let mut count = 0usize;
        let mut elapsed = Duration::ZERO;
        loop {
            let start = Instant::now();
            let page = engine.scan_trades(metadata.uuid, query.clone())?;
            let duration = start.elapsed();
            pages.observe(duration);
            elapsed = elapsed.checked_add(duration).ok_or("duration overflow")?;
            reference.check(g, &options.projection, count, &page.rows)?;
            count = count.checked_add(page.rows.len()).ok_or("row overflow")?;
            read_blocks = read_blocks
                .checked_add(page.diagnostics.blocks_read)
                .ok_or("counter overflow")?;
            pruned = pruned
                .checked_add(page.diagnostics.blocks_pruned)
                .ok_or("counter overflow")?;
            mapped = mapped
                .checked_add(page.diagnostics.mapped_opens)
                .ok_or("counter overflow")?;
            segments = segments
                .checked_add(page.diagnostics.segments_examined)
                .ok_or("counter overflow")?;
            query.cursor = page.next_cursor.clone();
            if count >= target || query.cursor.is_none() {
                break;
            }
        }
        if count < target {
            return Err("query omitted reference rows".into());
        }
        actual = count;
        total = total.checked_add(count as u64).ok_or("counter overflow")?;
        whole.observe(elapsed);
    }
    Ok(
        json!({"cache":"one untimed warm-up; OS cache retained","query":whole.json(),"page":pages.json(),"requested_rows":options.query_rows,"returned_rows_per_query":actual,"matching_rows":reference.indices.len(),"from":reference.from.to_string(),"to":reference.to.to_string(),"projection":options.projection,"page_rows":base.limit,"repeats":options.repeats,"rows_per_second":if whole.total()>0.0{Some(total as f64/whole.total())}else{None},"diagnostics":{"segments_examined":segments,"blocks_read":read_blocks,"blocks_pruned":pruned,"mapped_opens":mapped},"reference":"every returned field/row compared to independently generated stable (timestamp,input ordinal) reference; validation excluded from timed calls"}),
    )
}
fn footprint(engine: &StorageEngine) -> Result<Value, Error> {
    let view = engine.inspection_snapshot()?;
    let mut original = 0u64;
    let mut encoded = 0u64;
    let mut indexes = 0u64;
    let mut offsets = 0u64;
    let mut data = std::collections::BTreeMap::<String, (u64, u64)>::new();
    for s in &view.segments {
        offsets = offsets
            .checked_add(s.metadata.trade_id_offsets.data_bytes)
            .ok_or("size overflow")?;
        for (name, c) in &s.metadata.columns {
            let e = data.entry(name.clone()).or_default();
            e.0 = e.0.checked_add(c.original_bytes).ok_or("size overflow")?;
            e.1 = e.1.checked_add(c.data_bytes).ok_or("size overflow")?;
            original = original
                .checked_add(c.original_bytes)
                .ok_or("size overflow")?;
            encoded = encoded.checked_add(c.data_bytes).ok_or("size overflow")?;
        }
        for c in s.metadata.indexes.values() {
            indexes = indexes.checked_add(c.data_bytes).ok_or("size overflow")?;
        }
    }
    let columns=data.into_iter().map(|(name,(raw,encoded))|(name,json!({"original_bytes":raw,"encoded_bytes":encoded,"ratio":if encoded>0{Some(raw as f64/encoded as f64)}else{None}}))).collect::<serde_json::Map<_,_>>();
    let retired = view.retired.iter().try_fold(0u64, |sum, (_, n)| {
        sum.checked_add(*n).ok_or("size overflow")
    })?;
    Ok(
        json!({"committed_rows":view.segments.iter().map(|s|s.metadata.committed_rows).sum::<u64>(),"segments":view.segments.len(),"raw_columns_bytes":original,"encoded_columns_bytes":encoded,"raw_offsets_bytes":offsets,"indexes_bytes":indexes,"selected_generation_bytes":encoded.checked_add(offsets).and_then(|n|n.checked_add(indexes)).ok_or("size overflow")?,"retired_generation_bytes":retired,"columns":columns,"managed_bytes_sample":view.stats.managed_memory_bytes,"maintenance_bytes_sample":view.stats.maintenance_reserved_bytes,"scope":"file lengths for data/offsets/indexes; excludes segment.meta, CURRENT and allocation block overhead"}),
    )
}
fn ram(options: &Options) -> Result<Value, Error> {
    progress("ram_probe");
    let temporary = tempfile::tempdir()?;
    let mut o = options.clone();
    o.rows = options.query_rows.min(1000) as u64;
    o.instruments = 1;
    o.repeats = 1;
    o.range_percent = 100;
    let g = generator(&o);
    let reference = Reference::new(&o, g)?;
    let (config, _) = configure(&o, temporary.path())?;
    let engine = engine(&config)?;
    let meta = g.metadata()?[0];
    engine.register_instrument(meta)?;
    let rows = (0..o.rows)
        .map(|i| g.trade(i))
        .collect::<Result<Vec<_>, _>>()?;
    let start = Instant::now();
    engine.append_trades(meta.uuid, &rows)?;
    let accept = start.elapsed();
    let query = read(&engine, meta, &o, g, &reference, "ram_queries")?;
    let start = Instant::now();
    engine.flush()?;
    let flush = start.elapsed();
    let start = Instant::now();
    engine.seal(meta.uuid)?;
    let seal = start.elapsed();
    engine.shutdown()?;
    Ok(
        json!({"rows":o.rows,"instruments":1,"buffered_accept_seconds":accept.as_secs_f64(),"flush_seconds":flush.as_secs_f64(),"seal_sync_seconds":seal.as_secs_f64(),"sync_on_flush":o.sync_on_flush,"query":query,"note":"isolated disposable RAM probe, fits one buffer; first append/flush/seal single samples are not tail-latency estimates"}),
    )
}
fn ingest(
    engine: &StorageEngine,
    options: &Options,
    g: Generator,
    metadata: &[InstrumentMetadata],
    offset: u64,
    rows: u64,
    ts_shift: i64,
) -> Result<Value, Error> {
    let mut samples = Latencies::default();
    let mut accepted = 0u64;
    let mut logical = 0u64;
    let wall = Instant::now();
    let deadline =
        (ts_shift != 0).then(|| Instant::now() + Duration::from_secs(options.duration_seconds));
    let mut begin = 0u64;
    while begin < rows && deadline.is_none_or(|d| Instant::now() < d) {
        let n = (rows - begin).min(options.batch as u64);
        let mut groups = (0..options.instruments)
            .map(|_| Vec::<Trade>::new())
            .collect::<Vec<_>>();
        for i in begin..begin + n {
            let index = offset.checked_add(i).ok_or("index overflow")?;
            let t = g.trade(index)?;
            let row = if ts_shift == 0 {
                t
            } else {
                Trade::new(
                    market_types::Timestamp(
                        t.exchange_ts()
                            .0
                            .checked_add(ts_shift)
                            .ok_or("timestamp overflow")?,
                    ),
                    market_types::Timestamp(
                        t.receive_ts()
                            .0
                            .checked_add(ts_shift)
                            .ok_or("timestamp overflow")?,
                    ),
                    t.price(),
                    t.quantity(),
                    t.side(),
                    t.trade_id().to_owned(),
                    256,
                )?
            };
            logical = logical
                .checked_add(41 + row.trade_id().len() as u64)
                .ok_or("size overflow")?;
            groups[g.instrument(index)].push(row);
        }
        for (instrument, group) in groups.iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let start = Instant::now();
            let count = engine.append_trades(metadata[instrument].uuid, group)?;
            samples.observe(start.elapsed());
            if count != group.len() {
                return Err("incomplete accepted batch".into());
            }
            accepted = accepted.checked_add(count as u64).ok_or("row overflow")?;
        }
        begin = begin.checked_add(n).ok_or("index overflow")?;
    }
    Ok(
        json!({"accepted":accepted,"logical_bytes":logical,"wall_seconds_including_generation":wall.elapsed().as_secs_f64(),"ack":samples.json(),"ack_active_records_per_second":accepted as f64/samples.total(),"logical_mib_per_ack_second":logical as f64/1_048_576.0/samples.total(),"note":"ack timing excludes generation; includes triggered auto-flush/rotation; multiple-instrument groups can be smaller than configured batch upper bound"}),
    )
}
fn mixed(
    engine: Arc<StorageEngine>,
    options: &Options,
    g: Generator,
    metadata: &[InstrumentMetadata],
    reference: &Reference,
) -> Result<Value, Error> {
    progress("mixed");
    let running = Arc::new(AtomicBool::new(true));
    let mut page = reference.query(options)?;
    page.limit = page.limit.min(1000);
    let deadline = Instant::now() + Duration::from_secs(options.duration_seconds);
    let start = Instant::now();
    let result = std::thread::scope(|scope| -> Result<Value, Error> {
        let active = Arc::clone(&running);
        let writer = Arc::clone(&engine);
        let handle = scope.spawn(move || {
            let result = ingest(
                &writer,
                options,
                g,
                metadata,
                options.rows,
                options.max_mixed_rows,
                86_400_000_000_000,
            );
            active.store(false, Ordering::Release);
            result
        });
        let mut reads = Latencies::default();
        let mut queries = 0u64;
        while running.load(Ordering::Acquire) && Instant::now() < deadline {
            let start = Instant::now();
            let result = engine.scan_trades(metadata[0].uuid, page.clone())?;
            reads.observe(start.elapsed());
            reference.check(g, &options.projection, 0, &result.rows)?;
            queries = queries.checked_add(1).ok_or("counter overflow")?;
        }
        let write = handle.join().map_err(|_| "benchmark writer panicked")??;
        Ok(
            json!({"write":write,"read":reads.json(),"queries_started_during_writer_activity":queries,"note":"bounded tail writes use +1 day, so read range has a stable independent reference; writer cap can end overlap before duration target"}),
        )
    })?;
    let mut object = result;
    object["wall_seconds"] = json!(start.elapsed().as_secs_f64());
    object["compression_pending_at_end"] = json!(engine.stats()?.compression_pending);
    object["compression_completed_at_end"] = json!(engine.stats()?.compression_completed);
    Ok(object)
}
pub fn run(options: &Options, root: &Path) -> Result<Value, Error> {
    options.validate()?;
    if root.exists() && std::fs::read_dir(root)?.next().is_some() {
        return Err("benchmark requires an empty data root".into());
    }
    if options.mode == "rest" {
        return rest(options, root);
    }
    let g = generator(options);
    let metadata = g.metadata()?;
    let reference = Reference::new(options, g)?;
    let (config, overrides) = configure(options, root)?;
    let mut result = json!({"schema_version":1,"status":"ok","generator_version":VERSION,"options":options,"configuration":{"defaults_toml":DEFAULTS,"overrides_toml":overrides.replace(root.to_str().ok_or("non-UTF8 root")?,"<temporary>")},"phases":{}});
    result["phases"]["ram"] = ram(options)?;
    progress("ingest");
    let start = Instant::now();
    let engine = engine(&config)?;
    result["phases"]["open_empty_seconds"] = json!(start.elapsed().as_secs_f64());
    for m in &metadata {
        engine.register_instrument(*m)?;
    }
    result["phases"]["ingest"] = ingest(&engine, options, g, &metadata, 0, options.rows, 0)?;
    let start = Instant::now();
    engine.flush()?;
    result["phases"]["flush_seconds"] = json!(start.elapsed().as_secs_f64());
    progress("seal");
    let start = Instant::now();
    for m in &metadata {
        engine.seal(m.uuid)?;
    }
    result["phases"]["seal_sync_seconds"] = json!(start.elapsed().as_secs_f64());
    result["phases"]["raw_footprint"] = footprint(&engine)?;
    if result["phases"]["raw_footprint"]["committed_rows"].as_u64() != Some(options.rows) {
        return Err("catalog row count differs from accepted rows".into());
    }
    if options.mode != "write" {
        result["phases"]["raw_queries"] =
            read(&engine, metadata[0], options, g, &reference, "raw_queries")?;
    }
    engine.shutdown()?;
    let start = Instant::now();
    let raw = engine_fn(&config)?;
    result["phases"]["raw_restart_seconds"] = json!(start.elapsed().as_secs_f64());
    if options.mode != "write" {
        result["phases"]["reopen_queries"] =
            read(&raw, metadata[0], options, g, &reference, "reopen_queries")?;
    }
    raw.shutdown()?;
    if options.compression_level > 0 || options.mode == "mixed" {
        let mut compressed = config.clone();
        compressed.datasets.trades.compression.enabled = true;
        compressed.datasets.trades.compression.level = options.compression_level.max(1);
        // Pins cover all raw selected generations before reopen; snapshots also own root
        // lock, so pin after opening the compression-enabled owner instead.
        progress("compression");
        let start = Instant::now();
        let active = Arc::new(engine_fn(&compressed)?);
        let pins = metadata
            .iter()
            .map(|m| active.snapshot_trades(m.uuid, i64::MIN, i64::MAX))
            .collect::<Result<Vec<_>, _>>()?;
        if options.mode == "mixed" {
            result["phases"]["mixed"] =
                mixed(Arc::clone(&active), options, g, &metadata, &reference)?;
        }
        let deadline = Instant::now() + Duration::from_secs(options.maintenance_timeout_seconds);
        loop {
            let view = active.inspection_snapshot()?;
            if let Some(error) = &view.stats.maintenance_error {
                return Err(format!("maintenance failed: {error}").into());
            }
            if view
                .segments
                .iter()
                .all(|s| s.metadata.codec == "zstd" || s.metadata.state != "sealed")
            {
                break;
            }
            if Instant::now() > deadline {
                return Err("compression deadline exceeded".into());
            }
            drop(view);
            std::thread::sleep(Duration::from_millis(20));
        }
        result["phases"]["compression_publish_seconds_including_reopen_and_mixed_if_any"] =
            json!(start.elapsed().as_secs_f64());
        result["phases"]["compressed_footprint"] = footprint(&active)?;
        result["phases"]["compressed_queries"] = read(
            &active,
            metadata[0],
            options,
            g,
            &reference,
            "compressed_queries",
        )?;
        drop(pins);
        let active = Arc::try_unwrap(active).map_err(|_| "benchmark engine still shared")?;
        active.shutdown()?;
        let start = Instant::now();
        let active = engine_fn(&compressed)?;
        result["phases"]["compressed_restart_seconds"] = json!(start.elapsed().as_secs_f64());
        active.shutdown()?;
    }
    Ok(result)
}
fn engine_fn(config: &Config) -> Result<StorageEngine, Error> {
    engine(config)
}
fn rest(options: &Options, root: &Path) -> Result<Value, Error> {
    if options.compression_level != 0 {
        return Err(
            "REST benchmark measures transport; compression matrix uses storage/mixed mode".into(),
        );
    }
    let (config, overrides) = configure(options, root)?;
    let g = generator(options);
    let metadata = g.metadata()?;
    let reference = Reference::new(options, g)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_stack_size(1_048_576)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let app=market_data_server::http::Application::open(config,None)?;let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await?;let url=format!("http://{}",listener.local_addr()?);let (stop,shutdown)=tokio::sync::oneshot::channel();
        let server=tokio::spawn(market_data_server::runtime::serve(listener,app,async{let _=shutdown.await;}));
        let client=market_client::Client::new(market_client::ClientConfig{base_url:url,token:None,timeout:Duration::from_secs(60),max_request_bytes:8*1_048_576,max_response_bytes:8*1_048_576,max_concurrent_requests:1})?;
        let result=async {
            for m in &metadata{client.register_instrument(&market_protocol::RegisterInstrument::from(*m)).await?;}
            let mut timings=Latencies::default();let wall=Instant::now();let mut accepted=0u64;let mut begin=0u64;
            while begin<options.rows{let n=(options.rows-begin).min(options.batch as u64);let mut groups=(0..options.instruments).map(|_|Vec::new()).collect::<Vec<_>>();for i in begin..begin+n{groups[g.instrument(i)].push(market_protocol::TradeRecord::from(&g.trade(i)?));}
                for (instrument,rows) in groups.into_iter().enumerate(){if rows.is_empty(){continue;}let command=market_protocol::WriteTrades{instrument_id:metadata[instrument].uuid.to_string(),trades:rows};let start=Instant::now();let ack=client.write_trades(&command).await?;timings.observe(start.elapsed());accepted=accepted.checked_add(ack.accepted as u64).ok_or("row overflow")?;if ack.rejected>0{return Err::<Value,Error>("REST rejected benchmark rows".into());}}
                begin=begin.checked_add(n).ok_or("index overflow")?;
            }
            let wall_seconds=wall.elapsed().as_secs_f64();let start=Instant::now();client.flush(None).await?;let flush=start.elapsed();
            let mut requests=Latencies::default();let mut totals=Latencies::default();let mut actual=0;
            let columns=match options.projection.as_str(){"price"=>Some(vec!["price".into()]),"ts-price"=>Some(vec!["exchange_ts".into(),"price".into()]),_=>None};
            for repeat in 0..=options.repeats{let mut query=market_client::TradeQuery{from:reference.from,to:reference.to,columns:columns.clone(),limit:options.query_rows.min(options.page_rows),cursor:None};let mut count=0usize;let mut elapsed=Duration::ZERO;
                loop{let start=Instant::now();let page=client.trades(metadata[0].uuid,&query).await?;let duration=start.elapsed();if repeat>0{requests.observe(duration);}elapsed=elapsed.checked_add(duration).ok_or("duration overflow")?;
                    let rows=page.trades.into_iter().map(|r|ProjectedTrade{execution:Default::default(),exchange_ts:r.exchange_ts.map(|n|n.0),receive_ts:r.receive_ts.map(|n|n.0),price:r.price.map(|n|n.0),quantity:r.quantity.map(|n|n.0),side:r.side.map(Into::into),trade_id:r.trade_id}).collect::<Vec<_>>();reference.check(g,&options.projection,count,&rows)?;count=count.checked_add(rows.len()).ok_or("count overflow")?;query.cursor=page.next_cursor;if count>=options.query_rows.min(reference.indices.len())||query.cursor.is_none(){break;}}
                actual=count;if repeat>0{totals.observe(elapsed);}
            }
            let stats=client.inspect(&["storage","stats"],&[]).await?;
            Ok(json!({"schema_version":1,"status":"ok","generator_version":VERSION,"options":options,"configuration":{"defaults_toml":DEFAULTS,"overrides_toml":overrides.replace(root.to_str().ok_or("non-UTF8 root")?,"<temporary>")},"phases":{"ingest":{"accepted":accepted,"wall_seconds_including_generation":wall_seconds,"ack":timings.json(),"ack_active_records_per_second":accepted as f64/timings.total(),"note":"loopback HTTP: includes client serialization, server validation/engine, response and client decode; generation/DTO construction excluded"},"flush_seconds":flush.as_secs_f64(),"rest_queries":{"query":totals.json(),"page":requests.json(),"returned_rows_per_query":actual,"cache":"one untimed warm-up, OS cache retained","reference":"every field compared against stable naive reference"},"storage_stats":stats}}))
        }.await;
        drop(client);let _=stop.send(());let shutdown=server.await?;shutdown?;result
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_reference_handles_duplicate_times_all_fields_and_projections() {
        let o = Options {
            rows: 100,
            instruments: 3,
            ..Default::default()
        };
        let g = generator(&o);
        let r = Reference::new(&o, g).unwrap();
        assert!(r.indices.windows(2).all(|w| w[0] <= w[1]));
        for kind in ["price", "ts-price", "all"] {
            let expected = r
                .indices
                .iter()
                .take(10)
                .map(|(_, i)| projected(g, *i, kind).unwrap())
                .collect::<Vec<_>>();
            r.check(g, kind, 0, &expected).unwrap();
            let mut wrong = expected;
            wrong[0].price = Some(-1);
            assert!(r.check(g, kind, 0, &wrong).is_err());
        }
    }
    #[test]
    fn disposable_storage_smoke_validates_raw_compressed_and_reopen_results() {
        let root = tempfile::tempdir().unwrap();
        let o = Options {
            rows: 30,
            batch: 10,
            block_rows: 4,
            repeats: 1,
            query_rows: 10,
            compression_level: 1,
            ..Default::default()
        };
        let report = run(&o, root.path()).unwrap();
        assert_eq!(report["phases"]["ingest"]["accepted"], 30);
        assert_eq!(
            report["phases"]["compressed_footprint"]["committed_rows"],
            30
        );
        assert!(run(&o, root.path()).is_err());
    }

    #[test]
    fn bounded_mixed_smoke_preserves_reference_while_tail_is_written() {
        let root = tempfile::tempdir().unwrap();
        let o = Options {
            mode: "mixed".into(),
            rows: 30,
            batch: 10,
            instruments: 2,
            max_mixed_rows: 20,
            duration_seconds: 1,
            repeats: 1,
            query_rows: 10,
            compression_level: 1,
            ..Default::default()
        };
        let report = run(&o, root.path()).unwrap();
        let accepted = report["phases"]["mixed"]["write"]["accepted"]
            .as_u64()
            .unwrap();
        assert!(accepted > 0 && accepted <= 20);
        // The compression footprint counts disk generations; tail rows can still be
        // buffered at sampling time. Explicit shutdown must persist those as well.
        let (config, _) = configure(&o, root.path()).unwrap();
        let reopened = engine(&config).unwrap();
        let g = generator(&o);
        let total: usize = g
            .metadata()
            .unwrap()
            .iter()
            .map(|m| {
                reopened
                    .scan_trades(
                        m.uuid,
                        Query {
                            from: i64::MIN,
                            to: i64::MAX,
                            columns: Projection::ALL,
                            limit: 100,
                            max_bytes: 1_048_576,
                            cursor: None,
                        },
                    )
                    .unwrap()
                    .rows
                    .len()
            })
            .sum();
        assert_eq!(total as u64, 30 + accepted);
        reopened.shutdown().unwrap();
        assert_eq!(
            report["phases"]["compressed_queries"]["returned_rows_per_query"],
            10
        );
    }

    #[test]
    fn loopback_rest_smoke_validates_exact_rows_and_releases_owner() {
        let root = tempfile::tempdir().unwrap();
        let o = Options {
            mode: "rest".into(),
            rows: 30,
            batch: 10,
            repeats: 1,
            query_rows: 20,
            page_rows: 7,
            ..Default::default()
        };
        let report = run(&o, root.path()).unwrap();
        assert_eq!(report["phases"]["ingest"]["accepted"], 30);
        assert_eq!(
            report["phases"]["rest_queries"]["returned_rows_per_query"],
            21
        );
        assert_eq!(report["phases"]["rest_queries"]["page"]["count"], 3);
        let (config, _) = configure(&o, root.path()).unwrap();
        engine(&config).unwrap().shutdown().unwrap();
    }
}
