use market_storage::{engine::candles::*, *};
use market_types::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;
const A: i64 = 1797465600000000000;
const S: i64 = 1000000000;
fn id() -> InstrumentId {
    "019b2a1c-7f10-7000-8000-123456789abc".parse().unwrap()
}
fn settings() -> Settings {
    Settings {
        mode: Mode::Hybrid,
        intervals: vec!["1m".into(), "1h".into(), "4h".into()],
        ..Default::default()
    }
}
fn open(dir: &tempfile::TempDir, clock: &Arc<AtomicI64>) -> StorageEngine {
    try_open(dir, clock).unwrap()
}
fn try_open(
    dir: &tempfile::TempDir,
    clock: &Arc<AtomicI64>,
) -> market_storage::Result<StorageEngine> {
    configured(dir, clock, false)
}
fn configured(
    dir: &tempfile::TempDir,
    clock: &Arc<AtomicI64>,
    retention: bool,
) -> market_storage::Result<StorageEngine> {
    #[derive(serde::Deserialize)]
    struct Defaults {
        storage: StorageConfig,
        datasets: Datasets,
    }
    #[derive(serde::Deserialize)]
    struct Datasets {
        trades: TradesConfig,
    }
    let mut c: Defaults = toml::from_str(include_str!("../../../configs/default.toml")).unwrap();
    c.storage.data_dir = dir.path().to_str().unwrap().into();
    c.datasets.trades.retention.enabled = retention;
    c.datasets.trades.retention.duration = "60s".to_owned().try_into().unwrap();
    c.datasets.trades.retention.check_interval = "10ms".to_owned().try_into().unwrap();
    c.datasets.trades.compression.delay = "0s".to_owned().try_into().unwrap();
    c.datasets.trades.buffer.flush_interval = "1h".to_owned().try_into().unwrap();
    let time = clock.clone();
    let engine = StorageEngine::open_with_candles(
        EngineConfig {
            storage: c.storage,
            trades: c.datasets.trades,
            max_batch_rows: 8192,
            queue_capacity: 8,
        },
        Default::default(),
        CandleConfig {
            close_tick: "1ms".to_owned().try_into().unwrap(),
            compression_delay: "0s".to_owned().try_into().unwrap(),
            ..Default::default()
        },
        Some(Arc::new(move || time.load(Ordering::Acquire))),
    )?;
    engine
        .register_instrument(InstrumentMetadata {
            uuid: id(),
            price_scale: Scale::new(2).unwrap(),
            quantity_scale: Scale::new(0).unwrap(),
        })
        .unwrap();
    Ok(engine)
}
fn query(d: &str, source: Option<CandleSource>) -> Scan {
    Scan {
        interval: Interval::parse(d).unwrap(),
        from: A,
        to: A + 14400 * S,
        source,
        strict: false,
        include_open: true,
        limit: 10,
        after: None,
        revision: None,
    }
}
fn read(e: &StorageEngine) -> Vec<Candle> {
    e.scan_candles(id(), query("1m", None)).unwrap().rows
}
fn tick(t: i64, p: i64, q: i64, name: &str, side: TradeSide, kind: &str, n: u64) -> Trade {
    Trade::new(
        Timestamp(A + t * S),
        Timestamp(A + 61 * S),
        FixedPoint(p),
        FixedPoint(q),
        side,
        name.into(),
        256,
    )
    .unwrap()
    .with_execution(Execution {
        trade_type: TradeType::parse(kind).unwrap(),
        sequence_id: Some(n),
    })
}
fn rows() -> Vec<Trade> {
    use TradeSide::*;
    vec![
        tick(20, 10500, 4, "t1", Sell, "liquidation", 101),
        tick(10, 10000, 2, "t0", Buy, "fill", 100),
        tick(50, 10300, 3, "t3", Buy, "partial_liquidation", 103),
        tick(30, 9900, 1, "t2", Unknown, "unknown", 102),
        tick(60, 10200, 5, "t4", Sell, "rfq", 104),
    ]
}
fn direct() -> Candle {
    Candle {
        interval: Interval::parse("1m").unwrap(),
        start: A,
        end: A + 60 * S,
        source: CandleSource::Direct,
        state: State::Closed,
        coverage: CandleCoverage::Unverified,
        revision: 1,
        open: 10000,
        high: 10500,
        low: 9900,
        close: 10300,
        volume: 50,
        count: None,
        counts: None,
        volumes: None,
        matrix: None,
        reason: None,
        stale: false,
    }
}
#[test]
fn t01_settings_revision_and_utc() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    assert_eq!(e.candle_settings(id()).unwrap().revision, 0);
    let mut s = settings();
    s.intervals.push("60m".into());
    assert!(e.configure_candles(id(), 0, s).is_err());
    e.configure_candles(id(), 0, settings()).unwrap();
    assert!(e.configure_candles(id(), 0, settings()).is_err());
    e.append_trades(id(), &rows()).unwrap();
    e.configure_candles(id(), 1, Settings::default()).unwrap();
    assert_eq!(read(&e)[1].reason.as_deref(), Some("disabled"));
    e.configure_candles(id(), 2, settings()).unwrap();
    assert_eq!(read(&e)[1].volume, 5);
    assert_eq!(
        Interval::parse("1w").unwrap().window(0).unwrap().0,
        -259200 * S
    );
    assert_eq!(Interval::parse("4h").unwrap().window(A - 1).unwrap().1, A);
    e.shutdown().unwrap();
}
#[test]
fn t02_direct_only_restart_revision_and_strict() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    e.configure_candles(
        id(),
        0,
        Settings {
            mode: Mode::Direct,
            ..settings()
        },
    )
    .unwrap();
    let mut c = direct();
    c.state = State::Open;
    assert_eq!(e.import_candles(id(), vec![c.clone()]).unwrap().inserted, 1);
    c.volume = 55;
    c.revision = 2;
    e.import_candles(id(), vec![c.clone()]).unwrap();
    c.state = State::Closed;
    c.revision = 3;
    e.import_candles(id(), vec![c.clone()]).unwrap();
    assert_eq!(
        e.import_candles(id(), vec![c.clone()]).unwrap().unchanged,
        1
    );
    let mut wrong = c.clone();
    wrong.volume = 60;
    assert!(e.import_candles(id(), vec![wrong]).is_err());
    let mut q = query("1m", None);
    q.strict = true;
    assert!(e.scan_candles(id(), q).is_err());
    e.flush().unwrap();
    e.shutdown().unwrap();
    let e = open(&dir, &clock);
    assert_eq!(read(&e), [c]);
    e.shutdown().unwrap();
}
#[test]
fn t03_through_t09_live_clock_replay_hybrid_coverage_and_correction() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    e.configure_candles(id(), 0, settings()).unwrap();
    let trades = rows();
    e.append_trades(id(), &trades[..1]).unwrap();
    for d in ["1m", "1h", "4h"] {
        let page = e.scan_candles(id(), query(d, None)).unwrap();
        let c = &page.rows[0];
        assert_eq!(
            (c.open, c.high, c.low, c.close, c.state),
            (10500, 10500, 10500, 10500, State::Open)
        );
    }
    e.append_trades(id(), &trades[1..]).unwrap();
    let c = read(&e);
    assert_eq!(c.len(), 2);
    assert_eq!(c[0].volumes, Some([5, 4, 1]));
    assert_eq!(c[0].matrix.as_ref().unwrap()[2][1].volume, 4);
    assert_eq!(
        (c[0].open, c[0].high, c[0].low, c[0].close),
        (10000, 10500, 9900, 10300)
    );
    clock.store(A + 14405 * S, Ordering::Release);
    for _ in 0..100 {
        if read(&e)[0].state == State::Closed {
            break;
        }
        std::thread::sleep(Duration::from_millis(10))
    }
    assert_eq!(read(&e)[0].state, State::Closed);
    e.import_candles(id(), vec![direct()]).unwrap();
    assert_eq!(read(&e)[0].volume, 50);
    let page = e.scan_candles(id(), query("1m", None)).unwrap();
    e.declare_coverage(
        id(),
        Coverage {
            from: A,
            to: A + 60 * S,
            status: CandleCoverage::Complete,
            input_revision: e
                .candle_stats(id(), None, None)
                .unwrap()
                .input_revision
                .parse()
                .unwrap(),
            evidence_id: "sync".into(),
        },
    )
    .unwrap();
    assert_eq!(read(&e)[0].volume, 10);
    let mut q = query("1m", None);
    q.revision = Some(page.revision);
    assert!(matches!(
        e.scan_candles(id(), q),
        Err(StorageError::CursorStale)
    ));
    drop(page);
    e.shutdown().unwrap();
    let e = open(&dir, &clock);
    e.append_trades(id(), &trades).unwrap();
    assert_eq!(read(&e)[0].volume, 10);
    assert!(
        e.append_trades(id(), &[tick(20, 1, 1, "t1", TradeSide::Buy, "fill", 101)])
            .is_err()
    );
    e.append_trades(
        id(),
        &[tick(55, 9800, 2, "late", TradeSide::Buy, "fill", 110)],
    )
    .unwrap();
    let page = e
        .scan_candles(id(), query("1m", Some(CandleSource::Derived)))
        .unwrap();
    let c = &page.rows[0];
    assert_eq!(
        (c.low, c.close, c.volume, c.count),
        (9800, 9800, 12, Some(5))
    );
    assert_eq!(c.volumes, Some([7, 4, 1]));
    assert_eq!(page.rows[1].volume, 5);
    for d in ["1h", "4h"] {
        assert_eq!(
            e.scan_candles(id(), query(d, None)).unwrap().rows[0].volume,
            17
        )
    }
    drop(page);
    e.shutdown().unwrap();
    let e = open(&dir, &clock);
    assert_eq!(read(&e)[0].volume, 50);
    let p = e
        .scan_candles(id(), query("1m", Some(CandleSource::Derived)))
        .unwrap();
    assert_eq!(
        (p.rows[0].volume, p.rows[0].coverage),
        (12, CandleCoverage::Unverified)
    );
    e.shutdown().unwrap();
}
struct Sink(Arc<Mutex<Vec<Change>>>);
impl EventSink for Sink {
    fn prepare(
        &mut self,
        _: InstrumentId,
        v: Vec<(usize, Change)>,
    ) -> Result<Box<dyn FnOnce(usize) + Send>> {
        if v.len() > 8 {
            return Err(StorageError::Limit("events"));
        }
        let out = self.0.clone();
        Ok(Box::new(move |n| {
            out.lock()
                .unwrap()
                .extend(v.into_iter().filter(|(i, _)| *i < n).map(|(_, e)| e))
        }))
    }
}
#[test]
fn t10_t11_event_reservation_and_batch_order() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    e.configure_candles(id(), 0, settings()).unwrap();
    let out = Arc::new(Mutex::new(vec![]));
    e.event_sink(Box::new(Sink(out.clone()))).unwrap();
    assert!(e.append_trades(id(), &rows()).is_err());
    assert!(read(&e).is_empty());
    e.append_trades(id(), &rows()[..2]).unwrap();
    let events = out.lock().unwrap();
    assert_eq!(events.len(), 8);
    for (i, v) in events.iter().enumerate() {
        if i % 4 == 0 {
            assert!(matches!(v, Change::Trade(_)))
        } else {
            assert!(matches!(v,Change::Derived(c) if c.volume==if i<4{4}else{6}))
        }
    }
    drop(events);
    for (seconds, expected) in [(65, 9), (3605, 10), (14405, 11)] {
        clock.store(A + seconds * S, Ordering::Release);
        for _ in 0..200 {
            if out.lock().unwrap().len() >= expected {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let events = out.lock().unwrap();
        assert_eq!(events.len(), expected);
        assert!(
            matches!(events.last(),Some(Change::Derived(c)) if c.state==State::Closed && c.volume==6)
        );
    }
    e.shutdown().unwrap();
}

#[test]
fn t08_current_selects_snapshot_and_rejects_bad_metadata_and_checksums() {
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    e.configure_candles(id(), 0, settings()).unwrap();
    e.import_candles(id(), vec![direct()]).unwrap();
    e.shutdown().unwrap();
    let base = dir
        .path()
        .join("datasets/candles/layout_v1")
        .join(id().to_string())
        .join("1m/direct");
    let segment = fs::read_dir(base)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .join("000001");
    let pointer = segment.join("CURRENT");
    let current = fs::read_to_string(&pointer).unwrap();
    let snapshot = segment.join(current.trim());
    fs::create_dir(segment.join("gen_000002.tmp")).unwrap();
    fs::write(segment.join("CURRENT.tmp"), "gen_000002\n").unwrap();
    let e = open(&dir, &clock);
    assert_eq!(read(&e), [direct()]);
    e.shutdown().unwrap();
    let path = snapshot.join("segment.meta");
    let original = fs::read_to_string(&path).unwrap();
    let unsupported = original.replace("schema_version = 1", "schema_version = 99");
    assert_ne!(original, unsupported);
    fs::write(&path, &unsupported).unwrap();
    assert!(try_open(&dir, &clock).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), unsupported);
    fs::write(&path, original).unwrap();
    fs::write(snapshot.join("volume.col"), [0]).unwrap();
    assert!(try_open(&dir, &clock).is_err());
    assert_eq!(fs::read_to_string(pointer).unwrap(), current);
}

#[test]
fn t04_t05_execution_types_ties_wide_totals_and_independent_settings() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    let other: InstrumentId = "019b2a1c-7f10-7000-8000-123456789abd".parse().unwrap();
    e.register_instrument(InstrumentMetadata {
        uuid: other,
        price_scale: Scale::new(2).unwrap(),
        quantity_scale: Scale::new(0).unwrap(),
    })
    .unwrap();
    e.configure_candles(
        other,
        0,
        Settings {
            intervals: vec!["5m".into()],
            ..settings()
        },
    )
    .unwrap();
    e.configure_candles(id(), 0, settings()).unwrap();
    let rows: Vec<_> = TYPES
        .iter()
        .enumerate()
        .rev()
        .map(|(i, name)| {
            let kind = if i == 9 { "giełda-test" } else { name };
            tick(
                10,
                100 + i as i64,
                i64::MAX,
                name,
                TradeSide::Unknown,
                kind,
                if i == 9 { u64::MAX } else { i as u64 },
            )
        })
        .collect();
    e.append_trades(id(), &rows).unwrap();
    e.append_trades(other, &rows[..1]).unwrap();
    assert!(
        e.scan_candles(other, query("1m", None))
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        e.scan_candles(other, query("5m", None)).unwrap().rows.len(),
        1
    );
    let c = read(&e);
    assert_eq!(
        (c[0].open, c[0].close, c[0].volume),
        (100, 109, i128::from(i64::MAX) * 10)
    );
    for v in c[0].matrix.as_ref().unwrap().iter() {
        assert_eq!(v[2].count, 1);
    }
    e.seal(id()).unwrap();
    e.shutdown().unwrap();
    let e = open(&dir, &clock);
    assert_eq!(read(&e), c);
    e.append_trades(id(), &rows).unwrap();
    assert_eq!(read(&e), c);
    let mut invalid = direct();
    invalid.volumes = Some([i128::MAX, 1, 1]);
    assert!(e.import_candles(id(), vec![invalid]).is_err());
    e.shutdown().unwrap();
}

#[test]
fn t06_spilled_ids_still_match_exactly_and_rebuild_once() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 61 * S));
    let e = open(&dir, &clock);
    e.configure_candles(
        id(),
        0,
        Settings {
            intervals: vec!["1m".into()],
            ..settings()
        },
    )
    .unwrap();
    for batch in 0..2 {
        let trades = (0..8192)
            .map(|i| {
                tick(
                    20,
                    100,
                    1,
                    &(batch * 8192 + i).to_string(),
                    TradeSide::Buy,
                    "custom",
                    u64::MAX,
                )
            })
            .collect::<Vec<_>>();
        e.append_trades(id(), &trades).unwrap();
    }
    let retry = tick(20, 100, 1, "42", TradeSide::Buy, "custom", u64::MAX);
    e.append_trades(id(), &[retry]).unwrap();
    assert!(
        e.append_trades(
            id(),
            &[tick(20, 101, 1, "42", TradeSide::Buy, "custom", u64::MAX)]
        )
        .is_err()
    );
    let report = e
        .rebuild_candles(id(), Interval::parse("1m").unwrap(), A, A + 60 * S, false)
        .unwrap();
    assert_eq!(report.changed, 0);
    assert_eq!(read(&e)[0].volume, 16384);
    e.shutdown().unwrap();
}

#[test]
fn t08_expiry_waits_for_closed_snapshot_then_blocks_unsafe_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 20 * S));
    let e = configured(&dir, &clock, true).unwrap();
    e.configure_candles(id(), 0, settings()).unwrap();
    e.append_trades(id(), &rows()[..1]).unwrap();
    e.flush().unwrap();
    clock.store(A + 90 * S, Ordering::Release);
    for _ in 0..200 {
        if e.candle_stats(id(), None, None).unwrap().retention_blocked {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(e.candle_stats(id(), None, None).unwrap().retention_blocked);
    assert_eq!(e.stats().unwrap().catalog_segments, 1);
    clock.store(A + 14406 * S, Ordering::Release);
    for _ in 0..200 {
        if e.candle_stats(id(), None, None).unwrap().open == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    e.flush().unwrap();
    for _ in 0..200 {
        if e.stats().unwrap().catalog_segments == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(e.stats().unwrap().catalog_segments, 0);
    e.shutdown().unwrap();
    let e = configured(&dir, &clock, true).unwrap();
    let report = e
        .rebuild_candles(id(), Interval::parse("1m").unwrap(), A, A + 60 * S, false)
        .unwrap();
    assert_eq!(report.changed, 0);
    assert_eq!(report.skipped[0].2, "needs_backfill");
    assert_eq!(read(&e)[0].volume, 4);
    e.shutdown().unwrap();
}

#[test]
fn t08_reopen_after_raw_seal_before_derived_publication() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(A + 14406 * S));
    let e = open(&dir, &clock);
    e.configure_candles(id(), 0, settings()).unwrap();
    e.flush().unwrap();
    e.append_trades(id(), &rows()).unwrap();
    e.seal(id()).unwrap();
    // Disconnect without the explicit candle checkpoint. Only trades were sealed.
    drop(e);
    let start = std::time::Instant::now();
    let e = loop {
        match try_open(&dir, &clock) {
            Ok(e) => break e,
            Err(StorageError::Locked) if start.elapsed() < Duration::from_secs(10) => {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("{e}"),
        }
    };
    assert_eq!(read(&e)[0].volume, 10);
    assert_eq!(read(&e)[1].volume, 5);
    for d in ["1h", "4h"] {
        assert_eq!(
            e.scan_candles(id(), query(d, None)).unwrap().rows[0].volume,
            15
        );
    }
    e.shutdown().unwrap();
}

#[test]
fn provider_identity_is_serialized_across_restart_and_modes() {
    for enabled in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(AtomicI64::new(A + 61 * S));
        let e = open(&dir, &clock);
        let meta = InstrumentMetadata {
            uuid: id(),
            price_scale: Scale::new(2).unwrap(),
            quantity_scale: Scale::new(0).unwrap(),
        };
        let rev = u64::from(enabled);
        if enabled {
            e.configure_candles(id(), 0, settings()).unwrap();
        }
        let r = rows();
        let batch = [r[0].clone(), r[0].clone(), r[1].clone()];
        assert!(e.ingest_trades(meta, rev + 1, &batch).is_err());
        let send = || e.ingest_trades(meta, rev, &batch).unwrap();
        std::thread::scope(|s| {
            let other = s.spawn(send);
            let a = send();
            let b = other.join().unwrap();
            assert_eq!(
                (a.processed, b.processed, a.inserted + b.inserted),
                (3, 3, 2)
            );
        });
        let conflict = tick(20, 1, 4, "t1", TradeSide::Sell, "liquidation", 101);
        assert!(
            e.ingest_trades(meta, rev, &[r[2].clone(), conflict])
                .is_err()
        );
        e.append_trades(id(), &r[2..3]).unwrap();
        assert_eq!(e.ingest_trades(meta, rev, &r[..3]).unwrap().inserted, 0);
        e.seal(id()).unwrap();
        e.shutdown().unwrap();
        let e = open(&dir, &clock);
        assert_eq!(e.ingest_trades(meta, rev, &r[..3]).unwrap().inserted, 0);
        if enabled {
            assert_eq!(read(&e)[0].volume, 9);
        }
        e.shutdown().unwrap();
    }
}
