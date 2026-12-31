//! Serialized instrument mutations run on the existing storage owner.
use super::*;
use crate::{
    DurationNs,
    query::{Column, Projection},
};
use market_types::{CandleCoverage::*, CandleSource::*, State::*, *};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
mod disk;
mod ids;
type Key = (Interval, i64, CandleSource);
type Order = (i64, bool, u64, String);
type Update = BTreeMap<Key, Window>;
#[derive(Clone, Debug)]
pub enum Change {
    Trade(Trade),
    Direct(Candle, &'static str),
    Derived(Candle),
}
pub trait EventSink: Send {
    /// Reserve a batch before visibility. Commit only the accepted input prefix.
    fn prepare(
        &mut self,
        id: InstrumentId,
        events: Vec<(usize, Change)>,
    ) -> Result<Box<dyn FnOnce(usize) + Send>>;
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandleConfig {
    pub enabled: bool,
    pub max_intervals_per_instrument: usize,
    pub close_tick: DurationNs,
    pub max_pending_rebuilds: usize,
    pub rebuild_workers: usize,
    pub partition_interval: DurationNs,
    pub retention_enabled: bool,
    pub compression_delay: DurationNs,
    #[serde(default)]
    pub retention_duration: Option<DurationNs>,
}
impl Default for CandleConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_intervals_per_instrument: 16,
            close_tick: DurationNs(250000000),
            max_pending_rebuilds: 128,
            rebuild_workers: 1,
            partition_interval: DurationNs(2592000000000000),
            retention_enabled: false,
            compression_delay: DurationNs(7200000000000),
            retention_duration: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Coverage {
    pub from: i64,
    pub to: i64,
    pub status: CandleCoverage,
    pub evidence_id: String,
    pub input_revision: u64,
}
#[derive(Clone, Debug)]
pub struct Scan {
    pub interval: Interval,
    pub from: i64,
    pub to: i64,
    pub source: Option<CandleSource>,
    pub include_open: bool,
    pub strict: bool,
    pub limit: usize,
    pub after: Option<i64>,
    pub revision: Option<u64>,
}
pub struct Page {
    pub rows: Vec<Candle>,
    pub revision: u64,
    pub more: bool,
    pub incomplete: bool,
    _lease: Reservation,
}
#[derive(Default, Debug, Serialize)]
pub struct Imported {
    pub inserted: usize,
    pub updated: usize,
    pub unchanged: usize,
}
#[derive(Clone, Default, Debug, Serialize)]
pub struct Report {
    pub changed: usize,
    pub skipped: Vec<(i64, i64, String)>,
    pub dry_run: bool,
}
#[derive(Clone, Debug, Serialize)]
pub struct Segment {
    pub interval: String,
    pub source: CandleSource,
    pub partition: String,
    pub id: String,
    pub generation: u64,
    pub committed_rows: u64,
    pub bytes: u64,
    pub compressed: bool,
    pub min_start_ts: i64,
    pub max_start_ts: i64,
}
#[derive(Default, Debug, Serialize)]
pub struct Stats {
    pub input_revision: String,
    pub windows: usize,
    pub open: usize,
    pub closed: usize,
    pub stale: usize,
    pub needs_backfill: usize,
    pub physical_versions: u64,
    pub retention_blocked: bool,
    pub segments: Vec<Segment>,
    pub last_close: Option<String>,
    pub close_lag_ns: Option<String>,
}
#[derive(Clone)]
struct Window {
    c: Candle,
    first: Option<Order>,
    last: Option<Order>,
}
fn next(n: u64) -> Result<u64> {
    n.checked_add(1)
        .filter(|v| *v <= MAX_REV)
        .ok_or(StorageError::Overflow)
}
fn bad(s: &'static str) -> StorageError {
    StorageError::Invalid(s)
}
fn intervals(settings: &Settings) -> Result<Vec<Interval>> {
    settings
        .intervals
        .iter()
        .map(|s| Interval::parse(s).ok_or(bad("INVALID_INTERVAL")))
        .collect()
}
pub fn normalize(mut settings: Settings, max: usize) -> Result<Settings> {
    let mut ds = intervals(&settings)?;
    if ds.len() > max || ds.is_empty() != (settings.mode == Mode::Off) {
        return Err(bad("INVALID_INTERVAL"));
    }
    ds.sort();
    if ds.windows(2).any(|p| p[0] == p[1]) {
        return Err(bad("INVALID_INTERVAL"));
    }
    settings.intervals = ds.into_iter().map(Interval::name).collect();
    DurationNs::try_from(settings.allowed_lateness.clone()).map_err(|_| bad("INVALID_INTERVAL"))?;
    Ok(settings)
}
fn derived(s: &Settings) -> bool {
    matches!(s.mode, Mode::Derived | Mode::Hybrid)
}
fn equal(a: &Trade, b: &Trade) -> bool {
    a.exchange_ts() == b.exchange_ts()
        && a.quantity() == b.quantity()
        && a.price() == b.price()
        && a.side() == b.side()
        && a.execution == b.execution
}
impl Window {
    fn empty(d: Interval, t: i64) -> Result<Self> {
        let (start, end) = d.window(t).ok_or(StorageError::Overflow)?;
        Ok(Self {
            first: None,
            last: None,
            c: Candle {
                interval: d,
                start,
                end,
                source: Derived,
                revision: 0,
                state: Open,
                coverage: Unverified,
                reason: None,
                stale: false,
                open: 0,
                high: 0,
                low: 0,
                close: 0,
                volume: 0,
                count: Some(0),
                volumes: Some([0; 3]),
                counts: Some([0; 3]),
                matrix: Some(Box::default()),
            },
        })
    }
    fn apply(&mut self, t: &Trade) -> Result<()> {
        let c = &mut self.c;
        let seq = t.execution.sequence_id;
        let k = (
            t.exchange_ts().0,
            seq.is_none(),
            seq.unwrap_or_default(),
            t.trade_id().to_owned(),
        );
        let p = t.price().0;
        if self.first.is_none() {
            c.high = p;
            c.low = p
        }
        if self.first.as_ref().is_none_or(|v| k < *v) {
            self.first = Some(k.clone());
            c.open = p
        }
        if self.last.as_ref().is_none_or(|v| k > *v) {
            self.last = Some(k);
            c.close = p
        }
        c.low = c.low.min(p);
        c.high = c.high.max(p);
        let q = i128::from(t.quantity().0);
        let i = t.side() as usize;
        let cell = &mut c.matrix.as_mut().ok_or(StorageError::Unavailable)?
            [t.execution.trade_type.code() as usize][i];
        for v in [
            &mut c.volume,
            &mut c.volumes.as_mut().ok_or(StorageError::Unavailable)?[i],
            &mut cell.volume,
        ] {
            *v = v.checked_add(q).ok_or(StorageError::Overflow)?
        }
        for v in [
            c.count.as_mut().ok_or(StorageError::Unavailable)?,
            &mut c.counts.as_mut().ok_or(StorageError::Unavailable)?[i],
            &mut cell.count,
        ] {
            *v = v.checked_add(1).ok_or(StorageError::Overflow)?
        }
        c.revision = next(c.revision)?;
        Ok(())
    }
}
#[derive(Default)]
struct Book {
    sources: Option<Vec<(i64, u64, u64, u64)>>,
    paused: bool,
    cfg: CandleSettings,
    rows: Update,
    ids: ids::Ids,
    leases: HashMap<Key, Reservation>,
    evidence: Vec<Coverage>,
    segments: Vec<Segment>,
    input: u64,
    dirty: bool,
    partition_interval: u64,
    last_save: Duration,
    last_close_lag: Option<i64>,
    activated: BTreeMap<String, i64>,
    gaps: Vec<(i64, i64)>,
    expired: Option<i64>,
    blocked: bool,
}
impl Book {
    fn lateness(&self) -> Result<i64> {
        Ok(DurationNs::try_from(self.cfg.settings.allowed_lateness.clone())?.get() as i64)
    }
    fn quality(&self, a: i64, b: i64) -> CandleCoverage {
        let mut pos = a;
        let mut result = Complete;
        while pos < b {
            let status = self
                .evidence
                .iter()
                .rev()
                .find(|e| e.from <= pos && pos < e.to)
                .map_or(Unverified, |e| e.status);
            result = result.min(status);
            pos = self
                .evidence
                .iter()
                .flat_map(|e| [e.from, e.to])
                .filter(|t| *t > pos)
                .min()
                .unwrap_or(b)
        }
        result
    }
    fn scan(&self, q: Scan, revision: u64, budget: &Arc<MemoryBudget>) -> Result<Page> {
        if q.revision.is_some_and(|r| r != revision) {
            return Err(StorageError::CursorStale);
        }
        if q.from >= q.to || q.limit == 0 {
            return Err(bad("INVALID_TIME_RANGE"));
        }
        let lease = budget.reserve(
            q.limit
                .min(self.rows.len())
                .checked_mul(2048)
                .ok_or(StorageError::Overflow)?,
        )?;
        let mut rows: Vec<Candle> = vec![];
        let mut more = false;
        let mut incomplete = self.paused && q.source != Some(Direct);
        if incomplete && q.strict {
            return Err(bad("INCOMPLETE_DATA"));
        }
        let mut candidate: Option<&Candle> = None;
        let mut emit = |c: &Candle| -> Result<()> {
            if c.stale || c.coverage != Complete {
                incomplete = true;
                if q.strict {
                    return Err(bad("INCOMPLETE_DATA"));
                }
            }
            if q.after.is_none_or(|a| c.start > a) {
                if rows.len() < q.limit {
                    rows.push(c.clone())
                } else {
                    more = true
                }
            }
            Ok(())
        };
        for (_, w) in self
            .rows
            .range((q.interval, q.from, Direct)..(q.interval, q.to, Direct))
        {
            let c = &w.c;
            if q.source.is_some_and(|s| s != c.source) || !q.include_open && c.state == Open {
                continue;
            }
            if let Some(old) = candidate
                && old.start != c.start
            {
                emit(old)?;
                candidate = None;
            }
            if candidate.is_none_or(|old| c.rank() > old.rank()) {
                candidate = Some(c)
            }
        }
        if let Some(c) = candidate {
            emit(c)?
        }
        if q.source != Some(Direct)
            && (self.gaps.iter().any(|&(a, z)| a < q.to && z > q.from)
                || self.evidence.iter().any(|e| {
                    e.status == Partial
                        && e.from < q.to
                        && e.to > q.from
                        && self.quality(e.from.max(q.from), e.to.min(q.to)) == Partial
                }))
        {
            incomplete = true;
            if q.strict {
                return Err(bad("INCOMPLETE_DATA"));
            }
        }
        Ok(Page {
            rows,
            revision,
            more,
            incomplete,
            _lease: lease,
        })
    }
}
#[derive(Default)]
pub(super) struct Books {
    pub(super) provider: HashMap<InstrumentId, ids::Ids>,
    pub(super) cfg: CandleConfig,
    all: HashMap<InstrumentId, Book>,
    sink: Option<Box<dyn EventSink>>,
    last: Option<Duration>,
    pub(super) clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
}
impl Books {
    pub(super) fn now(&self) -> Result<i64> {
        self.clock.as_ref().map_or_else(unix_now, |f| Ok(f()))
    }
    fn prepare(
        &mut self,
        id: InstrumentId,
        v: Vec<(usize, Change)>,
    ) -> Result<Box<dyn FnOnce(usize) + Send>> {
        match &mut self.sink {
            Some(s) => s.prepare(id, v),
            None => Ok(Box::new(|_| {})),
        }
    }
}
impl StorageEngine {
    fn candles<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Writer) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.submit(|tx| {
            Command::Candles(Box::new(move |w| {
                let _ = tx.send(w.ensure_available().and_then(|_| f(w)));
            }))
        })
    }
    pub fn event_sink(&self, sink: Box<dyn EventSink>) -> Result<()> {
        self.candles(move |w| {
            w.books.sink = Some(sink);
            Ok(())
        })
    }
    /// Publish metadata and the initial candle policy in one registry rename.
    pub fn register_with_candles(
        &self,
        metadata: InstrumentMetadata,
        settings: Settings,
    ) -> Result<Registration> {
        self.register_at(metadata, settings, None)
    }
    pub fn register_at(
        &self,
        metadata: InstrumentMetadata,
        settings: Settings,
        activation: Option<i64>,
    ) -> Result<Registration> {
        self.candles(move |w| {
            let settings = normalize(settings, w.books.cfg.max_intervals_per_instrument)?;
            let id = metadata.uuid;
            let cfg = if settings == Settings::default() {
                CandleSettings::default()
            } else {
                CandleSettings {
                    settings,
                    revision: 1,
                    effective_from_ns: Some(activation.unwrap_or(w.books.now()?).to_string()),
                }
            };
            let result = w
                .registry
                .register_configured(metadata, Some(cfg.clone()))?;
            if result == Registration::Existing {
                if w.registry.candles(id, None)?.settings != cfg.settings {
                    return Err(bad("REVISION_CONFLICT"));
                }
                return Ok(result);
            }
            if let Err(e) = w.catalog.register(metadata) {
                w.fail(&e);
                return Err(e);
            }
            if cfg.revision != 0 {
                w.books.all.insert(
                    id,
                    Book {
                        cfg,
                        ..Default::default()
                    },
                );
            }
            Ok(result)
        })
    }
    pub fn candle_settings(&self, id: InstrumentId) -> Result<CandleSettings> {
        self.candles(move |w| w.registry.candles(id, None))
    }
    pub fn configure_candles(
        &self,
        id: InstrumentId,
        revision: u64,
        settings: Settings,
    ) -> Result<CandleSettings> {
        self.configure_at(id, revision, settings, None)
    }
    pub fn configure_at(
        &self,
        id: InstrumentId,
        revision: u64,
        settings: Settings,
        activation: Option<i64>,
    ) -> Result<CandleSettings> {
        self.candles(move |w| w.configure(id, revision, settings, activation))
    }
    pub fn import_candles(&self, id: InstrumentId, rows: Vec<Candle>) -> Result<Imported> {
        if rows.len() > self.config.max_batch_rows {
            return Err(StorageError::Limit("batch row limit exceeded"));
        }
        self.candles(move |w| w.import(id, rows))
    }
    pub fn scan_candles(&self, id: InstrumentId, q: Scan) -> Result<Page> {
        self.candles(move |w| {
            let rev = w.catalog.revision(id)?;
            w.books
                .all
                .get(&id)
                .unwrap_or(&Book::default())
                .scan(q, rev, &w.budget)
        })
    }
    pub fn candle_stats(
        &self,
        id: InstrumentId,
        interval: Option<Interval>,
        source: Option<CandleSource>,
    ) -> Result<Stats> {
        self.candles(move |w| {
            w.catalog.metadata(id)?;
            let mut s = Stats {
                input_revision: "0".into(),
                ..Default::default()
            };
            if let Some(b) = w.books.all.get(&id) {
                s.input_revision = b.input.to_string();
                s.retention_blocked = b.blocked;
                s.close_lag_ns = b.last_close_lag.map(|n| n.to_string());
                s.needs_backfill = b.gaps.len() + usize::from(b.paused);
                for r in b.rows.values().map(|w| &w.c).filter(|r| {
                    interval.is_none_or(|i| r.interval == i) && source.is_none_or(|v| v == r.source)
                }) {
                    s.windows += 1;
                    if r.state == Open {
                        s.open += 1
                    } else {
                        s.closed += 1;
                        s.last_close = Some(r.end.to_string())
                    }
                    s.stale += usize::from(r.stale);
                    s.needs_backfill += usize::from(r.reason.as_deref() == Some("needs_backfill"));
                }
                for seg in &b.segments {
                    if interval.is_none_or(|i| i.name() == seg.interval)
                        && source.is_none_or(|v| v == seg.source)
                    {
                        s.physical_versions += seg.committed_rows;
                        s.segments.push(seg.clone())
                    }
                }
            }
            Ok(s)
        })
    }
    pub fn declare_coverage(&self, id: InstrumentId, e: Coverage) -> Result<()> {
        self.candles(move |w| w.cover(id, e))
    }
    pub fn rebuild_candles(
        &self,
        id: InstrumentId,
        d: Interval,
        from: i64,
        to: i64,
        dry_run: bool,
    ) -> Result<Report> {
        self.candles(move |w| w.rebuild(id, d, from, to, dry_run))
    }
}
fn lease(budget: &Arc<MemoryBudget>, t: &Trade) -> Result<Reservation> {
    budget.reserve(
        512usize
            .checked_add(t.trade_id().len() * 2)
            .ok_or(StorageError::Overflow)?,
    )
}
fn allowed(s: &Settings, d: Interval, src: CandleSource) -> bool {
    (if src == Derived {
        derived(s)
    } else {
        matches!(s.mode, Mode::Direct | Mode::Hybrid)
    }) && s.intervals.contains(&d.name())
}
fn bump(c: &mut Candle) -> Result<()> {
    c.revision = next(c.revision)?;
    Ok(())
}
// Keep the proof inside the bounded metadata file. Without a complete proof,
// recovery scans retained input instead of trusting an old derived snapshot.
fn prefixes(catalog: &Catalog, id: InstrumentId) -> Option<Vec<(i64, u64, u64, u64)>> {
    let mut result = Vec::new();
    for g in catalog.entries.iter().filter(|g| g.instrument == id) {
        if result.len() >= 256 {
            return None;
        }
        result.push((
            g.key.partition,
            g.key.sequence,
            g.metadata.generation,
            g.metadata.committed_rows,
        ));
    }
    result.sort_unstable();
    Some(result)
}
impl Writer {
    fn raw_ids(&self, id: InstrumentId) -> Result<ids::Ids> {
        let mut ids = ids::Ids::default();
        let snap = self.capture(id, i64::MIN, i64::MAX)?;
        let mut q = Query {
            from: i64::MIN,
            to: i64::MAX,
            columns: Projection::new(&[
                Column::ExchangeTs,
                Column::ReceiveTs,
                Column::Price,
                Column::Quantity,
                Column::Side,
                Column::TradeId,
                Column::TradeType,
                Column::SequenceId,
            ])?,
            limit: 4096,
            max_bytes: 8388608,
            cursor: None,
        };
        loop {
            let page = snap.scan(q.clone())?;
            for r in page.rows {
                let err = || StorageError::Corrupt("missing replay column");
                let t = Trade::new(
                    Timestamp(r.exchange_ts.ok_or_else(err)?),
                    Timestamp(r.receive_ts.ok_or_else(err)?),
                    FixedPoint(r.price.ok_or_else(err)?),
                    FixedPoint(r.quantity.ok_or_else(err)?),
                    r.side.ok_or_else(err)?,
                    r.trade_id.ok_or_else(err)?,
                    self.config.trades.max_trade_id_bytes as usize,
                )?
                .with_execution(r.execution);
                ids.trim(&self.config, &self.budget, &self.resources)?;
                if !ids.duplicate(&t)? {
                    ids.hot.insert(
                        t.trade_id().to_owned(),
                        (t.clone(), lease(&self.budget, &t)?),
                    );
                }
            }
            if page.next_cursor.is_none() {
                break;
            }
            q.cursor = page.next_cursor;
        }
        Ok(ids)
    }
    pub(super) fn restore_books(&mut self) -> Result<()> {
        let ids: Vec<_> = self
            .catalog
            .all_instruments()
            .map(|(m, _)| m.uuid)
            .collect();
        for id in ids {
            let cfg = self.registry.candles(id, None)?;
            if cfg.revision == 0 {
                continue;
            }
            normalize(
                cfg.settings.clone(),
                self.books.cfg.max_intervals_per_instrument,
            )?;
            let mut b = disk::load(self, id, cfg)?;
            if derived(&b.cfg.settings) && self.books.cfg.enabled {
                let mut changed_from = None;
                {
                    let proof = b.sources.as_deref().unwrap_or_default();
                    for g in self.catalog.entries.iter().filter(|g| g.instrument == id) {
                        let old = proof
                            .iter()
                            .find(|p| p.0 == g.key.partition && p.1 == g.key.sequence);
                        if old.map_or(0, |p| p.3) != g.metadata.committed_rows
                            && let Some(min) = g.metadata.min_exchange_ts
                        {
                            changed_from = Some(min.min(changed_from.unwrap_or(min)));
                        }
                    }
                }
                b.ids = self.raw_ids(id)?;
                if changed_from.is_some() {
                    b.input = next(b.input)?;
                    b.dirty = true;
                }
                let now = self.books.now()?;
                let since = b
                    .cfg
                    .effective_from_ns
                    .as_ref()
                    .and_then(|s| s.parse().ok())
                    .ok_or(StorageError::Corrupt("activation timestamp"))?;
                for d in intervals(&b.cfg.settings)? {
                    let from = b
                        .activated
                        .get(&d.name())
                        .copied()
                        .unwrap_or(d.window(since).ok_or(StorageError::Overflow)?.0);
                    let from = if let Some(ts) = changed_from {
                        from.min(d.window(ts).ok_or(StorageError::Overflow)?.0)
                    } else {
                        from
                    };
                    b.replay(d, from..i64::MAX, now, &self.budget, false, None)?;
                    b.activated.insert(d.name(), from);
                }
                if b.paused {
                    b.paused = false;
                    b.dirty = true;
                }
            }
            self.books.all.insert(id, b);
        }
        Ok(())
    }
    fn configure(
        &mut self,
        id: InstrumentId,
        rev: u64,
        s: Settings,
        activation: Option<i64>,
    ) -> Result<CandleSettings> {
        self.catalog.metadata(id)?;
        let settings = normalize(s, self.books.cfg.max_intervals_per_instrument)?;
        let now = activation.unwrap_or(self.books.now()?);
        let current = self.registry.candles(id, None)?;
        if current.revision != rev {
            return Err(bad("PRECONDITION_FAILED"));
        }
        if current.settings == settings {
            return Ok(current);
        }
        let next_cfg = CandleSettings {
            settings: settings.clone(),
            revision: next(rev)?,
            effective_from_ns: Some(now.to_string()),
        };
        let raw = if derived(&settings) && self.books.cfg.enabled {
            Some(self.raw_ids(id)?)
        } else {
            None
        };
        let mut pending = Book {
            expired: self.books.all.get(&id).and_then(|b| b.expired),
            evidence: self
                .books
                .all
                .get(&id)
                .map(|b| b.evidence.clone())
                .unwrap_or_default(),
            cfg: next_cfg.clone(),
            ids: raw.unwrap_or_default(),
            ..Default::default()
        };
        if derived(&settings) && self.books.cfg.enabled {
            for d in intervals(&settings)? {
                if !allowed(&current.settings, d, Derived) {
                    let (a, z) = d.window(now).ok_or(StorageError::Overflow)?;
                    pending.replay(d, a..z, now, &self.budget, false, None)?;
                }
            }
        }
        let b = self.books.all.entry(id).or_default();
        let mut changed = vec![];
        for (&key, w) in &b.rows {
            if w.c.state == Open
                && !allowed(&settings, key.0, key.2)
                && allowed(&current.settings, key.0, key.2)
            {
                let mut c = w.c.clone();
                if key.2 == Derived {
                    c.state = Closed;
                    c.coverage = Partial;
                    bump(&mut c)?
                } else {
                    c.stale = true
                }
                c.reason = Some("disabled".into());
                changed.push((key, c));
            }
        }
        for (k, v) in &mut pending.rows {
            if let Some(old) = b.rows.get(k) {
                v.c.revision = next(old.c.revision)?
            }
        }
        let publish = if let Some(sink) = &mut self.books.sink {
            let events = changed
                .iter()
                .map(|(_, c)| c)
                .chain(pending.rows.values().map(|w| &w.c))
                .filter(|c| c.source == Derived)
                .map(|c| (0, Change::Derived(c.clone())))
                .collect();
            Some(sink.prepare(id, events)?)
        } else {
            None
        };
        self.registry.candles(id, Some(next_cfg.clone()))?;
        for (k, c) in changed {
            if let Some(w) = b.rows.get_mut(&k) {
                w.c = c
            }
        }
        for d in intervals(&settings)? {
            if !allowed(&current.settings, d, Derived) {
                b.activated
                    .insert(d.name(), d.window(now).ok_or(StorageError::Overflow)?.0);
            }
        }
        self.books.provider.remove(&id);
        b.cfg = next_cfg.clone();
        b.ids = pending.ids;
        b.rows.extend(pending.rows);
        b.leases.extend(pending.leases);
        b.dirty = true;
        self.catalog.advance(id)?;
        if let Some(send) = publish {
            send(1)
        }
        Ok(next_cfg)
    }
    fn import(&mut self, id: InstrumentId, rows: Vec<Candle>) -> Result<Imported> {
        self.catalog.metadata(id)?;
        let now = self.books.now()?;
        let b = self.books.all.get(&id).ok_or(bad("SOURCE_DISABLED"))?;
        let d = rows.first().ok_or(bad("INVALID_REQUEST"))?.interval;
        if !self.books.cfg.enabled || !allowed(&b.cfg.settings, d, Direct) {
            return Err(bad("SOURCE_DISABLED"));
        }
        let mut seen = HashSet::new();
        let mut staged = Update::new();
        let mut leases = HashMap::new();
        let mut result = Imported::default();
        let mut events = vec![];
        for (i, c) in rows.into_iter().enumerate() {
            if c.interval != d || c.source != Direct || c.stale || !seen.insert(c.start) {
                return Err(bad("INVALID_REQUEST"));
            }
            c.validate().map_err(bad)?;
            if self.books.cfg.retention_enabled
                && self
                    .books
                    .cfg
                    .retention_duration
                    .is_some_and(|r| c.end < now.saturating_sub(r.get() as i64))
            {
                return Err(StorageError::OutsideRetention);
            }
            if c.state == Closed && c.end > now {
                return Err(bad("MISALIGNED_WINDOW"));
            }
            if c.reason
                .as_ref()
                .is_some_and(|s| s.trim().is_empty() || s.len() > 256)
            {
                return Err(bad("INVALID_REQUEST"));
            }
            let key = (d, c.start, Direct);
            let outcome = match b.rows.get(&key).map(|w| &w.c) {
                None if c.revision == 1 => {
                    leases.insert(key, self.budget.reserve(2304)?);
                    result.inserted += 1;
                    "inserted"
                }
                Some(old)
                    if c.revision == old.revision && {
                        let mut x = old.clone();
                        x.stale = false;
                        if x.reason.as_deref() == Some("disabled") {
                            x.reason = None
                        }
                        x == c
                    } =>
                {
                    result.unchanged += 1;
                    "unchanged"
                }
                Some(old)
                    if c.revision > old.revision
                        && (old.state == Open || c.state == Closed && c.reason.is_some()) =>
                {
                    result.updated += 1;
                    "updated"
                }
                _ => return Err(bad("REVISION_CONFLICT")),
            };
            if self.books.sink.is_some() {
                events.push((i, Change::Direct(c.clone(), outcome)))
            }
            if outcome != "unchanged" {
                staged.insert(
                    key,
                    Window {
                        c,
                        first: None,
                        last: None,
                    },
                );
            }
        }
        let publish = self.books.prepare(id, events)?;
        if !staged.is_empty() {
            self.catalog.advance(id)?;
            let b = self
                .books
                .all
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            b.rows.extend(staged);
            b.leases.extend(leases);
            b.dirty = true;
        }
        publish(usize::MAX);
        Ok(result)
    }
    pub(super) fn append_events(
        &mut self,
        id: InstrumentId,
        rows: &[Trade],
        elapsed: Duration,
        unix: i64,
    ) -> Result<usize> {
        if let Some(book) = self.books.all.get_mut(&id) {
            book.ids.trim(&self.config, &self.budget, &self.resources)?;
        }
        let Some(b) = self
            .books
            .all
            .get(&id)
            .filter(|b| self.books.cfg.enabled && derived(&b.cfg.settings))
        else {
            let publish = if self.books.sink.is_some() {
                Some(
                    self.books.prepare(
                        id,
                        rows.iter()
                            .cloned()
                            .enumerate()
                            .map(|(i, t)| (i, Change::Trade(t)))
                            .collect(),
                    )?,
                )
            } else {
                None
            };
            let revision = self.books.all.get(&id).map(|b| next(b.input)).transpose()?;
            let r = self.append(id, rows, elapsed, unix);
            let accepted_rows = &rows[..accepted(&r)];
            if !accepted_rows.is_empty()
                && let Some(b) = self.books.all.get_mut(&id)
            {
                b.input = revision.ok_or(StorageError::Unavailable)?;
                if !self.books.cfg.enabled && derived(&b.cfg.settings) {
                    b.paused = true;
                    let earliest = accepted_rows
                        .iter()
                        .map(|t| t.exchange_ts().0)
                        .min()
                        .ok_or(StorageError::Unavailable)?;
                    for d in intervals(&b.cfg.settings)? {
                        let a = d.window(earliest).ok_or(StorageError::Overflow)?.0;
                        b.activated
                            .entry(d.name())
                            .and_modify(|x| *x = (*x).min(a))
                            .or_insert(a);
                    }
                }
                b.dirty = true;
            }
            if let Some(send) = publish {
                send(accepted(&r))
            }
            return r;
        };
        let ds = intervals(&b.cfg.settings)?;
        let now = self.books.now()?;
        let late = b.lateness()?;
        let mut unique = vec![];
        let mut gap = None;
        let mut ids = HashMap::new();
        let mut staged = Update::new();
        let mut leases = BTreeMap::new();
        let mut events = vec![];
        let capture = self.books.sink.is_some();
        let _scratch = self.budget.reserve(
            rows.len()
                .checked_mul(if capture { (ds.len() + 1) * 1800 } else { 256 })
                .ok_or(StorageError::Overflow)?,
        )?;
        for (i, t) in rows.iter().enumerate() {
            if capture {
                events.push((i, Change::Trade(t.clone())))
            }
            if let Some((old, _)) = ids.get(t.trade_id()) {
                if !equal(old, t) {
                    return Err(bad("TRADE_ID_CONFLICT"));
                }
                continue;
            }
            if b.ids.duplicate(t)? {
                continue;
            }
            unique.push(i);
            ids.insert(
                t.trade_id().to_owned(),
                (t.clone(), lease(&self.budget, t)?),
            );
            for &d in &ds {
                let Some(w) = b.stage(
                    &mut staged,
                    &mut leases,
                    &mut gap,
                    (d, t),
                    (now, late),
                    (&self.budget, self.config.trades.max_trade_id_bytes as usize),
                )?
                else {
                    continue;
                };
                if capture {
                    events.push((i, Change::Derived(w.c.clone())))
                }
            }
        }
        let input = next(b.input)?;
        let publish = self.books.prepare(id, events)?;
        let r = self.append(id, rows, elapsed, unix);
        let n = accepted(&r);
        if n > 0 {
            let b = self
                .books
                .all
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            if n < rows.len() {
                let prefix: HashSet<_> = rows[..n].iter().map(Trade::trade_id).collect();
                ids.retain(|k, _| prefix.contains(k.as_str()));
                staged.clear();
                gap = None;
                for i in unique.into_iter().take_while(|i| *i < n) {
                    for &d in &ds {
                        b.stage(
                            &mut staged,
                            &mut leases,
                            &mut gap,
                            (d, &rows[i]),
                            (now, late),
                            (&self.budget, self.config.trades.max_trade_id_bytes as usize),
                        )?;
                    }
                }
                leases.retain(|k, _| staged.contains_key(k));
            }
            if let Some((a, z)) = gap {
                if let Some((lo, hi)) = b.gaps.first_mut() {
                    *lo = a.min(*lo);
                    *hi = z.max(*hi);
                } else {
                    b.gaps.push((a, z));
                }
            }
            b.input = input;
            for k in staged.keys() {
                b.activated
                    .entry(k.0.name())
                    .and_modify(|a| *a = (*a).min(k.1))
                    .or_insert(k.1);
            }
            b.ids.hot.extend(ids);
            b.leases.extend(leases);
            b.rows.extend(staged);
            b.dirty = true;
        }
        publish(n);
        r
    }
}
fn accepted(r: &Result<usize>) -> usize {
    match r {
        Ok(n) | Err(StorageError::PartialWrite { accepted: n, .. }) => *n,
        _ => 0,
    }
}
impl Book {
    fn stage<'a>(
        &self,
        staged: &'a mut Update,
        leases: &mut BTreeMap<Key, Reservation>,
        gap: &mut Option<(i64, i64)>,
        (d, t): (Interval, &Trade),
        (now, late): (i64, i64),
        memory: (&Arc<MemoryBudget>, usize),
    ) -> Result<Option<&'a Window>> {
        let (a, z) = d.window(t.exchange_ts().0).ok_or(StorageError::Overflow)?;
        let key = (d, a, Derived);
        if self.expired.is_some_and(|end| a < end) && !self.rows.contains_key(&key) {
            *gap = Some(match *gap {
                None => (a, z),
                Some((lo, hi)) => (a.min(lo), z.max(hi)),
            });
            return Ok(None);
        }
        if let std::collections::btree_map::Entry::Vacant(slot) = staged.entry(key) {
            let w = if let Some(old) = self.rows.get(&key) {
                old.clone()
            } else {
                if let std::collections::btree_map::Entry::Vacant(slot) = leases.entry(key) {
                    slot.insert(memory.0.reserve(2304 + 2 * memory.1)?);
                }
                let mut w = Window::empty(d, a)?;
                w.c.coverage = self.quality(a, z);
                w
            };
            slot.insert(w);
        }
        let w = staged.get_mut(&key).ok_or(StorageError::Unavailable)?;
        if self.expired.is_some_and(|end| a < end) {
            w.c.stale = true;
            w.c.reason = Some("needs_backfill".into());
            return Ok(None);
        }
        if w.c.state == Closed && w.c.coverage == Complete {
            w.c.coverage = Unverified
        }
        w.apply(t)?;
        if now >= z.checked_add(late).ok_or(StorageError::Overflow)? {
            w.c.state = Closed
        }
        Ok(Some(w))
    }
    fn replay(
        &mut self,
        d: Interval,
        range: std::ops::Range<i64>,
        now: i64,
        budget: &Arc<MemoryBudget>,
        dry: bool,
        sink: Option<(InstrumentId, &mut Box<dyn EventSink>)>,
    ) -> Result<Report> {
        let (a, z) = (range.start, range.end);
        let mut events = vec![];
        let mut out = Report {
            dry_run: dry,
            ..Default::default()
        };
        let mut staged = Update::new();
        let mut leases = HashMap::new();
        let late = self.lateness()?;
        self.ids.visit(|t| {
            let ts = t.exchange_ts().0;
            if ts < a || ts >= z {
                return Ok(());
            }
            let (start, end) = d.window(ts).ok_or(StorageError::Overflow)?;
            if self.expired.is_some_and(|x| start < x) {
                return Ok(());
            }
            let key = (d, start, Derived);
            if let std::collections::btree_map::Entry::Vacant(slot) = staged.entry(key) {
                leases.insert(key, budget.reserve(2304 + 2 * t.trade_id().len())?);
                let mut w = Window::empty(d, start)?;
                w.c.coverage = self.quality(start, end);
                if now >= end.checked_add(late).ok_or(StorageError::Overflow)? {
                    w.c.state = Closed
                }
                slot.insert(w);
            }
            staged
                .get_mut(&key)
                .ok_or(StorageError::Unavailable)?
                .apply(t)?;
            Ok(())
        })?;
        if let Some(expired) = self.expired.filter(|x| a < *x) {
            out.skipped
                .push((a, z.min(expired), "needs_backfill".into()))
        }
        for (k, w) in &mut staged {
            if let Some(old) = self.rows.get(k) {
                w.c.revision = old.c.revision;
                if old.c.state == Closed && old.c.reason.as_deref() != Some("disabled") {
                    w.c.state = Closed
                }
                // Only an explicit coverage update may certify a corrected window.
                if old.c.state == Closed
                    && w.c.coverage == Complete
                    && (old.c.coverage == Unverified || old.c.volume != w.c.volume)
                {
                    w.c.coverage = Unverified;
                }
                if old.c == w.c {
                    continue;
                }
                bump(&mut w.c)?;
            }
            out.changed += 1;
            if !dry && sink.is_some() {
                events.push((0, Change::Derived(w.c.clone())));
            }
        }
        if !dry {
            let publish = match sink {
                Some((id, s)) if !events.is_empty() => Some(s.prepare(id, events)?),
                _ => None,
            };
            self.rows.extend(staged);
            self.leases.extend(leases);
            self.dirty |= out.changed > 0;
            if let Some(send) = publish {
                send(1)
            }
        }
        Ok(out)
    }
}
impl Writer {
    fn cover(&mut self, id: InstrumentId, e: Coverage) -> Result<()> {
        if e.from >= e.to || e.evidence_id.is_empty() || e.evidence_id.len() > 128 {
            return Err(bad("INVALID_REQUEST"));
        }
        let b = self.books.all.get_mut(&id).ok_or(bad("SOURCE_DISABLED"))?;
        if e.input_revision != b.input {
            return Err(bad("REVISION_CONFLICT"));
        }
        if b.evidence.last() == Some(&e) {
            return Ok(());
        }
        if b.evidence.len() >= 128 {
            return Err(StorageError::Limit("coverage history"));
        }
        b.evidence.push(e.clone());
        let mut changes = vec![];
        for (key, w) in &b.rows {
            let c = &w.c;
            if c.source != Derived || c.end <= e.from || c.start >= e.to {
                continue;
            }
            let quality = b.quality(c.start, c.end);
            if quality != c.coverage {
                let mut c = c.clone();
                c.coverage = quality;
                bump(&mut c)?;
                changes.push((*key, c))
            }
        }
        let send = if let Some(sink) = &mut self.books.sink {
            let events = changes
                .iter()
                .map(|(_, c)| (0, Change::Derived(c.clone())))
                .collect();
            match sink.prepare(id, events) {
                Ok(p) => Some(p),
                Err(err) => {
                    b.evidence.pop();
                    return Err(err);
                }
            }
        } else {
            None
        };
        for (k, c) in changes {
            if let Some(w) = b.rows.get_mut(&k) {
                w.c = c
            }
        }
        b.dirty = true;
        self.catalog.advance(id)?;
        if let Some(send) = send {
            send(1)
        }
        Ok(())
    }
    fn rebuild(
        &mut self,
        id: InstrumentId,
        d: Interval,
        a: i64,
        z: i64,
        dry: bool,
    ) -> Result<Report> {
        if a >= z || d.window(a).is_none_or(|x| x.0 != a) || d.window(z).is_none_or(|x| x.0 != z) {
            return Err(bad("MISALIGNED_WINDOW"));
        }
        let now = self.books.now()?;
        let b = self.books.all.get_mut(&id).ok_or(bad("SOURCE_DISABLED"))?;
        if !self.books.cfg.enabled || !allowed(&b.cfg.settings, d, Derived) {
            return Err(bad("SOURCE_DISABLED"));
        }
        let report = b.replay(
            d,
            a..z,
            now,
            &self.budget,
            dry,
            self.books.sink.as_mut().map(|s| (id, s)),
        )?;
        if !dry && report.changed > 0 {
            b.activated
                .entry(d.name())
                .and_modify(|first| *first = (*first).min(a))
                .or_insert(a);
            self.catalog.advance(id)?
        }
        Ok(report)
    }
    pub(super) fn clock_tick(&mut self, elapsed: Duration) -> Result<()> {
        if self.books.last.is_some_and(|t| {
            elapsed.saturating_sub(t).as_nanos() < self.books.cfg.close_tick.get() as u128
        }) {
            return Ok(());
        }
        self.books.last = Some(elapsed);
        let now = self.books.now()?;
        let ids = self.books.all.keys().copied().collect::<Vec<_>>();
        for id in ids {
            let b = self
                .books
                .all
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            if self.books.cfg.retention_enabled
                && let Some(duration) = self.books.cfg.retention_duration
            {
                let cutoff = now.saturating_sub(duration.get() as i64);
                let n = b.rows.len();
                b.rows.retain(|_, w| w.c.end >= cutoff || w.c.state == Open);
                if n != b.rows.len() {
                    b.leases.retain(|k, _| b.rows.contains_key(k));
                    b.dirty = true;
                    self.catalog.advance(id)?;
                }
            }
            if b.segments.iter().any(|s| !s.compressed)
                && elapsed.saturating_sub(b.last_save).as_nanos()
                    >= u128::from(self.books.cfg.compression_delay.get())
            {
                b.dirty = true;
            }
            if !self.books.cfg.enabled {
                continue;
            }
            let late = b.lateness()?;
            let mut staged = vec![];
            let mut events = vec![];
            for (k, w) in &b.rows {
                let c = &w.c;
                if c.state == Open
                    && !c.stale
                    && now >= c.end.checked_add(late).ok_or(StorageError::Overflow)?
                {
                    let mut c = c.clone();
                    if c.source == Direct {
                        c.stale = true
                    } else {
                        c.state = Closed;
                        bump(&mut c)?;
                        if self.books.sink.is_some() {
                            events.push((0, Change::Derived(c.clone())))
                        }
                    }
                    staged.push((*k, c));
                    if staged.len() == 256 {
                        break;
                    }
                }
            }
            if !staged.is_empty() {
                let publish = match self.books.prepare(id, events) {
                    Ok(p) => p,
                    Err(StorageError::Limit(_)) if staged.len() > 1 => {
                        // A timer sweep can exceed an otherwise healthy queue. Make
                        // progress one independent window at a time in that case.
                        staged.truncate(1);
                        let first = &staged[0].1;
                        let retry = if first.source == Derived {
                            vec![(0, Change::Derived(first.clone()))]
                        } else {
                            vec![]
                        };
                        match self.books.prepare(id, retry) {
                            Ok(p) => p,
                            Err(StorageError::Limit(_)) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                    Err(StorageError::Limit(_)) => continue,
                    Err(e) => return Err(e),
                };
                let b = self
                    .books
                    .all
                    .get_mut(&id)
                    .ok_or(StorageError::Unavailable)?;
                for (k, c) in staged {
                    if c.source == Derived {
                        b.last_close_lag = Some(now.saturating_sub(c.end).saturating_sub(late));
                    }
                    if let Some(w) = b.rows.get_mut(&k) {
                        w.c = c
                    }
                }
                b.dirty = true;
                self.catalog.advance(id)?;
                publish(1);
            }
        }
        if self.books.all.values().any(|b| {
            b.dirty
                && elapsed.saturating_sub(b.last_save).as_nanos()
                    >= u128::from(self.config.trades.buffer.flush_interval.get())
        }) {
            self.persist_books(elapsed)?
        }
        Ok(())
    }
    pub(super) fn persist_books(&mut self, elapsed: Duration) -> Result<()> {
        if !self.books.all.values().any(|b| b.dirty) {
            return Ok(());
        }
        self.flush_all(elapsed)?;
        for (&id, b) in &mut self.books.all {
            if b.dirty {
                b.sources = prefixes(&self.catalog, id);
                disk::save(
                    &self.config.storage.data_dir,
                    &self.books.cfg,
                    id,
                    b,
                    &self.budget,
                    elapsed.saturating_sub(b.last_save).as_nanos()
                        >= u128::from(self.books.cfg.compression_delay.get()),
                )?;
                b.last_save = elapsed;
                b.dirty = false
            }
        }
        Ok(())
    }
    pub(super) fn refresh_ids(&mut self, id: InstrumentId) -> Result<()> {
        self.books.provider.remove(&id);
        if let Some(b) = self.books.all.get_mut(&id)
            && derived(&b.cfg.settings)
        {
            b.ids = ids::Ids::default();
            let retained = self.raw_ids(id)?;
            let b = self
                .books
                .all
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            b.ids = retained;
            b.input = next(b.input)?;
            b.sources = prefixes(&self.catalog, id);
            disk::evidence(&self.config.storage.data_dir, id, b)?;
        }
        Ok(())
    }
    pub(super) fn hold(&mut self, id: InstrumentId, max: i64) -> Result<bool> {
        let Some(b) = self.books.all.get_mut(&id) else {
            return Ok(false);
        };
        b.blocked = b.dirty
            || b.paused
            || (!self.books.cfg.enabled && derived(&b.cfg.settings))
            || b.rows.values().any(|w| {
                w.c.source == Derived && (w.c.state == Open || w.c.stale) && w.c.start <= max
            });
        if !b.blocked {
            b.partition_interval = self.books.cfg.partition_interval.get();
            b.expired = Some(b.expired.unwrap_or(i64::MIN).max(max.saturating_add(1)));
            disk::evidence(&self.config.storage.data_dir, id, b)?;
        }
        Ok(b.blocked)
    }
}
/// A provider write counts duplicates in the original input prefix.
#[derive(Debug)]
pub struct IngestResult {
    pub processed: usize,
    pub inserted: usize,
    pub error: Option<StorageError>,
}

impl Writer {
    pub(super) fn ingest(
        &mut self,
        metadata: InstrumentMetadata,
        revision: u64,
        rows: &[Trade],
        elapsed: Duration,
    ) -> Result<IngestResult> {
        self.ensure_available()?;
        let id = metadata.uuid;
        if self.catalog.metadata(id)? != metadata {
            return Err(StorageError::MetadataConflict(id));
        }
        let current = self.registry.candles(id, None)?;
        if current.revision != revision {
            return Err(bad("REVISION_CONFLICT"));
        }
        let now = self.books.now()?;
        if self.config.trades.retention.enabled {
            let cutoff = retention::cutoff(now, self.config.trades.retention.duration.get())?;
            if rows.iter().any(|r| r.exchange_ts().0 < cutoff) {
                return Err(StorageError::OutsideRetention);
            }
        }
        let derived = self.books.cfg.enabled && derived(&current.settings);
        if !derived && !self.books.provider.contains_key(&id) {
            let index = self.raw_ids(id)?;
            self.books.provider.insert(id, index);
        }
        let index = if derived {
            &self
                .books
                .all
                .get(&id)
                .ok_or(StorageError::Unavailable)?
                .ids
        } else {
            let index = self
                .books
                .provider
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            index.trim(&self.config, &self.budget, &self.resources)?;
            index
        };
        let _scratch = self.budget.reserve(
            rows.len()
                .checked_mul(512 + self.config.trades.max_trade_id_bytes as usize)
                .ok_or(StorageError::Overflow)?,
        )?;
        let mut positions = vec![];
        let mut fresh = vec![];
        let mut staged = HashMap::new();
        let mut seen = HashMap::new();
        for (i, t) in rows.iter().enumerate() {
            if let Some(old) = seen.insert(t.trade_id(), t) {
                if !equal(old, t) {
                    return Err(bad("TRADE_ID_CONFLICT"));
                }
                continue;
            }
            if index.duplicate(t)? {
                continue;
            }
            if !derived {
                staged.insert(
                    t.trade_id().to_owned(),
                    (t.clone(), lease(&self.budget, t)?),
                );
            }
            positions.push(i);
            fresh.push(t.clone());
        }
        if fresh.is_empty() {
            return Ok(IngestResult {
                processed: rows.len(),
                inserted: 0,
                error: None,
            });
        }
        let (inserted, error) = match self.append_events(id, &fresh, elapsed, now) {
            Ok(n) => (n, None),
            Err(StorageError::PartialWrite { accepted, source }) => (accepted, Some(*source)),
            Err(e) => return Err(e),
        };
        if !derived {
            let index = self
                .books
                .provider
                .get_mut(&id)
                .ok_or(StorageError::Unavailable)?;
            for t in &fresh[..inserted] {
                if let Some(entry) = staged.remove_entry(t.trade_id()) {
                    index.hot.insert(entry.0, entry.1);
                }
            }
        }
        Ok(IngestResult {
            processed: processed_prefix(&positions, inserted, rows.len()),
            inserted,
            error,
        })
    }
}

fn processed_prefix(positions: &[usize], inserted: usize, total: usize) -> usize {
    positions.get(inserted).copied().unwrap_or(total)
}

#[test]
fn partial_write_counts_interleaved_duplicates() {
    assert_eq!(processed_prefix(&[0, 2], 1, 3), 2);
    assert_eq!(processed_prefix(&[0, 2], 2, 4), 4);
}
