use super::*;
use anyhow::{Context, ensure};
use market_metadata::{
    Pool,
    registry::{self, Entry},
};
use market_storage::{DurationNs, RegistrySnapshot, engine::candles::normalize};
use market_types::{CandleSettings, InstrumentId, InstrumentMetadata, Settings};
use std::collections::HashMap;
use std::sync::atomic::AtomicI64;
use std::sync::{Mutex, RwLock};
type Slot = Arc<tokio::sync::RwLock<Option<Entry>>>;
pub(super) struct Control {
    online: AtomicBool,
    last: AtomicI64,
    unresolved: AtomicI64,
    errors: AtomicI64,
    success: AtomicI64,
    load_us: u128,
    pool: Pool,
    store: String,
    entries: RwLock<HashMap<InstrumentId, Slot>>,
    pending: Mutex<Vec<Entry>>,
    max: usize,
    budget: Mutex<Option<MemoryLease>>,
}
fn invalid() -> Failure {
    Failure::invalid("INVALID_REQUEST")
}
fn busy<T>(_: T) -> Failure {
    Failure::unavailable()
}
fn conflict() -> Failure {
    Failure::new(
        StatusCode::CONFLICT,
        "REVISION_CONFLICT",
        "Metadata conflict",
    )
}
fn missing() -> Failure {
    Failure::new(StatusCode::NOT_FOUND, "NOT_FOUND", "Unknown resource")
}
fn now() -> Result<i64, Failure> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(busy)?
        .as_nanos()
        .try_into()
        .map_err(busy)
}
pub(super) fn access(
    state: &AppState,
    id: InstrumentId,
    write: bool,
) -> Result<Option<tokio::sync::OwnedRwLockReadGuard<Option<Entry>>>, Failure> {
    let Some(c) = &state.metadata else {
        return Ok(None);
    };
    let slot = c.entries.read().map_err(busy)?.get(&id).cloned();
    if let Some(slot) = slot {
        let guard = slot.try_read_owned().map_err(busy)?;
        let e = guard.as_ref().ok_or_else(Failure::unavailable)?;
        if e.status != "active"
            || !(if write {
                e.write_enabled
            } else {
                e.read_enabled
            })
        {
            return Err(conflict());
        }
        return Ok(Some(guard));
    }
    Ok(None)
}
impl Control {
    pub(super) fn bootstrap(pool: Pool, c: &Config) -> anyhow::Result<(Self, RegistrySnapshot)> {
        let start = Instant::now();
        let max =
            (usize::try_from(c.storage.memory_budget_mb)? * 1024 * 1024 / 16 / 2048).min(100_000);
        let root = std::path::Path::new(&c.storage.data_dir);
        let (store, rows) = pool.with(|db| {
            let store = registry::store(db, root, false)?;
            Ok((store, registry::load(db, max)?))
        })?;
        let mut entries = HashMap::new();
        let mut pending = Vec::new();
        let mut snapshot = RegistrySnapshot::new();
        for (e, dirty, late) in rows {
            ensure!(
                i64::try_from(
                    DurationNs::try_from(e.candles.settings.allowed_lateness.clone())?.get()
                )? == late,
                "inconsistent lateness"
            );
            let m = e.meta()?;
            ensure!(
                normalize(
                    e.candles.settings.clone(),
                    c.datasets.candles.max_intervals_per_instrument
                )? == e.candles.settings,
                "invalid registry"
            );
            snapshot.insert(m.uuid, (m, e.candles.clone()));
            if dirty {
                pending.push(e.clone());
            }
            entries.insert(m.uuid, Arc::new(tokio::sync::RwLock::new(Some(e))));
        }
        for path in ["datasets/trades/layout_v1", "datasets/candles/layout_v1"] {
            let dir = root.join(path);
            if dir.try_exists()? {
                for r in std::fs::read_dir(dir)? {
                    let path = r?.path();
                    if path.is_dir() && !path.to_string_lossy().ends_with(".tmp") {
                        let id = path
                            .file_name()
                            .and_then(|v| v.to_str())
                            .context("invalid directory")?
                            .parse::<InstrumentId>()?;
                        ensure!(
                            entries.contains_key(&id)
                                && !path.join("metadata.toml").try_exists()?,
                            "unexpected legacy directory"
                        );
                    }
                }
            }
        }
        Ok((
            Self {
                online: AtomicBool::new(true),
                last: AtomicI64::new(-1),
                unresolved: AtomicI64::new(0),
                errors: AtomicI64::new(0),
                success: AtomicI64::new(0),
                load_us: start.elapsed().as_micros(),
                pool,
                store,
                entries: RwLock::new(entries),
                pending: Mutex::new(pending),
                max,
                budget: Mutex::new(None),
            },
            snapshot,
        ))
    }
    pub(super) fn finish_start(&self, engine: &StorageEngine) -> anyhow::Result<()> {
        *self.budget.lock().map_err(|_| anyhow::anyhow!("budget"))? =
            Some(engine.reserve_memory(self.max * 2048)?);
        self.pool.with(|db| {
            for e in self
                .pending
                .lock()
                .map_err(|_| anyhow::anyhow!("pending"))?
                .drain(..)
            {
                registry::applied(db, &e)?;
            }
            db.execute(
                "UPDATE engine.storage_instances SET last_started_at=now() WHERE id=$1::text::uuid",
                &[&self.store],
            )?;
            Ok(())
        })
    }
    fn reconcile(&self, state: &AppState) -> anyhow::Result<()> {
        let refreshed = self.pool.with(|db| {
            market_metadata::verify(db)?;
            if let Err(e) = registry::check_store(db, &self.store) {
                if e.to_string() == "store identity mismatch" {
                    state.ready.store(false, Ordering::Release);
                }
                return Err(e);
            }
            let rev: i64 = db
                .query_one(
                    "SELECT coalesce(max(id),0) FROM engine.configuration_history",
                    &[],
                )?
                .try_get(0)?;
            if self.online.load(Ordering::Acquire)
                && self.last.load(Ordering::Acquire) == rev
                && self.unresolved.load(Ordering::Acquire) == 0
            {
                return Ok(None);
            }
            Ok(Some((rev, registry::load(db, self.max)?)))
        })?;
        let Some((rev, rows)) = refreshed else {
            return Ok(());
        };
        let mut retry = 0;
        for (entry, dirty, late) in rows {
            ensure!(
                i64::try_from(
                    DurationNs::try_from(entry.candles.settings.allowed_lateness.clone())?.get()
                )? == late,
                "inconsistent lateness"
            );
            let m = entry.meta()?;
            let slot = self
                .slot(m.uuid)
                .map_err(|_| anyhow::anyhow!("unknown registry entry"))?;
            let Ok(mut lock) = slot.try_write() else {
                retry += 1;
                continue;
            };
            if lock.as_ref() == Some(&entry) {
                continue;
            }
            if lock.as_ref().is_some_and(|e| e.revision > entry.revision) {
                // A concurrent commit may have advanced the local revision after our snapshot.
                let current=self.pool.with(|db|Ok(db.query_one("SELECT revision FROM engine.instrument_registry WHERE instrument_id=$1::text::uuid",&[&entry.uuid])?.try_get::<_,i64>(0)?))?;
                if lock.as_ref().is_some_and(|e| e.revision > current) {
                    state.ready.store(false, Ordering::Release);
                    anyhow::bail!("registry rollback");
                }
                continue;
            }
            *lock = None;
            let result = (|| -> anyhow::Result<()> {
                let activation = entry
                    .candles
                    .effective_from_ns
                    .as_deref()
                    .map(str::parse)
                    .transpose()?;
                if state.engine.instrument_metadata(m.uuid).is_err() {
                    state
                        .engine
                        .register_at(m, entry.candles.settings.clone(), activation)?;
                }
                ensure!(
                    state.engine.instrument_metadata(m.uuid)? == m,
                    "inconsistent scales"
                );
                let local = state.engine.candle_settings(m.uuid)?;
                if local.revision < entry.candles.revision {
                    state.engine.configure_at(
                        m.uuid,
                        local.revision,
                        entry.candles.settings.clone(),
                        activation,
                    )?;
                }
                ensure!(
                    state.engine.candle_settings(m.uuid)? == entry.candles,
                    "activation conflict"
                );
                if dirty {
                    self.pool.with(|db| registry::applied(db, &entry))?;
                }
                Ok(())
            })();
            if result.is_ok() {
                *lock = Some(entry);
            } else {
                retry += 1;
            }
        }
        self.unresolved.store(retry, Ordering::Release);
        self.last.store(rev, Ordering::Release);
        Ok(())
    }
    pub(super) fn metrics(&self) -> String {
        let count = self.entries.read().map_or(0, |m| m.len());
        format!(
            "mdse_metadata_up {}\nmdse_registry_entries {count}\nmdse_registry_reserved_bytes {}\nmdse_registry_pending {}\nmdse_metadata_errors_total {}\nmdse_metadata_last_success_ns {}\nmdse_registry_load_us {}\n",
            u8::from(self.online.load(Ordering::Acquire)),
            self.max * 2048,
            self.unresolved.load(Ordering::Acquire),
            self.errors.load(Ordering::Relaxed),
            self.success.load(Ordering::Relaxed),
            self.load_us
        )
    }
    fn slot(&self, id: InstrumentId) -> Result<Slot, Failure> {
        self.entries
            .read()
            .map_err(busy)?
            .get(&id)
            .cloned()
            .ok_or_else(missing)
    }
    fn change<T>(
        &self,
        slot: &mut Option<Entry>,
        new: Entry,
        kind: &str,
        activate: impl FnOnce() -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        let late = i64::try_from(
            DurationNs::try_from(new.candles.settings.allowed_lateness.clone())
                .map_err(busy)?
                .get(),
        )
        .map_err(busy)?;
        let pending = |operation: &str| {
            let mut failure = Failure::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "METADATA_PENDING",
                "Check configuration history",
            );
            failure.body.operation_id = Some(operation.to_owned());
            failure
        };
        let operation = self
            .pool
            .with(|db| registry::stage(db, &self.store, slot.as_ref(), &new, kind, late))
            .map_err(|e| {
                if let Some(unknown) = e.downcast_ref::<registry::CommitUnknown>() {
                    self.unresolved.fetch_add(1, Ordering::Release);
                    *slot = None;
                    pending(&unknown.0)
                } else if e.to_string() == "revision conflict" {
                    conflict()
                } else {
                    busy(e)
                }
            })?;
        self.unresolved.fetch_add(1, Ordering::Release);
        *slot = None;
        let result = activate().map_err(|_| pending(&operation))?;
        self.pool
            .with(|db| registry::applied(db, &new))
            .map_err(|_| pending(&operation))?;
        *slot = Some(new);
        self.unresolved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some((n - 1).max(0))
            })
            .ok();
        Ok(result)
    }
    pub(super) fn validate_listing(&self, id: &str, price: u8, qty: u8) -> Result<(), Failure> {
        let row=self.pool.with(|db|Ok(db.query_opt("SELECT l.provider_price_scale=$2 AND l.provider_quantity_scale=$3 AND l.registration_status NOT IN ('conflict','unsupported') AND i.status='active' AND i.is_tradable AND f.enabled AND p.enabled AND (l.supports_live OR l.supports_history) FROM catalog.instrument_listings l JOIN catalog.instruments i ON i.id=l.instrument_id JOIN catalog.feeds f ON f.id=l.feed_id JOIN catalog.providers p ON p.id=f.provider_id WHERE l.id::text=$1",&[&id,&i16::from(price),&i16::from(qty)])?)).map_err(busy)?.ok_or_else(missing)?;
        if row.try_get::<_, Option<bool>>(0).map_err(busy)? != Some(true) {
            return Err(conflict());
        }
        Ok(())
    }
    pub(super) fn register(
        &self,
        s: &AppState,
        m: InstrumentMetadata,
        settings: Option<Settings>,
    ) -> Result<Registration, Failure> {
        let slot = {
            let mut map = self.entries.write().map_err(busy)?;
            if map.len() >= self.max && !map.contains_key(&m.uuid) {
                return Err(Failure::limit());
            }
            map.entry(m.uuid).or_default().clone()
        };
        let mut lock = slot.try_write().map_err(busy)?;
        if let Some(e) = lock.as_ref() {
            if m != e.meta().map_err(busy)?
                || settings.as_ref().is_some_and(|v| v != &e.candles.settings)
            {
                return Err(conflict());
            }
            return Ok(Registration::Existing);
        }
        let settings = settings.unwrap_or_default();
        let stamp = now()?;
        let cfg = if settings == Settings::default() {
            CandleSettings::default()
        } else {
            CandleSettings {
                revision: 1,
                settings: settings.clone(),
                effective_from_ns: Some(stamp.to_string()),
            }
        };
        self.change(&mut lock, Entry::new(m, cfg), "registration", || {
            Ok(s.engine.register_at(m, settings, Some(stamp))?)
        })
    }
    pub(super) fn configure(
        &self,
        s: &AppState,
        id: InstrumentId,
        rev: u64,
        settings: Settings,
    ) -> Result<CandleSettings, Failure> {
        let slot = self.slot(id)?;
        let mut lock = slot.try_write().map_err(busy)?;
        let mut e = lock.clone().ok_or_else(Failure::unavailable)?;
        if rev != e.candles.revision {
            return Err(candles::failure("PRECONDITION_FAILED"));
        }
        let settings = normalize(
            settings,
            s.config.datasets.candles.max_intervals_per_instrument,
        )?;
        if settings == e.candles.settings {
            return Ok(e.candles);
        }
        let stamp = now()?;
        e.revision = e.revision.checked_add(1).ok_or_else(conflict)?;
        e.candles = CandleSettings {
            revision: rev
                .checked_add(1)
                .filter(|r| *r <= 9_007_199_254_740_991)
                .ok_or_else(conflict)?,
            settings: settings.clone(),
            effective_from_ns: Some(stamp.to_string()),
        };
        self.change(&mut lock, e, "candles", || {
            Ok(s.engine.configure_at(id, rev, settings, Some(stamp))?)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn route(
        &self,
        state: &AppState,
        g: &Arc<Guard>,
        method: &str,
        path: &str,
        raw: Option<&str>,
        tag: Option<&str>,
        body: &[u8],
    ) -> Option<Result<Response, Failure>> {
        let path = path.strip_prefix("/api/v1/")?;
        let parts: Vec<_> = path.split('/').collect();
        match parts.as_slice() {
            ["instruments"]
                if method == "GET"
                    && raw.is_some_and(|s| {
                        s.split('&')
                            .any(|p| !p.starts_with("limit=") && !p.starts_with("cursor="))
                    }) => {}
            ["instruments", _, "settings"] | ["instruments", _, "configuration-history"] => {}
            ["instruments", _, "candles"] if method == "GET" => {}
            ["instruments", _] if method == "PATCH" || raw.is_some() => {}
            [
                "providers" | "exchanges" | "assets" | "asset-classes" | "asset-kinds"
                | "asset-sub-kinds" | "instrument-types" | "issuers" | "catalog" | "collection"
                | "sync",
                ..,
            ] => {}
            _ => return None,
        }
        Some((|| {
            if !state.ready.load(Ordering::Acquire) {
                return Err(Failure::unavailable());
            }
            let mut status = StatusCode::OK;
            let etag;
            let result = if parts[0] == "instruments"
                && matches!(parts.last(), Some(&"settings" | &"candles"))
                || method == "PATCH" && matches!(parts.as_slice(), ["instruments", _])
            {
                if raw.is_some() {
                    return Err(invalid());
                }
                let slot = self.slot(id(parts[1])?)?;
                let mut lock = slot.try_write().map_err(busy)?;
                let mut e = lock.clone().ok_or_else(Failure::unavailable)?;
                if method == "GET" && parts[2] == "candles" {
                    return candles::etag(
                        encoded(state, g.clone(), status, &e.candles)?,
                        e.candles.revision,
                    );
                }
                if method != "GET" {
                    let tag = tag.ok_or_else(|| {
                        Failure::new(
                            StatusCode::PRECONDITION_REQUIRED,
                            "PRECONDITION_REQUIRED",
                            "If-Match required",
                        )
                    })?;
                    if tag != format!("\"{}\"", e.revision) {
                        return Err(candles::failure("PRECONDITION_FAILED"));
                    }
                    let v: Value = json_body(body)?;
                    let obj = v.as_object().ok_or_else(invalid)?;
                    if method == "PATCH" && parts.len() == 2 && obj.len() == 1 {
                        let val = v["status"]
                            .as_str()
                            .filter(|s| matches!(*s, "archived" | "active"))
                            .ok_or_else(invalid)?;
                        e.status = val.into();
                    } else if method == "PUT" && parts.len() == 3 && obj.len() == 2 {
                        e.read_enabled = v["read_enabled"].as_bool().ok_or_else(invalid)?;
                        e.write_enabled = v["write_enabled"].as_bool().ok_or_else(invalid)?;
                    } else {
                        return Err(invalid());
                    }
                    if lock.as_ref() != Some(&e) {
                        e.revision = e.revision.checked_add(1).ok_or_else(conflict)?;
                        self.change(&mut lock, e.clone(), "settings", || Ok(()))?;
                    }
                }
                etag = Some(e.revision as u64);
                json!({"revision":e.revision,"status":e.status,"read_enabled":e.read_enabled,"write_enabled":e.write_enabled})
            } else {
                let input = if body.is_empty() {
                    Value::Null
                } else {
                    json_body(body)?
                };
                let pairs = serde_urlencoded::from_str::<Vec<(String, String)>>(raw.unwrap_or(""))
                    .map_err(|_| invalid())?;
                let mut query = market_metadata::api::Query::new();
                for (k, v) in pairs {
                    if query.insert(k, v).is_some() {
                        return Err(invalid());
                    }
                }
                let response = self
                    .pool
                    .with(|db| market_metadata::api::handle(db, method, &parts, &query, tag, input))
                    .map_err(|e| match e.to_string().as_str() {
                        "invalid" => invalid(),
                        "missing" => missing(),
                        "conflict" => conflict(),
                        "stale" => {
                            Failure::new(StatusCode::CONFLICT, "CURSOR_STALE", "Stale cursor")
                        }
                        "precondition" => candles::failure("PRECONDITION_FAILED"),
                        "required" => Failure::new(
                            StatusCode::PRECONDITION_REQUIRED,
                            "PRECONDITION_REQUIRED",
                            "If-Match required",
                        ),
                        "limit" | "pool full" => Failure::limit(),
                        _ if e
                            .downcast_ref::<market_metadata::postgres::Error>()
                            .and_then(|e| e.code())
                            .is_some_and(|c| matches!(c.code(), "40001" | "23505" | "40P01")) =>
                        {
                            conflict()
                        }
                        _ if e
                            .downcast_ref::<market_metadata::postgres::Error>()
                            .and_then(|e| e.code())
                            .is_some_and(|c| {
                                c.code().starts_with("23") || c.code().starts_with("22")
                            }) =>
                        {
                            Failure::new(
                                StatusCode::UNPROCESSABLE_ENTITY,
                                "INVALID_METADATA",
                                "Invalid metadata",
                            )
                        }
                        _ => busy(e),
                    })?;
                status = StatusCode::from_u16(response.0).map_err(busy)?;
                etag = response.1.get("revision").and_then(Value::as_u64);
                response.1
            };
            let mut r = encoded(state, g.clone(), status, &result)?;
            if matches!(status, StatusCode::CREATED | StatusCode::ACCEPTED)
                && let Some(id) = result.get("id")
            {
                let base = if parts.starts_with(&["sync", "jobs"]) {
                    "sync/jobs"
                } else {
                    path
                };
                let location = format!("/api/v1/{base}/{}", id.to_string().trim_matches('"'));
                r.headers_mut()
                    .insert(header::LOCATION, location.parse().map_err(busy)?);
            }
            if let Some(n) = etag {
                r = candles::etag(r, n)?;
            }
            Ok(r)
        })())
    }
}

pub(crate) fn monitor(state: &Arc<AppState>) {
    let weak = Arc::downgrade(state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            let Some(state) = weak.upgrade() else {
                break;
            };
            if !state.ready.load(Ordering::Acquire) {
                break;
            }
            if tokio::task::spawn_blocking(move || {
                if let Some(ctrl) = &state.metadata {
                    let ok = ctrl.reconcile(&state).is_ok();
                    ctrl.online.store(ok, Ordering::Release);
                    if ok {
                        ctrl.success
                            .store(now().unwrap_or_default(), Ordering::Relaxed);
                    } else {
                        ctrl.errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
            .await
            .is_err()
            {
                break;
            }
        }
    });
}
