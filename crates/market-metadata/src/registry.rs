use super::*;
use market_types::{CandleSettings, InstrumentMetadata, Scale};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::Write;
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub uuid: String,
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub candles: CandleSettings,
    pub revision: i64,
    pub read_enabled: bool,
    pub write_enabled: bool,
    pub status: String,
}
impl Entry {
    pub fn meta(&self) -> Result<InstrumentMetadata> {
        Ok(InstrumentMetadata {
            uuid: self.uuid.parse()?,
            price_scale: Scale::new(self.price_scale)?,
            quantity_scale: Scale::new(self.quantity_scale)?,
        })
    }
    pub fn new(m: InstrumentMetadata, candles: CandleSettings) -> Self {
        Self {
            uuid: m.uuid.to_string(),
            price_scale: m.price_scale.get(),
            quantity_scale: m.quantity_scale.get(),
            candles,
            revision: 1,
            read_enabled: true,
            write_enabled: true,
            status: "active".into(),
        }
    }
}
const STORE: &str = "SELECT id::text FROM engine.storage_instances WHERE storage_format_version=1";
pub fn check_store(db: &mut Client, store: &str) -> Result<()> {
    ensure!(
        db.query_one(STORE, &[])?.get::<_, String>(0) == store,
        "store identity mismatch"
    );
    Ok(())
}
pub fn store(db: &mut Client, root: &Path, import: bool) -> Result<String> {
    verify(db)?;
    fs::create_dir_all(root)?;
    ensure!(
        import || !root.join(".mdse-importing").try_exists()?,
        "incomplete import"
    );
    let path = root.join(".mdse-instance");
    let mut tx = db.transaction()?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(9485361)")?;
    let existing = tx.query_opt(STORE, &[])?;
    let id = if let Some(row) = existing {
        let md = path.symlink_metadata()?;
        ensure!(md.is_file() && md.len() == 36, "invalid instance marker");
        let id = fs::read_to_string(&path)?;
        ensure!(row.get::<_, String>(0) == id, "foreign store");
        id
    } else {
        ensure!(
            !path.try_exists()? && (import || fs::read_dir(root)?.next().is_none()),
            "nonempty root needs explicit migration"
        );
        let id = Uuid::now_v7().to_string();
        tx.execute("INSERT INTO engine.storage_instances(id,name,storage_format_version) VALUES($1::text::uuid,'MDSE',1)",&[&id])?;
        let tmp = root.join(".mdse-instance.tmp");
        let mut file = fs::File::create_new(&tmp)?;
        file.write_all(id.as_bytes())?;
        file.sync_all()?;
        fs::rename(tmp, path)?;
        fs::File::open(root)?.sync_all()?;
        id
    };
    tx.commit()?;
    Ok(id)
}

pub fn load(db: &mut Client, max: usize) -> Result<Vec<(Entry, bool, i64)>> {
    let mut tx = db.transaction()?;
    tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
    let mut entries = Vec::new();
    let mut cursor = Uuid::nil().to_string();
    loop {
        let rows=tx.query("SELECT r.instrument_id::text, r.price_scale,r.quantity_scale,r.revision,r.read_enabled,r.write_enabled,r.status,
 h.new_value::text,r.revision IS DISTINCT FROM r.applied_revision,c.mode,c.revision,c.effective_from_ns,
 ARRAY(SELECT interval_code FROM engine.candle_intervals a WHERE a.instrument_id=r.instrument_id AND a.enabled ORDER BY interval_code),
 h.apply_state,c.allowed_lateness_ns
 FROM engine.instrument_registry r
 LEFT JOIN engine.candle_settings c ON c.instrument_id=r.instrument_id
 LEFT JOIN engine.configuration_history h ON h.instrument_id=r.instrument_id AND h.revision=r.revision
 WHERE r.instrument_id>$1::text::uuid ORDER BY r.instrument_id LIMIT 256",&[&cursor])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            ensure!(entries.len() < max, "registry memory budget");
            let e: Entry = serde_json::from_str(row.try_get(7)?)?;
            cursor = row.try_get(0)?;
            ensure!(
                e.uuid == cursor
                    && i16::from(e.price_scale) == row.try_get::<_, i16>(1)?
                    && i16::from(e.quantity_scale) == row.try_get::<_, i16>(2)?
                    && e.revision == row.try_get::<_, i64>(3)?
                    && e.read_enabled == row.try_get::<_, bool>(4)?
                    && e.write_enabled == row.try_get::<_, bool>(5)?
                    && e.status == row.try_get::<_, String>(6)?,
                "inconsistent registry"
            );
            e.meta()?;
            let dirty: bool = row.try_get(8)?;
            let mut intervals = e.candles.settings.intervals.clone();
            intervals.sort();
            let stamp = e
                .candles
                .effective_from_ns
                .as_deref()
                .map(str::parse::<i64>)
                .transpose()?;
            ensure!(
                row.try_get::<_, String>(9)?
                    == serde_json::to_value(&e.candles.settings.mode)?
                        .as_str()
                        .context("mode")?
                    && row.try_get::<_, i64>(10)? == i64::try_from(e.candles.revision)?
                    && row.try_get::<_, Option<i64>>(11)? == stamp
                    && row.try_get::<_, Vec<String>>(12)? == intervals
                    && row.try_get::<_, String>(13)? == if dirty { "pending" } else { "applied" },
                "inconsistent configuration"
            );
            entries.push((e, dirty, row.try_get(14)?));
        }
    }
    tx.commit()?;
    Ok(entries)
}
pub fn stage(
    db: &mut Client,
    store: &str,
    old: Option<&Entry>,
    e: &Entry,
    kind: &str,
    lateness: i64,
) -> Result<String> {
    let mut tx = db.transaction()?;
    let id = &e.uuid;
    let operation = Uuid::now_v7().to_string();
    let next = serde_json::to_string(e)?;
    let previous = old.map(serde_json::to_string).transpose()?;
    let changed = if let Some(prev) = old {
        tx.execute("UPDATE engine.instrument_registry SET revision=$2,read_enabled=$3,write_enabled=$4,status=$5,updated_at=now(),
 archived_at=CASE WHEN $5='archived' THEN now() END WHERE instrument_id=$1::text::uuid AND revision=$6 AND applied_revision=revision AND storage_instance_id=$7::text::uuid",
 &[id,&e.revision,&e.read_enabled,&e.write_enabled,&e.status,&prev.revision,&store])?
    } else {
        if kind != "import" {
            let available=tx.query_opt("SELECT l.provider_price_scale=$2 AND l.provider_quantity_scale=$3 AND l.registration_status NOT IN ('conflict','unsupported') AND i.status='active' AND i.is_tradable AND f.enabled AND p.enabled AND (l.supports_live OR l.supports_history) FROM catalog.instrument_listings l JOIN catalog.instruments i ON i.id=l.instrument_id JOIN catalog.feeds f ON f.id=l.feed_id JOIN catalog.providers p ON p.id=f.provider_id WHERE l.id=$1::text::uuid FOR SHARE OF l",&[id,&i16::from(e.price_scale),&i16::from(e.quantity_scale)])?;
            ensure!(
                available.is_none_or(|row| row.get::<_, Option<bool>>(0) == Some(true)),
                "revision conflict"
            );
        }
        tx.execute("INSERT INTO engine.instrument_registry(instrument_id,storage_instance_id,listing_id,price_scale,quantity_scale)
 SELECT $1::text::uuid,$2::text::uuid,(SELECT id FROM catalog.instrument_listings WHERE id=$1::text::uuid),$3,$4 ON CONFLICT DO NOTHING",
 &[id,&store,&i16::from(e.price_scale),&i16::from(e.quantity_scale)])?
    };
    ensure!(changed == 1, "revision conflict");
    let cfg = &e.candles;
    let activation = cfg
        .effective_from_ns
        .as_deref()
        .map(str::parse::<i64>)
        .transpose()?;
    if old.is_none_or(|o| o.candles != *cfg) {
        let mode = serde_json::to_value(&cfg.settings.mode)?;
        let rev = i64::try_from(cfg.revision)?;
        tx.execute("INSERT INTO engine.candle_settings(instrument_id,mode,allowed_lateness_ns,revision,effective_from_ns)
 VALUES($1::text::uuid,$2,$3,$4,$5) ON CONFLICT(instrument_id) DO UPDATE SET mode=excluded.mode,allowed_lateness_ns=excluded.allowed_lateness_ns,
 revision=excluded.revision,effective_from_ns=excluded.effective_from_ns,updated_at=now()", &[id,&mode.as_str().context("mode")?,&lateness,&rev,&activation])?;
        tx.execute("UPDATE engine.candle_intervals SET enabled=false,disabled_at=now(),revision=$2 WHERE instrument_id=$1::text::uuid AND enabled AND NOT (interval_code=ANY($3))",&[id,&rev,&cfg.settings.intervals])?;
        tx.execute("INSERT INTO engine.candle_intervals(instrument_id,interval_code,revision) SELECT $1::text::uuid,unnest($2::text[]),$3
 ON CONFLICT(instrument_id,interval_code) DO UPDATE SET enabled=true,disabled_at=NULL,enabled_at=CASE WHEN engine.candle_intervals.enabled THEN engine.candle_intervals.enabled_at ELSE now() END,revision=excluded.revision",&[id,&cfg.settings.intervals,&rev])?;
    }
    tx.execute("INSERT INTO engine.configuration_history(instrument_id,configuration_type,revision,previous_value,new_value,operation_id,activation_ns,apply_state)
 VALUES($1::text::uuid,$2,$3,$4::text::jsonb,$5::text::jsonb,$6::text::uuid,$7,'pending')",&[id,&kind,&e.revision,&previous,&next,&operation,&activation])?;
    tx.commit().map_err(|_| CommitUnknown(operation.clone()))?;
    Ok(operation)
}
pub fn applied(db: &mut Client, e: &Entry) -> Result<()> {
    let mut tx = db.transaction()?;
    ensure!(tx.execute("UPDATE engine.instrument_registry SET applied_revision=revision WHERE instrument_id=$1::text::uuid AND revision=$2",&[&e.uuid,&e.revision])?==1,"revision conflict");
    ensure!(tx.execute("UPDATE engine.configuration_history SET apply_state='applied',applied_at=now() WHERE instrument_id=$1::text::uuid AND revision=$2",&[&e.uuid,&e.revision])?==1,"history");
    tx.commit()?;
    Ok(())
}

#[derive(Debug)]
pub struct CommitUnknown(pub String);
impl std::fmt::Display for CommitUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("metadata commit outcome unknown")
    }
}
impl std::error::Error for CommitUnknown {}
