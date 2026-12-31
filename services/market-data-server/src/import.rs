//! Offline conversion of an operator-provided M10 snapshot into a new data root.
use anyhow::{Result, ensure};
use market_metadata::registry::{self, Entry};
use market_storage::{DurationNs, engine::candles::normalize};
use market_types::{CandleSettings, InstrumentMetadata, Scale};
use std::{fs, path::Path};
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Legacy {
    metadata_version: u32,
    uuid: String,
    price_scale: u8,
    quantity_scale: u8,
    candles: Option<CandleSettings>,
}
fn copy(src: &Path, dst: &Path, depth: u8) -> Result<()> {
    ensure!(depth < 32, "unexpected layout");
    fs::create_dir(dst)?;
    for item in fs::read_dir(src)? {
        let item = item?;
        let ty = item.file_type()?;
        let target = dst.join(item.file_name());
        if ty.is_dir() {
            copy(&item.path(), &target, depth + 1)?;
        } else {
            ensure!(ty.is_file(), "unsupported filesystem entry");
            fs::copy(item.path(), target)?;
        }
    }
    Ok(())
}
pub fn run(src: &Path, target: Option<&Path>) -> Result<()> {
    let src = src.canonicalize()?;
    ensure!(!src.join(".mdse-instance").try_exists()?, "already M11");
    let lock = fs::File::open(src.join(".engine.lock"))?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("source is in use"))?;
    let layout = Path::new("datasets/trades/layout_v1");
    let mut db = market_metadata::connect("MDSE_DATABASE_URL")?;
    market_metadata::verify(&mut db)?;
    let resume = target.is_some_and(|p| p.join(".mdse-importing").is_file());
    let bound = db
        .query_opt("SELECT 1 FROM engine.storage_instances LIMIT 1", &[])?
        .is_some();
    ensure!(!bound || resume, "target database already bound");
    ensure!(
        src.join(layout).join("layout.toml").is_file(),
        "missing layout"
    );
    let mut entries = vec![];
    for dir in fs::read_dir(src.join(layout))? {
        let dir = dir?;
        if dir.file_name() == "layout.toml" {
            continue;
        }
        let path = dir.path().join("metadata.toml");
        let meta = path.symlink_metadata()?;
        ensure!(
            dir.file_type()?.is_dir()
                && meta.is_file()
                && meta.len() <= 65536
                && entries.len() < 100000,
            "unexpected instrument"
        );
        let file: Legacy = toml::from_str(&fs::read_to_string(path)?)?;
        ensure!(
            file.metadata_version == 2 && dir.file_name() == file.uuid.as_str(),
            "unexpected metadata version or UUID"
        );
        let m = InstrumentMetadata {
            uuid: file.uuid.parse()?,
            price_scale: Scale::new(file.price_scale)?,
            quantity_scale: Scale::new(file.quantity_scale)?,
        };
        let candles = file.candles.unwrap_or_default();
        ensure!(
            normalize(candles.settings.clone(), 256)? == candles.settings,
            "invalid settings"
        );
        if let Some(t) = &candles.effective_from_ns {
            t.parse::<i64>()?;
        }
        let late =
            i64::try_from(DurationNs::try_from(candles.settings.allowed_lateness.clone())?.get())?;
        let e = Entry::new(m, candles);
        ensure!(
            db.query_opt(
                "SELECT id FROM instruments WHERE id=$1 AND (ps<>$2 OR qs<>$3)",
                &[
                    &e.uuid,
                    &i32::from(e.price_scale),
                    &i32::from(e.quantity_scale)
                ]
            )?
            .is_none(),
            "scale conflict"
        );
        entries.push((e, late));
    }
    entries.sort_by(|a, b| a.0.uuid.cmp(&b.0.uuid));
    for row in db.query(
        "SELECT id FROM instruments WHERE registration='ready' LIMIT 100001",
        &[],
    )? {
        let id: String = row.try_get(0)?;
        ensure!(
            entries.binary_search_by(|(e, _)| e.uuid.cmp(&id)).is_ok(),
            "ready listing lacks metadata"
        );
    }
    println!("validated {} instruments", entries.len());
    if let Some(dst) = target {
        ensure!(
            (resume || !dst.try_exists()?)
                && !dst
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."))
                    .canonicalize()?
                    .starts_with(&src),
            "target must be new and outside source"
        );
        let checkpoint = dst.join(".mdse-importing");
        let signature = market_metadata::digest(&serde_json::to_string(&(&src, &entries))?);
        if resume {
            ensure!(
                dst.symlink_metadata()?.is_dir()
                    && checkpoint.symlink_metadata()?.is_file()
                    && fs::read_to_string(&checkpoint)? == signature,
                "snapshot changed"
            );
        } else {
            copy(&src, dst, 0)?;
            fs::write(&checkpoint, signature)?;
            fs::File::open(&checkpoint)?.sync_all()?;
        }
        let target_lock = fs::File::open(dst.join(".engine.lock"))?;
        target_lock
            .try_lock()
            .map_err(|_| anyhow::anyhow!("target busy"))?;
        let store = registry::store(&mut db, dst, true)?;
        let mut existing = registry::load(&mut db, 100000)?
            .into_iter()
            .map(|(e, _, _)| (e.uuid.clone(), e))
            .collect::<std::collections::BTreeMap<_, _>>();
        for (e, late) in entries {
            if let Some(prior) = existing.remove(&e.uuid) {
                ensure!(prior == e, "different registry entry");
            } else {
                registry::stage(&mut db, &store, None, &e, "import", late)?;
            }
            registry::applied(&mut db, &e)?;
            let dir = dst.join(layout).join(&e.uuid);
            ensure!(
                dir.canonicalize()?.starts_with(dst.canonicalize()?),
                "invalid target path"
            );
            let file = dir.join("metadata.toml");
            if file.try_exists()? {
                fs::remove_file(file)?;
            }
        }
        ensure!(existing.is_empty(), "foreign entries");
        fs::remove_file(checkpoint)?;
        fs::File::open(dst)?.sync_all()?;
        println!("imported {store}");
    }
    Ok(())
}
