//! Shared PostgreSQL metadata repository. No dependency on storage or HTTP.
use anyhow::{Context, Result, ensure};
use postgres::{Client, NoTls};
use sha2::{Digest, Sha256};
use std::time::Duration;
pub const BASE: &str = include_str!("../../../infrastructure/migrations/metadata/001.sql");
pub const SCHEMA: &str = include_str!("../../../infrastructure/migrations/metadata/002.sql");
pub fn connect(key: &str) -> Result<Client> {
    let mut cfg = std::env::var(key)
        .context("missing database URL")?
        .parse::<postgres::Config>()
        .map_err(|_| anyhow::anyhow!("invalid database config"))?;
    let mut db = cfg.connect_timeout(Duration::from_secs(3)).connect(NoTls)?;
    db.batch_execute("SET statement_timeout='15s'; SET lock_timeout='5s'")?;
    Ok(db)
}
pub fn migrate(db: &mut Client) -> Result<()> {
    let mut tx = db.transaction()?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(9485361)")?;
    let exists: bool = tx
        .query_one(
            "SELECT to_regclass('system.schema_versions') IS NOT NULL",
            &[],
        )?
        .get(0);
    if !exists {
        tx.batch_execute(BASE)?;
        ensure!(
            tx.query_one(
                "SELECT count(*)=1 AND min(version)=1 FROM public.schema_versions",
                &[]
            )?
            .get::<_, bool>(0),
            "unknown migration"
        );
        tx.batch_execute(SCHEMA)?;
    }
    for (version, sql) in [(1_i32, BASE), (2, SCHEMA)] {
        let sum = Sha256::digest(sql.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        if !exists {
            tx.execute(
                "INSERT INTO system.schema_versions(version,checksum) VALUES($1,$2)",
                &[&version, &sum],
            )?;
        }
        ensure!(
            tx.query_one(
                "SELECT checksum FROM system.schema_versions WHERE version=$1",
                &[&version]
            )?
            .get::<_, String>(0)
                == sum,
            "migration checksum mismatch"
        );
    }
    ensure!(
        tx.query_one("SELECT count(*) FROM system.schema_versions", &[])?
            .get::<_, i64>(0)
            == 2,
        "unknown version"
    );
    tx.commit()?;
    Ok(())
}

pub mod registry;
pub use postgres;
pub use uuid::Uuid;
pub fn digest(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
pub fn verify(db: &mut Client) -> Result<()> {
    let rows = db.query(
        "SELECT version,checksum FROM system.schema_versions ORDER BY version LIMIT 3",
        &[],
    )?;
    ensure!(rows.len() == 2, "metadata schema version");
    for (i, s) in [BASE, SCHEMA].iter().enumerate() {
        ensure!(
            rows[i].get::<_, i32>(0) == (i + 1) as i32 && rows[i].get::<_, String>(1) == digest(s),
            "migration checksum"
        );
    }
    Ok(())
}

use std::sync::Mutex;
/// Blocking connections are acquired only on blocking workers. Do not retain a
/// pool across a Tokio runtime shutdown.
pub struct Pool {
    slots: Vec<Mutex<Option<Client>>>,
}
impl Pool {
    pub fn new(size: usize) -> Result<Self> {
        ensure!((1..=32).contains(&size), "pool size");
        Ok(Self {
            slots: (0..size).map(|_| Mutex::new(None)).collect(),
        })
    }
    pub fn with<T>(&self, action: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let mut slot = self
            .slots
            .iter()
            .find_map(|s| s.try_lock().ok())
            .context("pool full")?;
        if slot.as_ref().is_none_or(Client::is_closed) {
            *slot = Some(connect("MDSE_DATABASE_URL")?);
        }
        action(slot.as_mut().context("missing connection")?)
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        let clients: Vec<_> = self
            .slots
            .iter_mut()
            .filter_map(|s| s.get_mut().ok()?.take())
            .collect();
        if !clients.is_empty() {
            let _ = std::thread::spawn(move || drop(clients)).join();
        }
    }
}
pub mod api;
