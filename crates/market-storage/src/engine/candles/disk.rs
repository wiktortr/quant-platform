//! Rebuildable latest-value snapshots. Readers receive owned copies from the owner.
use super::*;
use crate::{filesystem::*, partition::PartitionResolver};
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
};
#[derive(Serialize, Deserialize)]
struct Meta {
    schema_version: u8,
    generation: u64,
    committed_rows: u64,
    compressed: bool,
    crc: BTreeMap<String, u32>,
}
#[derive(Serialize, Deserialize)]
struct Evidence {
    #[serde(default)]
    sources: Option<Vec<(i64, u64, u64, u64)>>,
    #[serde(default)]
    paused: bool,
    activated: BTreeMap<String, i64>,
    gaps: Vec<(i64, i64)>,
    partition_interval: u64,
    input: u64,
    expired: Option<i64>,
    ranges: Vec<Coverage>,
}
fn root(base: &str, id: InstrumentId) -> Result<PathBuf> {
    let mut p = Path::new(base).join("datasets");
    for s in ["candles", "layout_v1", &id.to_string()] {
        p.push(s);
        ensure_directory(&p)?
    }
    Ok(p)
}
pub(super) fn evidence(base: &str, id: InstrumentId, b: &Book) -> Result<()> {
    let dir = root(base, id)?;
    let temp = dir.join("coverage.toml.tmp");
    if temp.try_exists()? {
        open_regular(&temp)?;
        fs::remove_file(temp)?;
    }
    atomic_metadata(
        &dir.join("coverage.toml"),
        &Evidence {
            sources: b.sources.clone(),
            paused: b.paused,
            activated: b.activated.clone(),
            gaps: b.gaps.clone(),
            partition_interval: b.partition_interval,
            input: b.input,
            expired: b.expired,
            ranges: b.evidence.clone(),
        },
    )
}
fn corrupt() -> StorageError {
    StorageError::Corrupt("invalid candle segment")
}
fn files(rows: &[&Candle]) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut reason = vec![];
    for c in rows {
        macro_rules! put {
            ($k:expr,$v:expr) => {
                files
                    .entry($k.to_string())
                    .or_insert_with(Vec::new)
                    .extend_from_slice(&$v.to_le_bytes())
            };
        }
        put!("start_ts.col", c.start);
        put!("time.idx", c.start);
        put!("latest.idx", c.revision);
        put!("open.col", c.open);
        put!("high.col", c.high);
        put!("low.col", c.low);
        put!("close.col", c.close);
        put!("volume.col", c.volume);
        put!("revision.col", c.revision);
        put!("state.col", (c.state as u8));
        put!("coverage.col", (c.coverage as u8));
        put!("stale.col", u8::from(c.stale));
        put!(
            "validity.col",
            (u8::from(c.count.is_some())
                + 2 * u8::from(c.volumes.is_some())
                + 4 * u8::from(c.counts.is_some())
                + 8 * u8::from(c.matrix.is_some()))
        );
        put!("count.col", c.count.unwrap_or_default());
        for i in 0..3 {
            put!(format!("volume_{i}.col"), c.volumes.unwrap_or_default()[i]);
            put!(format!("count_{i}.col"), c.counts.unwrap_or_default()[i]);
        }
        for j in 0..30 {
            let x = c
                .matrix
                .as_ref()
                .map(|m| m[j / 3][j % 3])
                .unwrap_or_default();
            put!(format!("type_volume_{j}.col"), x.volume);
            put!(format!("type_count_{j}.col"), x.count);
        }
        reason.extend_from_slice(c.reason.as_deref().unwrap_or("").as_bytes());
        put!("reason.offsets", (reason.len() as u64));
    }
    files.insert("reason.col".into(), reason);
    files
}
fn current(p: &Path) -> Result<(PathBuf, Meta)> {
    let mut name = String::new();
    open_regular(&p.join("CURRENT"))?
        .take(64)
        .read_to_string(&mut name)?;
    let n = recovery::sequence(
        name.strip_suffix('\n')
            .and_then(|s| s.strip_prefix("gen_"))
            .ok_or_else(corrupt)?,
    )?;
    let path = p.join(format!("gen_{n:06}"));
    directory(&path)?;
    let m: Meta = read_metadata(&path.join("segment.meta"))?;
    if m.schema_version != 1 || m.generation != n || m.committed_rows > 1000000 {
        return Err(corrupt());
    }
    Ok((path, m))
}
fn write(p: &Path, rows: &[&Candle], compressed: bool) -> Result<(u64, u64)> {
    if rows.len() > 1_000_000 {
        return Err(StorageError::Limit("candle partition row limit"));
    }
    let previous = if p.join("CURRENT").try_exists()? {
        Some(current(p)?)
    } else {
        None
    };
    let generation = compression::next_generation(p, 0)?;
    let name = format!("gen_{generation:06}");
    let stage = p.join(format!("{name}.tmp"));
    fs::create_dir(&stage)?;
    let mut m = Meta {
        schema_version: 1,
        generation,
        committed_rows: rows.len() as u64,
        compressed,
        crc: BTreeMap::new(),
    };
    let mut bytes = 0;
    for (k, v) in files(rows) {
        m.crc.insert(k.clone(), crc32fast::hash(&v));
        let mut f = File::create_new(stage.join(&k))?;
        if compressed {
            f.write_all(&zstd::bulk::compress(&v, 1)?)?
        } else {
            f.write_all(&v)?
        }
        f.sync_all()?;
        bytes += f.metadata()?.len();
    }
    atomic_metadata(&stage.join("segment.meta"), &m)?;
    sync_directory(&stage)?;
    fs::rename(&stage, p.join(&name))?;
    sync_directory(p)?;
    let tmp = p.join("CURRENT.tmp");
    if tmp.try_exists()? {
        open_regular(&tmp)?;
        fs::remove_file(&tmp)?;
    }
    let mut f = File::create_new(&tmp)?;
    writeln!(f, "{name}")?;
    f.sync_all()?;
    fs::rename(tmp, p.join("CURRENT"))?;
    sync_directory(p)?;
    if let Some((old, meta)) = previous {
        // Only delete the known files from a validated, superseded generation.
        for k in meta.crc.keys() {
            if k.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_'))
                && k.contains('.')
            {
                fs::remove_file(old.join(k))?
            }
        }
        fs::remove_file(old.join("segment.meta"))?;
        fs::remove_dir(old)?;
    }
    Ok((generation, bytes))
}
fn value<const N: usize>(
    files: &BTreeMap<String, Vec<u8>>,
    name: &str,
    i: usize,
) -> Result<[u8; N]> {
    let a = i.checked_mul(N).ok_or_else(corrupt)?;
    files
        .get(name)
        .and_then(|v| v.get(a..a + N))
        .and_then(|s| s.try_into().ok())
        .ok_or_else(corrupt)
}
fn decode(
    f: &BTreeMap<String, Vec<u8>>,
    i: usize,
    d: Interval,
    source: CandleSource,
) -> Result<Candle> {
    macro_rules! num {
        ($n:expr,$t:ty) => {
            <$t>::from_le_bytes(value(f, $n, i)?)
        };
    }
    let start = num!("start_ts.col", i64);
    let end = d.window(start).ok_or_else(corrupt)?.1;
    let v = num!("validity.col", u8);
    let mut vs = [0; 3];
    let mut cs = [0; 3];
    let mut matrix = [[Cell::default(); 3]; 10];
    for j in 0..3 {
        vs[j] = num!(&format!("volume_{j}.col"), i128);
        cs[j] = num!(&format!("count_{j}.col"), u64);
    }
    for j in 0..30 {
        matrix[j / 3][j % 3] = Cell {
            volume: num!(&format!("type_volume_{j}.col"), i128),
            count: num!(&format!("type_count_{j}.col"), u64),
        }
    }
    let lo = if i == 0 {
        0
    } else {
        u64::from_le_bytes(value(f, "reason.offsets", i - 1)?)
    };
    let hi = num!("reason.offsets", u64);
    let reason = std::str::from_utf8(
        f.get("reason.col")
            .and_then(|s| s.get(lo as usize..hi as usize))
            .ok_or_else(corrupt)?,
    )
    .map_err(|_| corrupt())?;
    let c = Candle {
        interval: d,
        start,
        end,
        source,
        revision: num!("revision.col", u64),
        state: match num!("state.col", u8) {
            0 => Open,
            1 => Closed,
            _ => return Err(corrupt()),
        },
        coverage: match num!("coverage.col", u8) {
            0 => Partial,
            1 => Unverified,
            2 => Complete,
            _ => return Err(corrupt()),
        },
        stale: match num!("stale.col", u8) {
            0 => false,
            1 => true,
            _ => return Err(corrupt()),
        },
        reason: (!reason.is_empty()).then(|| reason.into()),
        open: num!("open.col", i64),
        high: num!("high.col", i64),
        low: num!("low.col", i64),
        close: num!("close.col", i64),
        volume: num!("volume.col", i128),
        count: (v & 1 != 0).then_some(num!("count.col", u64)),
        volumes: (v & 2 != 0).then_some(vs),
        counts: (v & 4 != 0).then_some(cs),
        matrix: (v & 8 != 0).then(|| Box::new(matrix)),
    };
    if v > 15
        || reason.len() > 256
        || num!("time.idx", i64) != start
        || num!("latest.idx", u64) != c.revision
    {
        return Err(corrupt());
    }
    c.validate().map_err(|_| corrupt())?;
    Ok(c)
}
pub(super) fn save(
    base: &str,
    cfg: &CandleConfig,
    id: InstrumentId,
    b: &mut Book,
    budget: &Arc<MemoryBudget>,
    compress: bool,
) -> Result<()> {
    let path = root(base, id)?;
    let resolver = PartitionResolver::new(cfg.partition_interval.get() as i64)?;
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for w in b.rows.values() {
        let c = &w.c;
        if c.source == Derived && c.state == Open {
            continue;
        }
        let part = resolver.resolve(Timestamp(c.start))?;
        groups
            .entry((c.interval, c.source, part.name().to_owned()))
            .or_default()
            .push(c);
    }
    b.partition_interval = cfg.partition_interval.get();
    for seg in &b.segments {
        let d = Interval::parse(&seg.interval).ok_or_else(corrupt)?;
        if !groups.contains_key(&(d, seg.source, seg.partition.clone())) {
            let p = path
                .join(&seg.interval)
                .join(if seg.source == Direct {
                    "direct"
                } else {
                    "derived"
                })
                .join(&seg.partition)
                .join("000001");
            write(&p, &[], true)?;
        }
    }
    let mut segments = vec![];
    for ((d, source, partition), rows) in groups {
        let _mem = budget.reserve(rows.len().checked_mul(3200).ok_or(StorageError::Overflow)?)?;
        let mut p = path.clone();
        for n in [
            d.name().as_str(),
            if source == Direct {
                "direct"
            } else {
                "derived"
            },
            &partition,
            "000001",
        ] {
            p.push(n);
            ensure_directory(&p)?
        }
        let compressed = compress
            || cfg.compression_delay.get() == 0
            || b.segments.iter().any(|x| {
                x.interval == d.name()
                    && x.source == source
                    && x.partition == partition
                    && x.compressed
            });
        let (generation, bytes) = write(&p, &rows, compressed)?;
        segments.push(Segment {
            interval: d.name(),
            source,
            partition,
            id: "000001".into(),
            generation,
            committed_rows: rows.len() as u64,
            bytes,
            compressed,
            min_start_ts: rows[0].start,
            max_start_ts: rows[rows.len() - 1].start,
        });
    }
    b.segments = segments;
    evidence(base, id, b)
}
fn directories(p: &Path) -> Result<Vec<String>> {
    let mut out = vec![];
    for e in fs::read_dir(p)? {
        let e = e?;
        let s = e.file_name().into_string().map_err(|_| corrupt())?;
        if s == "coverage.toml" || s == "coverage.toml.tmp" {
            continue;
        }
        if !e.file_type()?.is_dir() || out.len() >= 65536 {
            return Err(corrupt());
        }
        out.push(s)
    }
    Ok(out)
}
pub(super) fn load(w: &Writer, id: InstrumentId, cfg: CandleSettings) -> Result<Book> {
    let path = root(&w.config.storage.data_dir, id)?;
    let mut b = Book {
        cfg,
        ..Default::default()
    };
    let resolver = PartitionResolver::new(w.books.cfg.partition_interval.get() as i64)?;
    if path.join("coverage.toml").try_exists()? {
        let e: Evidence = read_metadata(&path.join("coverage.toml"))?;
        if e.partition_interval != w.books.cfg.partition_interval.get() {
            return Err(StorageError::LayoutMismatch);
        }
        b.partition_interval = e.partition_interval;
        b.sources = e.sources;
        b.paused = e.paused;
        b.activated = e.activated;
        b.gaps = e.gaps;
        b.evidence = e.ranges;
        b.input = e.input;
        b.expired = e.expired
    }
    for interval in directories(&path)? {
        let d = Interval::parse(&interval)
            .filter(|x| x.name() == interval)
            .ok_or_else(corrupt)?;
        let ip = path.join(&interval);
        for s in directories(&ip)? {
            let source = match s.as_str() {
                "direct" => Direct,
                "derived" => Derived,
                _ => return Err(corrupt()),
            };
            let sp = ip.join(&s);
            for partition in directories(&sp)? {
                let part = resolver.parse(&partition)?;
                let pp = sp.join(&partition);
                for name in directories(&pp)? {
                    if name != "000001" {
                        return Err(corrupt());
                    }
                    let p = pp.join(&name);
                    if !p.join("CURRENT").try_exists()? {
                        continue;
                    }
                    let (dir, m) = current(&p)?;
                    let count = m.committed_rows as usize;
                    if count == 0 {
                        continue;
                    }
                    // Validate the complete manifest before allocating column buffers.
                    let template = Window::empty(d, part.start().0)?;
                    let widths = files(&[&template.c]);
                    if !m.crc.keys().eq(widths.keys()) {
                        return Err(corrupt());
                    }
                    let _mem = w
                        .budget
                        .reserve(count.checked_mul(2000).ok_or(StorageError::Overflow)?)?;
                    let mut f = BTreeMap::new();
                    let mut bytes = 0;
                    let mut first = None;
                    let mut last = None;
                    for (key, crc) in &m.crc {
                        if !key
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_'))
                            || !matches!(key.rsplit_once('.'), Some((_, "col" | "offsets" | "idx")))
                        {
                            return Err(corrupt());
                        }
                        let reader = open_regular(&dir.join(key))?;
                        let width = widths.get(key).ok_or_else(corrupt)?.len();
                        let max = count
                            .checked_mul(if key == "reason.col" { 256 } else { width })
                            .ok_or(StorageError::Overflow)?;
                        let mut raw = vec![];
                        reader
                            .take(zstd::zstd_safe::compress_bound(max) as u64 + 1)
                            .read_to_end(&mut raw)?;
                        bytes += raw.len() as u64;
                        let data = if m.compressed {
                            zstd::bulk::decompress(&raw, max)?
                        } else {
                            raw
                        };
                        if data.len() > max
                            || (key != "reason.col" && data.len() != max)
                            || crc32fast::hash(&data) != *crc
                        {
                            return Err(corrupt());
                        }
                        f.insert(key.clone(), data);
                    }
                    if u64::from_le_bytes(value(&f, "reason.offsets", count - 1)?)
                        != f.get("reason.col").ok_or_else(corrupt)?.len() as u64
                    {
                        return Err(corrupt());
                    }
                    for i in 0..count {
                        let c = decode(&f, i, d, source)?;
                        if c.start < part.start().0
                            || c.start >= part.end().0
                            || last.is_some_and(|x| x >= c.start)
                        {
                            return Err(corrupt());
                        }
                        first.get_or_insert(c.start);
                        last = Some(c.start);
                        let key = (d, c.start, source);
                        b.leases.insert(key, w.budget.reserve(2304)?);
                        b.rows.insert(
                            key,
                            Window {
                                c,
                                first: None,
                                last: None,
                            },
                        );
                    }
                    b.segments.push(Segment {
                        interval: interval.clone(),
                        source,
                        partition: partition.clone(),
                        id: name,
                        generation: m.generation,
                        committed_rows: m.committed_rows,
                        bytes,
                        compressed: m.compressed,
                        min_start_ts: first.ok_or_else(corrupt)?,
                        max_start_ts: last.ok_or_else(corrupt)?,
                    });
                }
            }
        }
    }
    Ok(b)
}
