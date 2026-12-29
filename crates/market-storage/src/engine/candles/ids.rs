//! Disposable, exact ID lookup rebuilt from the retained trade snapshot.
//! Only the storage owner touches a file. Publish a new bucket head after a
//! successful spill, so a failed write leaves the old index and hot map intact.
use super::*;
use std::hash::BuildHasher;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};

const HOT: usize = 16384;
const BUCKETS: usize = 32768;
type Hot = HashMap<String, (Trade, Reservation)>;

#[derive(Default)]
pub(in crate::engine) struct Ids {
    pub hot: Hot,
    spill: Option<Spill>,
}
struct Spill {
    file: fs::File,
    heads: Vec<u64>,
    hash: RandomState,
    end: u64,
    _mem: Reservation,
    _fd: Reservation,
    max_id: usize,
}
#[derive(Serialize, Deserialize)]
struct Record(u64, String, i64, i64, i64, i64, u8, String, Option<u64>);
fn corrupt() -> StorageError {
    StorageError::Corrupt("invalid temporary ID index")
}
impl Spill {
    fn bucket(&self, id: &str) -> usize {
        self.hash.hash_one(id) as usize % BUCKETS
    }
    fn read(&self, reader: &mut impl Read, offset: u64) -> Result<(Trade, u64, u64)> {
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        let len = u32::from_le_bytes(header[..4].try_into().map_err(|_| corrupt())?) as usize;
        let next = offset
            .checked_add(8 + len as u64)
            .ok_or(StorageError::Overflow)?;
        if next > self.end || len > self.max_id.saturating_mul(6).saturating_add(2048) {
            return Err(corrupt());
        }
        let mut raw = vec![0; len];
        reader.read_exact(&mut raw)?;
        if crc32fast::hash(&raw).to_le_bytes() != header[4..] {
            return Err(corrupt());
        }
        let Record(prev, id, ts, recv, p, q, side, label, sequence_id) =
            serde_json::from_slice(&raw).map_err(|_| corrupt())?;
        if prev >= offset {
            return Err(corrupt());
        }
        let t = Trade::new(
            Timestamp(ts),
            Timestamp(recv),
            FixedPoint(p),
            FixedPoint(q),
            TradeSide::try_from(side)?,
            id,
            self.max_id,
        )?
        .with_execution(Execution {
            trade_type: TradeType::parse(&label).ok_or_else(corrupt)?,
            sequence_id,
        });
        Ok((t, prev, next))
    }
    fn write(&mut self, hot: &Hot) -> Result<()> {
        let mut heads = self.heads.clone();
        let mut end = self.end;
        let mut writer = BufWriter::new(&self.file);
        writer.seek(SeekFrom::Start(end))?;
        for (t, _) in hot.values() {
            let bucket = self.bucket(t.trade_id());
            let record = Record(
                heads[bucket],
                t.trade_id().to_owned(),
                t.exchange_ts().0,
                t.receive_ts().0,
                t.price().0,
                t.quantity().0,
                t.side() as u8,
                t.execution.trade_type.label().to_owned(),
                t.execution.sequence_id,
            );
            let raw = serde_json::to_vec(&record).map_err(|_| corrupt())?;
            let len = u32::try_from(raw.len()).map_err(|_| StorageError::Overflow)?;
            writer.write_all(&len.to_le_bytes())?;
            writer.write_all(&crc32fast::hash(&raw).to_le_bytes())?;
            writer.write_all(&raw)?;
            heads[bucket] = end;
            end = end
                .checked_add(8 + u64::from(len))
                .ok_or(StorageError::Overflow)?;
        }
        writer.flush()?;
        self.heads = heads;
        self.end = end;
        Ok(())
    }
}
impl Ids {
    pub fn trim(
        &mut self,
        cfg: &EngineConfig,
        budget: &Arc<MemoryBudget>,
        resources: &Resources,
    ) -> Result<()> {
        if self.hot.len() < HOT {
            return Ok(());
        }
        if self.spill.is_none() {
            let mem = budget.reserve(BUCKETS * 16 + 16384)?;
            let fd = resources.index_handle()?;
            self.spill = Some(Spill {
                file: tempfile::tempfile_in(&cfg.storage.data_dir)?,
                heads: vec![0; BUCKETS],
                hash: RandomState::new(),
                end: 1,
                _mem: mem,
                _fd: fd,
                max_id: cfg.trades.max_trade_id_bytes as usize,
            });
        }
        self.spill
            .as_mut()
            .ok_or(StorageError::Unavailable)?
            .write(&self.hot)?;
        self.hot = Hot::new();
        Ok(())
    }
    pub fn duplicate(&self, t: &Trade) -> Result<bool> {
        if let Some((old, _)) = self.hot.get(t.trade_id()) {
            return if equal(old, t) {
                Ok(true)
            } else {
                Err(bad("TRADE_ID_CONFLICT"))
            };
        }
        if let Some(s) = &self.spill {
            let mut offset = s.heads[s.bucket(t.trade_id())];
            let mut reader = &s.file;
            while offset != 0 {
                reader.seek(SeekFrom::Start(offset))?;
                let (old, prev, _) = s.read(&mut reader, offset)?;
                if old.trade_id() == t.trade_id() {
                    return if equal(&old, t) {
                        Ok(true)
                    } else {
                        Err(bad("TRADE_ID_CONFLICT"))
                    };
                }
                offset = prev;
            }
        }
        Ok(false)
    }
    pub fn visit(&self, mut visit: impl FnMut(&Trade) -> Result<()>) -> Result<()> {
        if let Some(s) = &self.spill {
            let mut offset = 1;
            let mut reader = BufReader::new(&s.file);
            reader.seek(SeekFrom::Start(offset))?;
            while offset < s.end {
                let (t, _, next) = s.read(&mut reader, offset)?;
                visit(&t)?;
                offset = next;
            }
        }
        for (t, _) in self.hot.values() {
            visit(t)?
        }
        Ok(())
    }
}
