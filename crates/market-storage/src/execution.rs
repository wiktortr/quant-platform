use crate::{Result, StorageError, buffer::ColumnBuffer, filesystem};
use market_types::{Execution, TYPES, TradeType};
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
};
pub const FILES: [&str; 6] = [
    "trade_type.col",
    "sequence_id.validity",
    "sequence_id.col",
    "trade_type_raw.offsets",
    "trade_type_raw.col",
    "execution.idx",
];
fn checksum(t: u8, v: u8, s: u64, end: u64, label: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&[t, v]);
    h.update(&s.to_le_bytes());
    h.update(&end.to_le_bytes());
    h.update(label);
    h.finalize()
}
pub fn write(dir: &Path, b: &ColumnBuffer, mut end: u64, new: bool, sync: bool) -> Result<u64> {
    let mut files = FILES
        .map(|name| {
            let path = dir.join(name);
            if !new {
                filesystem::open_regular(&path)?;
            }
            Ok::<_, StorageError>(BufWriter::new(
                OpenOptions::new().append(true).create_new(new).open(path)?,
            ))
        })
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let empty = Execution::default();
    for i in 0..b.len() {
        let e = b.executions.get(&i).unwrap_or(&empty);
        let label = e.trade_type.raw().as_bytes();
        end = end
            .checked_add(label.len() as u64)
            .ok_or(StorageError::Overflow)?;
        let t = e.trade_type.code();
        let v = u8::from(e.sequence_id.is_some());
        let s = e.sequence_id.unwrap_or_default();
        files[0].write_all(&[t])?;
        files[1].write_all(&[v])?;
        files[2].write_all(&s.to_le_bytes())?;
        files[3].write_all(&end.to_le_bytes())?;
        files[4].write_all(label)?;
        files[5].write_all(&checksum(t, v, s, end, label).to_le_bytes())?;
    }
    for mut f in files {
        f.flush()?;
        if sync {
            f.get_ref().sync_all()?
        }
    }
    Ok(end)
}
pub struct Reader(Vec<File>);
impl Reader {
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(Self(
            FILES
                .iter()
                .map(|n| filesystem::open_regular(&dir.join(n)))
                .collect::<Result<_>>()?,
        ))
    }
    fn get<const N: usize>(&mut self, i: usize, row: u64) -> Result<[u8; N]> {
        let mut b = [0; N];
        let f = &mut self.0[i];
        f.seek(SeekFrom::Start(
            row.checked_mul(N as u64).ok_or(StorageError::Overflow)?,
        ))?;
        f.read_exact(&mut b)?;
        Ok(b)
    }
    pub fn read(&mut self, row: u64) -> Result<Execution> {
        let err = StorageError::Corrupt("invalid execution columns");
        let [t] = self.get(0, row)?;
        let [v] = self.get(1, row)?;
        let s = u64::from_le_bytes(self.get(2, row)?);
        let start = if row == 0 {
            0
        } else {
            u64::from_le_bytes(self.get(3, row - 1)?)
        };
        let end = u64::from_le_bytes(self.get(3, row)?);
        let mut bytes = [0; 128];
        let n = end
            .checked_sub(start)
            .filter(|n| *n <= 128)
            .ok_or(StorageError::Corrupt("execution label offsets"))?;
        let raw = &mut bytes[..n as usize];
        self.0[4].seek(SeekFrom::Start(start))?;
        self.0[4].read_exact(raw)?;
        if v > 1
            || v == 0 && s != 0
            || t > 9
            || t != 9 && n > 0
            || checksum(t, v, s, end, raw) != u32::from_le_bytes(self.get(5, row)?)
        {
            return Err(err);
        }
        let name = if n == 0 {
            TYPES[t as usize]
        } else {
            std::str::from_utf8(raw).map_err(|_| StorageError::Corrupt("type label"))?
        };
        let trade_type = TradeType::parse(name)
            .filter(|x| x.code() == t)
            .ok_or(err)?;
        Ok(Execution {
            trade_type,
            sequence_id: (v == 1).then_some(s),
        })
    }
}
