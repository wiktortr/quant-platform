//! Persistent whole-segment tombstones preserve pinned paths and sequence identity.
use crate::{Result, StorageError, filesystem};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
};
const MARKER: &[u8] = b"MDSE retired segment v1\n";
pub(crate) fn cutoff(now: i64, duration: u64) -> Result<i64> {
    now.checked_sub(i64::try_from(duration).map_err(|_| StorageError::Overflow)?)
        .ok_or(StorageError::Overflow)
}
pub(crate) fn is_retired(segment: &Path) -> Result<bool> {
    let mut file = match filesystem::open_regular(&segment.join("RETIRED")) {
        Ok(f) => f,
        Err(StorageError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if file.metadata()?.len() != MARKER.len() as u64 {
        return Err(StorageError::Corrupt("invalid retirement marker"));
    }
    let mut bytes = [0; MARKER.len()];
    file.read_exact(&mut bytes)?;
    if bytes != MARKER {
        return Err(StorageError::Corrupt("invalid retirement marker"));
    }
    Ok(true)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    BeforeMarker,
    AfterMarker,
}
pub(crate) fn retire(segment: &Path, fault: &mut impl FnMut(Boundary) -> Result<()>) -> Result<()> {
    filesystem::directory(segment)?;
    if is_retired(segment)? {
        return Ok(());
    }
    fault(Boundary::BeforeMarker)?;
    // A previous interrupted marker write did not publish deletion. It is safe
    // to discard only this fixed, regular metadata temporary under root ownership.
    let tmp = segment.join("RETIRED.tmp");
    match fs::symlink_metadata(&tmp) {
        Ok(m) if m.is_file() => fs::remove_file(&tmp)?,
        Ok(_) => return Err(StorageError::Corrupt("invalid retirement temporary")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    let mut file = File::create_new(&tmp)?;
    file.write_all(MARKER)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, segment.join("RETIRED"))?;
    filesystem::sync_directory(segment)?;
    fault(Boundary::AfterMarker)
}
/// At startup no readers/workers exist. Preserve sequence tombstones and evidence
/// in unpublished scratch generations; never resurrect a RETIRED segment.
pub(crate) fn cleanup(segment: &Path) -> Result<()> {
    for entry in fs::read_dir(segment)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(StorageError::Corrupt("retired entry name"))?;
        if matches!(name, "CURRENT" | "CURRENT.tmp" | "RETIRED" | "RETIRED.tmp")
            || name.ends_with(".tmp")
        {
            continue;
        }
        crate::recovery::sequence(
            name.strip_prefix("gen_")
                .ok_or(StorageError::Corrupt("retired generation name"))?,
        )?;
        filesystem::remove_generation(&entry.path())?;
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cutoff_is_checked_and_boundary_is_strict() {
        assert_eq!(cutoff(10, 4).unwrap(), 6);
        assert!(cutoff(i64::MIN, 1).is_err());
        assert!(cutoff(0, u64::MAX).is_err());
    }
    #[test]
    fn retirement_is_persistent_and_fault_boundaries_are_unambiguous() {
        for boundary in [Boundary::BeforeMarker, Boundary::AfterMarker] {
            let root = tempfile::tempdir().unwrap();
            let e = retire(root.path(), &mut |b| {
                if b == boundary {
                    Err(StorageError::Unavailable)
                } else {
                    Ok(())
                }
            });
            assert!(e.is_err());
            assert_eq!(
                is_retired(root.path()).unwrap(),
                boundary == Boundary::AfterMarker
            );
            retire(root.path(), &mut |_| Ok(())).unwrap();
            assert!(is_retired(root.path()).unwrap());
        }
    }
    #[test]
    fn malformed_marker_fails_closed() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("RETIRED"), b"invalid").unwrap();
        assert!(is_retired(root.path()).is_err());
        fs::write(root.path().join("RETIRED"), [b'x'; MARKER.len()]).unwrap();
        assert!(is_retired(root.path()).is_err());
        fs::remove_file(root.path().join("RETIRED")).unwrap();
        fs::write(root.path().join("RETIRED.tmp"), b"interrupted").unwrap();
        retire(root.path(), &mut |_| Ok(())).unwrap();
        assert!(is_retired(root.path()).unwrap());
    }
}
