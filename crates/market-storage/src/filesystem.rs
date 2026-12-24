use crate::{Result, StorageError};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

pub(crate) const MAX_METADATA_BYTES: u64 = 65_536;

pub(crate) fn directory(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(StorageError::Corrupt(
            "expected a real directory, not a link",
        ));
    }
    Ok(())
}

pub(crate) fn ensure_directory(path: &Path) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {
            if let Some(parent) = path.parent() {
                sync_directory(parent)?;
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => directory(path),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn open_regular(path: &Path) -> Result<File> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(StorageError::Corrupt("expected a regular file, not a link"));
    }
    Ok(File::open(path)?)
}

pub(crate) fn read_metadata<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let file = open_regular(path)?;
    if file.metadata()?.len() > MAX_METADATA_BYTES {
        return Err(StorageError::Limit("metadata exceeds 64 KiB"));
    }
    let mut text = String::new();
    file.take(MAX_METADATA_BYTES + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX_METADATA_BYTES {
        return Err(StorageError::Limit("metadata exceeds 64 KiB"));
    }
    Ok(toml::from_str(&text)?)
}

/// The caller owns the directory lock. Existing temporary files are evidence,
/// not reusable scratch space. An error after rename must be reconciled by reading.
pub(crate) fn atomic_metadata<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let text = toml::to_string(value)?;
    if text.len() as u64 > MAX_METADATA_BYTES {
        return Err(StorageError::Limit("metadata exceeds 64 KiB"));
    }
    let mut name = path.as_os_str().to_os_string();
    name.push(".tmp");
    let temporary = std::path::PathBuf::from(name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)?;
    let parent = path.parent().ok_or(StorageError::Invalid(
        "metadata requires a parent directory",
    ))?;
    sync_directory(parent)
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

/// Retired published generations are flat. Reject unexpected trees instead of
/// recursing through untrusted content with unbounded directory handles.
pub(crate) fn remove_generation(path: &Path) -> Result<()> {
    directory(path)?;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(StorageError::Corrupt("invalid retired file name"))?;
        if !crate::column::COLUMN_FILES.contains(&name)
            && !crate::execution::FILES.contains(&name)
            && !matches!(
                name,
                "time.idx" | "integrity.idx" | "compression.idx" | "segment.meta"
            )
            && !crate::compression::COLUMN_NAMES
                .iter()
                .any(|c| name == format!("{c}.col.zst"))
        {
            return Err(StorageError::Corrupt("unexpected retired generation entry"));
        }
        if !entry.file_type()?.is_file() {
            return Err(StorageError::Corrupt(
                "retired generation contains non-file entry",
            ));
        }
    }
    for entry in fs::read_dir(path)? {
        fs::remove_file(entry?.path())?;
    }
    fs::remove_dir(path)?;
    sync_directory(
        path.parent()
            .ok_or(StorageError::Corrupt("retired generation lacks parent"))?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use tempfile::tempdir;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Metadata {
        revision: u32,
    }

    #[test]
    fn atomic_replacement_is_readable_and_leaves_no_temporary_file() {
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        atomic_metadata(&path, &Metadata { revision: 1 }).unwrap();
        atomic_metadata(&path, &Metadata { revision: 2 }).unwrap();
        assert_eq!(
            read_metadata::<Metadata>(&path).unwrap(),
            Metadata { revision: 2 }
        );
        assert!(!path.with_extension("toml.tmp").exists());
    }

    #[test]
    fn leftover_temporary_file_prevents_overwrite_of_published_metadata() {
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        atomic_metadata(&path, &Metadata { revision: 1 }).unwrap();
        let mut name = path.as_os_str().to_os_string();
        name.push(".tmp");
        let temporary = std::path::PathBuf::from(name);
        fs::write(&temporary, b"evidence").unwrap();
        assert!(matches!(
            atomic_metadata(&path, &Metadata { revision: 2 }),
            Err(StorageError::Io(_))
        ));
        assert_eq!(
            read_metadata::<Metadata>(&path).unwrap(),
            Metadata { revision: 1 }
        );
        assert_eq!(fs::read(temporary).unwrap(), b"evidence");
    }

    #[test]
    fn failed_rename_preserves_target_and_staged_evidence() {
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        fs::create_dir(&path).unwrap();
        fs::write(path.join("evidence"), b"old state").unwrap();
        assert!(matches!(
            atomic_metadata(&path, &Metadata { revision: 2 }),
            Err(StorageError::Io(_))
        ));
        assert_eq!(fs::read(path.join("evidence")).unwrap(), b"old state");
        assert_eq!(
            read_metadata::<Metadata>(&path.with_extension("toml.tmp")).unwrap(),
            Metadata { revision: 2 }
        );
    }

    #[test]
    fn metadata_byte_limit_is_inclusive_for_reads_and_writes() {
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        let mut text = "revision = 1\n".to_owned();
        text.extend(std::iter::repeat_n(
            ' ',
            MAX_METADATA_BYTES as usize - text.len(),
        ));
        fs::write(&path, &text).unwrap();
        assert_eq!(
            read_metadata::<Metadata>(&path).unwrap(),
            Metadata { revision: 1 }
        );
        text.push(' ');
        fs::write(&path, text).unwrap();
        assert!(matches!(
            read_metadata::<Metadata>(&path),
            Err(StorageError::Limit(_))
        ));
        #[derive(Serialize)]
        struct Large {
            payload: String,
        }
        let target = root.path().join("large.toml");
        assert!(matches!(
            atomic_metadata(
                &target,
                &Large {
                    payload: "x".repeat(MAX_METADATA_BYTES as usize)
                }
            ),
            Err(StorageError::Limit(_))
        ));
        assert!(!target.exists());
        assert!(!target.with_extension("toml.tmp").exists());
    }

    #[test]
    fn malformed_toml_unknown_fields_and_invalid_utf8_fail_explicitly() {
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        for text in ["[", "revision = -1", "revision = 1\nunknown = 2"] {
            fs::write(&path, text).unwrap();
            assert!(matches!(
                read_metadata::<Metadata>(&path),
                Err(StorageError::Toml(_))
            ));
        }
        fs::write(&path, [0xff]).unwrap();
        assert!(matches!(
            read_metadata::<Metadata>(&path),
            Err(StorageError::Io(_))
        ));
    }

    #[test]
    fn directory_helpers_preserve_existing_objects_and_report_missing_parents() {
        let root = tempdir().unwrap();
        let child = root.path().join("child");
        ensure_directory(&child).unwrap();
        ensure_directory(&child).unwrap();
        assert!(matches!(
            open_regular(&child),
            Err(StorageError::Corrupt(_))
        ));
        let file = root.path().join("file");
        fs::write(&file, b"existing").unwrap();
        assert!(matches!(directory(&file), Err(StorageError::Corrupt(_))));
        assert!(matches!(
            ensure_directory(&file),
            Err(StorageError::Corrupt(_))
        ));
        assert_eq!(fs::read(&file).unwrap(), b"existing");
        assert!(matches!(
            ensure_directory(&root.path().join("missing/child")),
            Err(StorageError::Io(_))
        ));
        assert!(matches!(
            open_regular(&root.path().join("missing")),
            Err(StorageError::Io(_))
        ));
        assert!(matches!(
            sync_directory(&root.path().join("missing")),
            Err(StorageError::Io(_))
        ));
    }

    #[test]
    fn retired_cleanup_validates_every_entry_before_removing_files() {
        let root = tempdir().unwrap();
        let generation = root.path().join("gen_1");
        fs::create_dir(&generation).unwrap();
        let known = generation.join("segment.meta");
        fs::write(&known, b"evidence").unwrap();
        let unexpected = generation.join("nested");
        fs::create_dir(&unexpected).unwrap();
        assert!(matches!(
            remove_generation(&generation),
            Err(StorageError::Corrupt(_))
        ));
        assert_eq!(fs::read(&known).unwrap(), b"evidence");
        fs::remove_dir(unexpected).unwrap();
        remove_generation(&generation).unwrap();
        assert!(!generation.exists());
    }

    #[test]
    fn serialization_failure_does_not_touch_the_target() {
        struct Fails;
        impl Serialize for Fails {
            fn serialize<S: serde::Serializer>(
                &self,
                _: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("injected encoding failure"))
            }
        }
        let root = tempdir().unwrap();
        let path = root.path().join("metadata.toml");
        fs::write(&path, b"original").unwrap();
        assert!(matches!(
            atomic_metadata(&path, &Fails),
            Err(StorageError::Encode(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), b"original");
        assert!(!path.with_extension("toml.tmp").exists());
    }

    #[cfg(unix)]
    #[test]
    fn file_and_directory_symlinks_are_rejected_without_following_them() {
        use std::os::unix::fs::symlink;
        let root = tempdir().unwrap();
        let target = root.path().join("target");
        fs::write(&target, b"revision = 1").unwrap();
        let link = root.path().join("link");
        symlink(&target, &link).unwrap();
        assert!(matches!(open_regular(&link), Err(StorageError::Corrupt(_))));
        let dir_link = root.path().join("dir_link");
        symlink(root.path(), &dir_link).unwrap();
        assert!(matches!(
            directory(&dir_link),
            Err(StorageError::Corrupt(_))
        ));
    }
}
