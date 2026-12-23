use peerline_core::manifest::{EntryKind, ManifestEntry};
use std::{
    ffi::OsStr,
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
use walkdir::WalkDir;

const HASH_BUFFER_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceEntry {
    pub source_path: PathBuf,
    pub relative_path: PathBuf,
    pub manifest_entry: ManifestEntry,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataEntry {
    pub source_path: PathBuf,
    pub relative_path: PathBuf,
    pub kind: EntryKind,
    pub size: u64,
}

impl MetadataEntry {
    pub fn to_manifest_entry(&self) -> ManifestEntry {
        ManifestEntry {
            path: self.relative_path.clone(),
            kind: self.kind,
            size: self.size,
            blake3: None,
        }
    }
}

/// Fast metadata-only scan (`stat` without reading file contents) for cut-through streaming.
pub fn scan_metadata(paths: &[PathBuf]) -> anyhow::Result<Vec<MetadataEntry>> {
    scan_metadata_checked(paths, &|| Ok(()))
}

pub(crate) fn scan_metadata_checked(
    paths: &[PathBuf],
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<Vec<MetadataEntry>> {
    let mut entries = Vec::new();
    for path in paths {
        check()?;
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() {
            anyhow::bail!("symbolic links are not supported: {}", path.display());
        }
        if metadata.is_dir() {
            let base_name = transfer_base_name(path)?;
            scan_directory_metadata(path, &base_name, &mut entries, check)?;
        } else if metadata.is_file() {
            let file_name = path
                .file_name()
                .ok_or_else(|| anyhow::anyhow!("file path has no file name: {}", path.display()))?;
            entries.push(MetadataEntry {
                source_path: path.clone(),
                relative_path: file_name.into(),
                kind: EntryKind::File,
                size: metadata.len(),
            });
        } else {
            anyhow::bail!("unsupported filesystem entry: {}", path.display());
        }
    }
    entries.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(entries)
}

fn scan_directory_metadata(
    root: &Path,
    base_name: &Path,
    entries: &mut Vec<MetadataEntry>,
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    for item in WalkDir::new(root).follow_links(false).sort_by_file_name() {
        check()?;
        let item = item?;
        let path = item.path();
        let relative = if path == root {
            base_name.to_path_buf()
        } else {
            base_name.join(path.strip_prefix(root)?)
        };
        let file_type = item.file_type();
        if file_type.is_symlink() {
            anyhow::bail!("symbolic links are not supported: {}", path.display());
        }
        if file_type.is_dir() {
            entries.push(MetadataEntry {
                source_path: path.to_path_buf(),
                relative_path: relative,
                kind: EntryKind::Directory,
                size: 0,
            });
        } else if file_type.is_file() {
            let metadata = item.metadata()?;
            entries.push(MetadataEntry {
                source_path: path.to_path_buf(),
                relative_path: relative,
                kind: EntryKind::File,
                size: metadata.len(),
            });
        } else {
            anyhow::bail!("unsupported filesystem entry: {}", path.display());
        }
    }
    Ok(())
}

pub fn scan_sources(paths: &[PathBuf]) -> anyhow::Result<Vec<SourceEntry>> {
    let metadata = scan_metadata(paths)?;
    hash_metadata_entries_parallel(metadata)
}

fn hash_metadata_entries_parallel(
    metadata: Vec<MetadataEntry>,
) -> anyhow::Result<Vec<SourceEntry>> {
    let file_count = metadata
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .count();
    let parallelism = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(8);
    if file_count <= 1 || parallelism <= 1 {
        let mut entries = Vec::with_capacity(metadata.len());
        for entry in metadata {
            let blake3 = match entry.kind {
                EntryKind::Directory => None,
                EntryKind::File => Some(hash_file(&entry.source_path, &|| Ok(()))?),
            };
            entries.push(SourceEntry {
                source_path: entry.source_path,
                relative_path: entry.relative_path.clone(),
                manifest_entry: ManifestEntry {
                    path: entry.relative_path,
                    kind: entry.kind,
                    size: entry.size,
                    blake3,
                },
            });
        }
        return Ok(entries);
    }

    type HashSlot = std::sync::Mutex<Option<anyhow::Result<Option<[u8; 32]>>>>;
    let next_index = AtomicUsize::new(0);
    let results: Vec<HashSlot> = (0..metadata.len())
        .map(|_| std::sync::Mutex::new(None))
        .collect();
    let aborted = std::sync::atomic::AtomicBool::new(false);

    std::thread::scope(|scope| {
        for _ in 0..parallelism.min(file_count) {
            scope.spawn(|| {
                while !aborted.load(Ordering::Relaxed) {
                    let index = next_index.fetch_add(1, Ordering::Relaxed);
                    if index >= metadata.len() {
                        break;
                    }
                    let item = &metadata[index];
                    let outcome = match item.kind {
                        EntryKind::Directory => Ok(None),
                        EntryKind::File => hash_file(&item.source_path, &|| {
                            anyhow::ensure!(!aborted.load(Ordering::Relaxed), "scan aborted");
                            Ok(())
                        })
                        .map(Some),
                    };
                    if outcome.is_err() {
                        aborted.store(true, Ordering::Relaxed);
                    }
                    *results[index].lock().expect("hash result mutex") = Some(outcome);
                }
            });
        }
    });

    let mut entries = Vec::with_capacity(metadata.len());
    for (entry, slot) in metadata.into_iter().zip(results) {
        let blake3 = slot
            .into_inner()
            .expect("hash result mutex")
            .unwrap_or_else(|| Err(anyhow::anyhow!("file hashing stopped early")))?;
        entries.push(SourceEntry {
            source_path: entry.source_path,
            relative_path: entry.relative_path.clone(),
            manifest_entry: ManifestEntry {
                path: entry.relative_path,
                kind: entry.kind,
                size: entry.size,
                blake3,
            },
        });
    }
    Ok(entries)
}

fn transfer_base_name(path: &Path) -> anyhow::Result<PathBuf> {
    if let Some(name) = path
        .file_name()
        .filter(|name| !name.is_empty() && *name != OsStr::new("."))
    {
        return Ok(PathBuf::from(name));
    }

    let canonical = std::fs::canonicalize(path)?;
    let name = canonical.file_name().ok_or_else(|| {
        anyhow::anyhow!(
            "directory path has no transferable base name: {}",
            path.display()
        )
    })?;
    Ok(PathBuf::from(name))
}

fn hash_file(path: &Path, check: &impl Fn() -> anyhow::Result<()>) -> anyhow::Result<[u8; 32]> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; HASH_BUFFER_BYTES];
    loop {
        check()?;
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(*hasher.finalize().as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::fs;

    #[test]
    fn scans_directory_with_base_name() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("folder");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("a.txt"), "hello").unwrap();
        let entries = scan_sources(&[root]).unwrap();
        assert!(
            entries
                .iter()
                .any(|entry| entry.relative_path == Path::new("folder"))
        );
        assert!(
            entries
                .iter()
                .any(|entry| entry.relative_path == Path::new("folder/a.txt"))
        );
    }

    #[test]
    fn metadata_scan_matches_source_scan_paths_and_sizes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("folder");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("a.txt"), "hello").unwrap();
        std::fs::write(root.join("b.txt"), "peerline").unwrap();

        let meta = scan_metadata(std::slice::from_ref(&root)).unwrap();
        let full = scan_sources(std::slice::from_ref(&root)).unwrap();
        assert_eq!(meta.len(), full.len());
        for (m, f) in meta.iter().zip(full.iter()) {
            assert_eq!(m.relative_path, f.relative_path);
            assert_eq!(m.kind, f.manifest_entry.kind);
            assert_eq!(m.size, f.manifest_entry.size);
        }
    }

    #[test]
    fn current_directory_has_transferable_base_name() {
        let base_name = transfer_base_name(Path::new(".")).unwrap();
        assert!(!base_name.as_os_str().is_empty());
        assert_ne!(base_name, Path::new("."));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_nested_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("folder");
        let nested = root.join("nested");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&nested).unwrap();
        fs::write(root.join("target.txt"), "secret").unwrap();
        symlink(root.join("target.txt"), nested.join("link.txt")).unwrap();

        assert!(scan_sources(std::slice::from_ref(&root)).is_err());
        assert!(scan_metadata(&[root]).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_top_level_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target.txt");
        let link = temp.path().join("link.txt");
        std::fs::write(&target, "secret").unwrap();
        symlink(&target, &link).unwrap();

        assert!(scan_sources(std::slice::from_ref(&link)).is_err());
        assert!(scan_metadata(&[link]).is_err());
    }
}
