use crate::{
    compression::resolved_compression_for_size,
    scan::{SourceEntry, scan_sources_checked},
};
use anyhow::Context;
use peerline_core::{
    Compression, Manifest, ManifestEntry, ResourceId, TransferId,
    manifest::EntryKind,
    path::{non_overwriting_path, safe_join_relative},
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::{
    fs,
    io::{self, BufReader, BufWriter, Cursor, Read, Seek, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use zstd::stream::write::Encoder as ZstdEncoder;

const ARCHIVE_FILE_CHUNK_SIZE: usize = 64 * 1024;
const ZSTD_COMPRESSION_LEVEL: i32 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArchiveFrame {
    Manifest(Manifest),
    Directory {
        path: PathBuf,
    },
    FileStart {
        path: PathBuf,
        size: u64,
        blake3: [u8; 32],
    },
    FileChunk {
        bytes: Vec<u8>,
    },
    FileEnd,
}

#[derive(Debug)]
pub struct Archive {
    pub manifest: Manifest,
    pub compression: Compression,
    pub resource_id: ResourceId,
    file: NamedTempFile,
    len: u64,
}

impl Archive {
    pub fn reader(&self) -> anyhow::Result<fs::File> {
        Ok(self.file.reopen()?)
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn from_existing(
        manifest: Manifest,
        compression: Compression,
        resource_id: ResourceId,
        mut reader: fs::File,
        len: u64,
    ) -> anyhow::Result<Self> {
        let mut file = NamedTempFile::new()?;
        io::copy(&mut reader, file.as_file_mut())?;
        file.as_file_mut().flush()?;
        Ok(Self {
            manifest,
            compression,
            resource_id,
            file,
            len,
        })
    }
}

pub fn create_archive(paths: &[PathBuf], compression: Compression) -> anyhow::Result<Archive> {
    create_archive_checked(paths, compression, || Ok(()))
}

/// A mobile caller may cancel while scanning sources or writing archive frames.
pub fn create_archive_checked(
    paths: &[PathBuf],
    compression: Compression,
    check: impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<Archive> {
    let sources = scan_sources_checked(paths, &check)?;
    let manifest_entries = sources
        .iter()
        .map(|source| source.manifest_entry.clone())
        .collect::<Vec<_>>();
    let mut manifest = Manifest::new(compression, manifest_entries);
    let mut actual_compression = resolved_compression_for_size(compression, manifest.total_bytes);
    // Auto's historical threshold counts serialized framing too. Only tiny inputs
    // need an exact count. Spill to disk for a tree with many empty entries.
    let mut small_body = None;
    if compression == Compression::Auto && actual_compression == Compression::None {
        let mut body = tempfile::spooled_tempfile(1024);
        write_archive_body(&mut body, &sources, &check)?;
        let raw_len = archive_frame_len(&ArchiveFrame::Manifest(manifest.clone()))? as u64
            + body.stream_position()?;
        actual_compression = resolved_compression_for_size(compression, raw_len);
        body.rewind()?;
        small_body = Some(body);
    }
    manifest.compression = actual_compression;
    manifest.id = deterministic_manifest_id(actual_compression, &manifest.entries);

    let mut write_raw = |writer: &mut dyn Write| -> anyhow::Result<()> {
        write_frame(&mut *writer, &ArchiveFrame::Manifest(manifest.clone()))?;
        if let Some(body) = &mut small_body {
            io::copy(body, writer)?;
        } else {
            write_archive_body(writer, &sources, &check)?;
        }
        Ok(())
    };

    let mut file = NamedTempFile::new()?;
    let mut hasher = blake3::Hasher::new();
    {
        let mut output = BufWriter::with_capacity(
            256 * 1024,
            HashingWriter {
                file: file.as_file_mut(),
                hasher: &mut hasher,
            },
        );
        match actual_compression {
            Compression::None => write_raw(&mut output)?,
            Compression::Zstd | Compression::Auto => {
                let mut encoder = ZstdEncoder::new(&mut output, ZSTD_COMPRESSION_LEVEL)?;
                write_raw(&mut encoder)?;
                encoder.finish()?;
            }
            Compression::Lzma => {
                let mut raw = tempfile::tempfile()?;
                let mut writer = BufWriter::new(&mut raw);
                write_raw(&mut writer)?;
                writer.flush()?;
                drop(writer);
                raw.rewind()?;
                lzma_rs::lzma_compress(&mut BufReader::new(raw), &mut output)?;
            }
        }
        output.flush()?;
    }
    let resource_id = ResourceId::from_bytes(*hasher.finalize().as_bytes());
    let len = file.as_file().metadata()?.len();

    Ok(Archive {
        manifest,
        compression: actual_compression,
        resource_id,
        file,
        len,
    })
}

pub fn resource_id_for_reader(mut reader: impl Read) -> anyhow::Result<ResourceId> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(ResourceId::from_bytes(*hasher.finalize().as_bytes()))
}

struct HashingWriter<'a> {
    file: &'a mut fs::File,
    hasher: &'a mut blake3::Hasher,
}

impl Write for HashingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.hasher.update(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn deterministic_manifest_id(compression: Compression, entries: &[ManifestEntry]) -> TransferId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"peerline:manifest-id:v1");
    hasher.update(&[compression_tag(compression)]);
    for entry in entries {
        hasher.update(&[entry_kind_tag(entry.kind)]);
        let path = entry.path.to_string_lossy();
        hasher.update(&(path.len() as u64).to_be_bytes());
        hasher.update(path.as_bytes());
        hasher.update(&entry.size.to_be_bytes());
        if let Some(hash) = entry.blake3 {
            hasher.update(&[1]);
            hasher.update(&hash);
        } else {
            hasher.update(&[0]);
        }
    }
    let hash = hasher.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&hash.as_bytes()[..16]);
    TransferId::from_bytes(id)
}

fn compression_tag(compression: Compression) -> u8 {
    match compression {
        Compression::Auto => 0,
        Compression::None => 1,
        Compression::Zstd => 2,
        Compression::Lzma => 3,
    }
}

fn entry_kind_tag(kind: EntryKind) -> u8 {
    match kind {
        EntryKind::File => 1,
        EntryKind::Directory => 2,
    }
}

fn write_archive_body(
    writer: &mut dyn Write,
    sources: &[SourceEntry],
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    for source in sources {
        check()?;
        match source.manifest_entry.kind {
            EntryKind::Directory => {
                write_frame(
                    &mut *writer,
                    &ArchiveFrame::Directory {
                        path: source.relative_path.clone(),
                    },
                )?;
            }
            EntryKind::File => {
                let mut file = fs::File::open(&source.source_path)?;
                let size = source.manifest_entry.size;
                let hash = source
                    .manifest_entry
                    .blake3
                    .ok_or_else(|| anyhow::anyhow!("file entry missing hash"))?;
                write_frame(
                    &mut *writer,
                    &ArchiveFrame::FileStart {
                        path: source.relative_path.clone(),
                        size,
                        blake3: hash,
                    },
                )?;
                let mut buffer = [0u8; ARCHIVE_FILE_CHUNK_SIZE];
                loop {
                    check()?;
                    let read = file.read(&mut buffer)?;
                    if read == 0 {
                        break;
                    }
                    write_frame(
                        &mut *writer,
                        &ArchiveFrame::FileChunk {
                            bytes: buffer[..read].to_vec(),
                        },
                    )?;
                }
                write_frame(&mut *writer, &ArchiveFrame::FileEnd)?;
            }
        }
    }
    Ok(())
}

pub fn unpack_archive(
    destination: &Path,
    compression: Compression,
    bytes: &[u8],
    overwrite: bool,
) -> anyhow::Result<Manifest> {
    unpack_archive_from_reader(destination, compression, Cursor::new(bytes), overwrite)
}

pub fn unpack_archive_from_reader<R: Read>(
    destination: &Path,
    compression: Compression,
    reader: R,
    overwrite: bool,
) -> anyhow::Result<Manifest> {
    unpack_archive_with_scratch(destination, destination, compression, reader, overwrite)
}

/// Keep unverified files in a private directory on the destination filesystem.
pub fn unpack_archive_with_scratch<R: Read>(
    destination: &Path,
    scratch: &Path,
    compression: Compression,
    reader: R,
    overwrite: bool,
) -> anyhow::Result<Manifest> {
    match compression {
        Compression::None => unpack_raw_archive(destination, scratch, reader, overwrite),
        Compression::Zstd | Compression::Auto => {
            let decoder = zstd::stream::read::Decoder::new(reader)?;
            unpack_raw_archive(destination, scratch, decoder, overwrite)
        }
        Compression::Lzma => {
            fs::create_dir_all(scratch)?;
            let mut decoded = NamedTempFile::new_in(scratch)?;
            {
                let mut input = io::BufReader::new(reader);
                lzma_rs::lzma_decompress(&mut input, decoded.as_file_mut())?;
                decoded.as_file_mut().flush()?;
            }
            unpack_raw_archive(destination, scratch, decoded.reopen()?, overwrite)
        }
    }
}

fn unpack_raw_archive<R: Read>(
    destination: &Path,
    scratch: &Path,
    mut reader: R,
    overwrite: bool,
) -> anyhow::Result<Manifest> {
    let first = read_frame(&mut reader)?
        .ok_or_else(|| anyhow::anyhow!("archive does not contain a manifest"))?;
    let mut manifest = match first {
        ArchiveFrame::Manifest(manifest) => manifest,
        _ => anyhow::bail!("archive must start with a manifest"),
    };
    validate_manifest_entries(&manifest.entries)?;
    let mut remaining_entries = expected_manifest_entries(&manifest)?;
    let output_paths = legacy_windows_paths(&manifest.entries)?;
    let output_path = |wire: &Path| -> anyhow::Result<PathBuf> {
        safe_join_relative(
            destination,
            output_paths.get(wire).map_or(wire, PathBuf::as_path),
        )
        .with_context(|| format!("invalid output path {}", wire.display()))
    };

    let mut current_file: Option<ActiveFile> = None;
    while let Some(frame) = read_frame(&mut reader)? {
        match frame {
            ArchiveFrame::Manifest(_) => anyhow::bail!("duplicate manifest frame"),
            ArchiveFrame::Directory { path } => {
                let entry = take_expected_manifest_entry(
                    &mut remaining_entries,
                    &path,
                    EntryKind::Directory,
                )?;
                if entry.size != 0 || entry.blake3.is_some() {
                    anyhow::bail!(
                        "directory manifest entry carried file metadata for {}",
                        path.display()
                    );
                }
                fs::create_dir_all(output_path(&path)?)?;
            }
            ArchiveFrame::FileStart { path, size, blake3 } => {
                if current_file.is_some() {
                    anyhow::bail!("nested file frame");
                }
                let entry = expected_manifest_entry(&remaining_entries, &path, EntryKind::File)?;
                if entry.size != size || entry.blake3 != Some(blake3) {
                    anyhow::bail!("file frame metadata mismatch for {}", path.display());
                }
                fs::create_dir_all(scratch)?;
                current_file = Some(ActiveFile {
                    relative: path,
                    temp_file: NamedTempFile::new_in(scratch)?,
                    expected_size: size,
                    expected_hash: blake3,
                    hasher: blake3::Hasher::new(),
                    bytes_written: 0,
                });
            }
            ArchiveFrame::FileChunk { bytes } => {
                let Some(active) = current_file.as_mut() else {
                    anyhow::bail!("file chunk without file start");
                };
                active.temp_file.as_file_mut().write_all(&bytes)?;
                active.hasher.update(&bytes);
                active.bytes_written += bytes.len() as u64;
                if active.bytes_written > active.expected_size {
                    anyhow::bail!(
                        "file larger than manifest size for {}",
                        active.relative.display()
                    );
                }
            }
            ArchiveFrame::FileEnd => {
                let Some(mut active) = current_file.take() else {
                    anyhow::bail!("file end without file start");
                };
                active.temp_file.as_file_mut().sync_all()?;
                if active.bytes_written != active.expected_size {
                    anyhow::bail!("file size mismatch for {}", active.relative.display());
                }
                if *active.hasher.finalize().as_bytes() != active.expected_hash {
                    anyhow::bail!("file hash mismatch for {}", active.relative.display());
                }
                let mut path = output_path(&active.relative)?;
                if !overwrite {
                    path = non_overwriting_path(&path);
                }
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                active.temp_file.persist(&path)?;
                if remaining_entries
                    .remove(active.relative.as_path())
                    .is_none()
                {
                    anyhow::bail!(
                        "file manifest entry already consumed or missing for {}",
                        active.relative.display()
                    );
                }
            }
        }
    }

    if current_file.is_some() {
        anyhow::bail!("archive ended inside a file");
    }

    if !remaining_entries.is_empty() {
        let missing = remaining_entries
            .keys()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        anyhow::bail!("archive is missing manifest entries: {missing}");
    }

    if !output_paths.is_empty() {
        for entry in &mut manifest.entries {
            if let Some(path) = output_paths.get(&entry.path) {
                entry.path.clone_from(path);
            }
        }
    }
    Ok(manifest)
}

/// v4 senders serialize native paths. On POSIX, recognize a Windows tree only
/// when every backslash-delimited child has an explicitly declared directory
/// parent and the archive contains no POSIX hierarchy. Keep wire keys intact
/// for matching frames and checking the original archive hash.
fn legacy_windows_paths(entries: &[ManifestEntry]) -> anyhow::Result<HashMap<PathBuf, PathBuf>> {
    let mut paths = HashMap::new();
    if cfg!(windows) {
        return Ok(paths);
    }
    let mut children = Vec::new();
    for entry in entries {
        let Some(name) = entry.path.to_str() else {
            return Ok(paths);
        };
        if name.contains('/') {
            return Ok(paths);
        }
        if let Some((parent, _)) = name.rsplit_once('\\') {
            children.push((name, parent));
        }
    }
    if children.is_empty() {
        return Ok(paths);
    }
    let directories: std::collections::HashSet<_> = entries
        .iter()
        .filter(|entry| entry.kind == EntryKind::Directory)
        .map(|entry| entry.path.as_path())
        .collect();
    if !children
        .iter()
        .all(|(_, parent)| directories.contains(Path::new(parent)))
    {
        return Ok(paths);
    }
    for (wire, _) in children {
        let local = PathBuf::from(wire.replace('\\', "/"));
        peerline_core::path::validate_relative_path(&local)
            .with_context(|| format!("invalid Windows manifest path {wire}"))?;
        paths.insert(PathBuf::from(wire), local);
    }
    Ok(paths)
}

fn archive_frame_len(frame: &ArchiveFrame) -> anyhow::Result<usize> {
    Ok(postcard::to_allocvec(frame)?.len())
}

struct ActiveFile {
    relative: PathBuf,
    temp_file: NamedTempFile,
    expected_size: u64,
    expected_hash: [u8; 32],
    hasher: blake3::Hasher,
    bytes_written: u64,
}

fn validate_manifest_entries(entries: &[ManifestEntry]) -> anyhow::Result<()> {
    for entry in entries {
        peerline_core::path::validate_relative_path(&entry.path)
            .with_context(|| format!("invalid manifest path {}", entry.path.display()))?;
        match entry.kind {
            EntryKind::File if entry.blake3.is_none() => {
                anyhow::bail!(
                    "file manifest entry missing hash for {}",
                    entry.path.display()
                )
            }
            EntryKind::Directory if entry.blake3.is_some() || entry.size != 0 => {
                anyhow::bail!(
                    "directory manifest entry must not carry file metadata for {}",
                    entry.path.display()
                )
            }
            _ => {}
        }
    }
    Ok(())
}

fn expected_manifest_entries(
    manifest: &Manifest,
) -> anyhow::Result<HashMap<&Path, &ManifestEntry>> {
    let mut entries = HashMap::new();
    for entry in &manifest.entries {
        if entries.insert(entry.path.as_path(), entry).is_some() {
            anyhow::bail!("duplicate manifest entry for {}", entry.path.display());
        }
    }
    Ok(entries)
}

fn take_expected_manifest_entry<'a>(
    entries: &mut HashMap<&Path, &'a ManifestEntry>,
    path: &Path,
    kind: EntryKind,
) -> anyhow::Result<&'a ManifestEntry> {
    let Some(entry) = entries.get(path) else {
        anyhow::bail!("unexpected archive entry for {}", path.display());
    };
    if entry.kind != kind {
        anyhow::bail!("manifest entry kind mismatch for {}", path.display());
    }
    Ok(entries
        .remove(path)
        .expect("entry must still exist after successful lookup"))
}

fn expected_manifest_entry<'a>(
    entries: &'a HashMap<&Path, &ManifestEntry>,
    path: &Path,
    kind: EntryKind,
) -> anyhow::Result<&'a ManifestEntry> {
    let Some(entry) = entries.get(path) else {
        anyhow::bail!("unexpected archive entry for {}", path.display());
    };
    if entry.kind != kind {
        anyhow::bail!("manifest entry kind mismatch for {}", path.display());
    }
    Ok(entry)
}

pub fn write_frame(mut writer: impl Write, frame: &ArchiveFrame) -> anyhow::Result<()> {
    let payload = postcard::to_allocvec(frame)?;
    writer.write_all(&(payload.len() as u32).to_be_bytes())?;
    writer.write_all(&payload)?;
    Ok(())
}

pub fn read_frame(mut reader: impl Read) -> anyhow::Result<Option<ArchiveFrame>> {
    let mut len = [0u8; 4];
    let prefix = loop {
        match reader.read(&mut len) {
            Ok(0) => return Ok(None),
            Ok(n) => break n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    };
    reader.read_exact(&mut len[prefix..])?;
    let len = u32::from_be_bytes(len) as usize;
    // Read ordinary file frames directly. Grow large manifest buffers as data arrives.
    let mut payload = vec![0u8; len.min(ARCHIVE_FILE_CHUNK_SIZE + 16)];
    reader.read_exact(&mut payload)?;
    if payload.len() < len {
        reader
            .take((len - payload.len()) as u64)
            .read_to_end(&mut payload)?;
        anyhow::ensure!(payload.len() == len, "truncated archive frame");
    }
    Ok(Some(postcard::from_bytes(&payload)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn preparation_can_stop_while_hashing_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.bin");
        fs::File::create(&path)
            .unwrap()
            .set_len(16 * 1024 * 1024)
            .unwrap();
        let checks = std::cell::Cell::new(0);
        let result = create_archive_checked(&[path], Compression::Auto, || {
            checks.set(checks.get() + 1);
            anyhow::ensure!(checks.get() < 4, "cancelled by sender");
            Ok(())
        });
        assert_eq!(result.unwrap_err().to_string(), "cancelled by sender");
    }

    #[cfg(unix)]
    #[test]
    fn windows_tree_extracts_hierarchically_without_rewriting_the_wire() {
        let entries = ["tree", r"tree\child", r"tree\child\empty"].map(ManifestEntry::directory);
        let manifest = Manifest::new(Compression::None, entries.to_vec());
        let mut archive = Vec::new();
        write_frame(&mut archive, &ArchiveFrame::Manifest(manifest)).unwrap();
        for entry in entries {
            write_frame(&mut archive, &ArchiveFrame::Directory { path: entry.path }).unwrap();
        }
        let output = tempfile::tempdir().unwrap();
        let decoded =
            unpack_archive_from_reader(output.path(), Compression::None, &archive[..], false)
                .unwrap();
        assert!(output.path().join("tree/child/empty").is_dir());
        assert_eq!(decoded.entries[2].path, Path::new("tree/child/empty"));
        assert_eq!(output.path().read_dir().unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn keeps_literal_backslashes_and_checks_converted_paths() {
        let literal = ManifestEntry::directory(r"a\b");
        assert!(
            legacy_windows_paths(std::slice::from_ref(&literal))
                .unwrap()
                .is_empty()
        );
        assert!(
            legacy_windows_paths(&[
                ManifestEntry::directory("a"),
                literal,
                ManifestEntry::directory("a/c")
            ])
            .unwrap()
            .is_empty()
        );
        assert!(
            legacy_windows_paths(&[
                ManifestEntry::directory("a"),
                ManifestEntry::directory(r"a\..")
            ])
            .is_err()
        );
    }

    struct ChunkedReader<R> {
        inner: R,
        max_chunk: usize,
    }

    impl<R: Read> ChunkedReader<R> {
        fn new(inner: R, max_chunk: usize) -> Self {
            Self { inner, max_chunk }
        }
    }

    impl<R: Read> Read for ChunkedReader<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let limit = buf.len().min(self.max_chunk.max(1));
            self.inner.read(&mut buf[..limit])
        }
    }

    #[test]
    fn archives_and_unpacks_folder() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src");
        let dst = temp.path().join("dst");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("a.txt"), "hello").unwrap();
        let archive = create_archive(std::slice::from_ref(&src), Compression::Zstd).unwrap();
        let manifest =
            unpack_archive_from_reader(&dst, archive.compression, archive.reader().unwrap(), false)
                .unwrap();
        assert_eq!(manifest.entries.len(), 2);
        assert_eq!(fs::read_to_string(dst.join("src/a.txt")).unwrap(), "hello");
    }

    #[test]
    fn does_not_overwrite_by_default() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("a.txt");
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();
        fs::write(&src, "new").unwrap();
        fs::write(dst.join("a.txt"), "old").unwrap();
        let archive = create_archive(&[src], Compression::None).unwrap();
        unpack_archive_from_reader(&dst, archive.compression, archive.reader().unwrap(), false)
            .unwrap();
        assert_eq!(fs::read_to_string(dst.join("a.txt")).unwrap(), "old");
        assert_eq!(fs::read_to_string(dst.join("a (1).txt")).unwrap(), "new");
    }

    #[test]
    fn auto_compression_manifest_matches_resolved_compression() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("tiny.txt");
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();
        fs::write(&src, "tiny").unwrap();

        let archive = create_archive(&[src], Compression::Auto).unwrap();
        assert_eq!(archive.compression, Compression::None);
        assert_eq!(archive.manifest.compression, Compression::None);

        let manifest =
            unpack_archive_from_reader(&dst, archive.compression, archive.reader().unwrap(), false)
                .unwrap();
        assert_eq!(manifest.compression, Compression::None);
    }

    #[test]
    fn current_directory_root_name_is_stable() {
        let temp = tempfile::tempdir().unwrap();
        let cwd = temp.path().join("src");
        fs::create_dir(&cwd).unwrap();
        fs::write(cwd.join("a.txt"), "hello").unwrap();

        let archive = create_archive(&[cwd.join(".")], Compression::None).unwrap();
        assert!(
            archive
                .manifest
                .entries
                .iter()
                .any(|entry| entry.path == Path::new("src/a.txt"))
        );
    }

    #[test]
    fn large_files_are_split_into_archive_chunks() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("large.bin");
        fs::write(&src, vec![7u8; ARCHIVE_FILE_CHUNK_SIZE * 2 + 11]).unwrap();

        let archive = create_archive(&[src], Compression::None).unwrap();
        let mut cursor = archive.reader().unwrap();
        let mut chunk_sizes = Vec::new();
        while let Some(frame) = read_frame(&mut cursor).unwrap() {
            if let ArchiveFrame::FileChunk { bytes } = frame {
                chunk_sizes.push(bytes.len());
            }
        }

        assert_eq!(
            chunk_sizes,
            vec![ARCHIVE_FILE_CHUNK_SIZE, ARCHIVE_FILE_CHUNK_SIZE, 11]
        );
    }

    #[test]
    fn streaming_writer_preserves_previous_archive_ids_for_resume() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("stable.bin");
        // Generated with the pre-streaming archive writer and the locked codecs.
        for (len, compression, expected) in [
            (
                800,
                Compression::Auto,
                "89ff61f13d6b92ab637b987d7771e371fbf25a7e5a11ce26d4817d483d189af9",
            ),
            (
                950,
                Compression::Auto,
                "16bba6c88d269ba03a41840d88b2dbc8172d223c9da78b4459e4441d93fb6e45",
            ),
            (
                262157,
                Compression::Zstd,
                "e5ae258d8d182ce70ddaaae530996c2adef6eb187165275195e23f91db49873d",
            ),
            (
                262157,
                Compression::None,
                "2cbba8ddb927ca85f92edc50628b45763707ad124babb2530defdc5137c83438",
            ),
            (
                262157,
                Compression::Lzma,
                "c7a3f66e1eb2116756f4e07fade0c2276fe075d2d5ecc37338acc191cd8a5f10",
            ),
        ] {
            let bytes = (0..len).map(|i| (i % 193) as u8).collect::<Vec<_>>();
            fs::write(&path, bytes).unwrap();
            let archive = create_archive(std::slice::from_ref(&path), compression).unwrap();
            assert_eq!(archive.resource_id.hex(), expected);
            assert_eq!(
                resource_id_for_reader(archive.reader().unwrap()).unwrap(),
                archive.resource_id
            );
        }
    }

    #[test]
    fn archive_resource_id_is_stable_for_same_inputs() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("stable.txt");
        fs::write(&src, "same content").unwrap();

        let first = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();
        let second = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();

        assert_eq!(first.manifest.id, second.manifest.id);
        assert_eq!(first.resource_id, second.resource_id);
    }

    #[test]
    fn archive_resource_id_changes_when_content_changes() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("stable.txt");
        fs::write(&src, "first").unwrap();
        let first = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();

        fs::write(&src, "second").unwrap();
        let second = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();

        assert_ne!(first.resource_id, second.resource_id);
    }

    #[test]
    fn archive_resource_id_changes_when_path_changes() {
        let temp = tempfile::tempdir().unwrap();
        let left = temp.path().join("left.txt");
        let right = temp.path().join("right.txt");
        fs::write(&left, "same content").unwrap();
        fs::write(&right, "same content").unwrap();

        let first = create_archive(std::slice::from_ref(&left), Compression::None).unwrap();
        let second = create_archive(std::slice::from_ref(&right), Compression::None).unwrap();

        assert_ne!(first.resource_id, second.resource_id);
    }

    #[test]
    fn archive_resource_id_changes_when_compression_changes() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("stable.txt");
        fs::write(&src, vec![5u8; ARCHIVE_FILE_CHUNK_SIZE + 32]).unwrap();

        let uncompressed = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();
        let compressed = create_archive(std::slice::from_ref(&src), Compression::Zstd).unwrap();

        assert_ne!(uncompressed.resource_id, compressed.resource_id);
    }

    #[test]
    fn archive_reader_can_resume_from_offset() {
        use std::io::{Read, Seek};

        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("large.bin");
        fs::write(&src, vec![3u8; ARCHIVE_FILE_CHUNK_SIZE + 17]).unwrap();
        let archive = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();
        let mut full = Vec::new();
        archive.reader().unwrap().read_to_end(&mut full).unwrap();

        let offset = 13usize;
        let mut reader = archive.reader().unwrap();
        reader
            .seek(std::io::SeekFrom::Start(offset as u64))
            .unwrap();
        let mut suffix = Vec::new();
        reader.read_to_end(&mut suffix).unwrap();

        assert_eq!(suffix, full[offset..]);
    }

    #[test]
    fn large_files_roundtrip_through_tempfile_unpack() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("large.bin");
        let dst = temp.path().join("dst");
        let payload = vec![9u8; ARCHIVE_FILE_CHUNK_SIZE * 2 + 11];
        fs::create_dir(&dst).unwrap();
        fs::write(&src, &payload).unwrap();

        let archive = create_archive(&[src], Compression::None).unwrap();
        unpack_archive_from_reader(&dst, archive.compression, archive.reader().unwrap(), false)
            .unwrap();

        assert_eq!(fs::read(dst.join("large.bin")).unwrap(), payload);
    }

    #[test]
    fn fragmented_reader_roundtrips_compressed_archive() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("nested");
        let dst = temp.path().join("dst");
        fs::create_dir(&src).unwrap();
        fs::write(
            src.join("hello.txt"),
            vec![5u8; ARCHIVE_FILE_CHUNK_SIZE + 37],
        )
        .unwrap();
        fs::create_dir(&dst).unwrap();

        let archive = create_archive(std::slice::from_ref(&src), Compression::Zstd).unwrap();
        let reader = ChunkedReader::new(archive.reader().unwrap(), 7);
        let manifest =
            unpack_archive_from_reader(&dst, archive.compression, reader, false).unwrap();

        assert_eq!(manifest.entries.len(), 2);
        assert_eq!(
            fs::read(dst.join("nested/hello.txt")).unwrap(),
            vec![5u8; ARCHIVE_FILE_CHUNK_SIZE + 37]
        );
    }

    #[test]
    fn rejects_missing_manifest_entries() {
        let temp = tempfile::tempdir().unwrap();
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();

        let manifest = Manifest::new(
            Compression::None,
            vec![ManifestEntry::file("file.txt", 4, [1u8; 32])],
        );
        let mut archive = NamedTempFile::new().unwrap();
        write_frame(archive.as_file_mut(), &ArchiveFrame::Manifest(manifest)).unwrap();
        archive.as_file_mut().flush().unwrap();

        assert!(
            unpack_archive_from_reader(&dst, Compression::None, archive.reopen().unwrap(), false)
                .is_err()
        );
    }

    #[test]
    fn rejects_duplicate_manifest_entries() {
        let temp = tempfile::tempdir().unwrap();
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();

        let mut manifest = Manifest::new(
            Compression::None,
            vec![ManifestEntry::file("file.txt", 4, [1u8; 32])],
        );
        let duplicate = manifest.entries[0].clone();
        manifest.entries.push(duplicate);
        let mut archive = NamedTempFile::new().unwrap();
        write_frame(archive.as_file_mut(), &ArchiveFrame::Manifest(manifest)).unwrap();
        archive.as_file_mut().flush().unwrap();

        assert!(
            unpack_archive_from_reader(&dst, Compression::None, archive.reopen().unwrap(), false)
                .is_err()
        );
    }

    #[test]
    fn rejects_extra_manifest_entries() {
        let temp = tempfile::tempdir().unwrap();
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();

        let manifest = Manifest::new(
            Compression::None,
            vec![ManifestEntry::file("file.txt", 4, [1u8; 32])],
        );
        let mut archive = NamedTempFile::new().unwrap();
        write_frame(archive.as_file_mut(), &ArchiveFrame::Manifest(manifest)).unwrap();
        write_frame(
            archive.as_file_mut(),
            &ArchiveFrame::Directory {
                path: PathBuf::from("extra"),
            },
        )
        .unwrap();
        archive.as_file_mut().flush().unwrap();

        assert!(
            unpack_archive_from_reader(&dst, Compression::None, archive.reopen().unwrap(), false)
                .is_err()
        );
    }

    #[test]
    fn rejects_mismatched_file_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let dst = temp.path().join("dst");
        fs::create_dir(&dst).unwrap();

        let manifest = Manifest::new(
            Compression::None,
            vec![ManifestEntry::file("file.txt", 4, [1u8; 32])],
        );
        let mut archive = NamedTempFile::new().unwrap();
        write_frame(archive.as_file_mut(), &ArchiveFrame::Manifest(manifest)).unwrap();
        write_frame(
            archive.as_file_mut(),
            &ArchiveFrame::FileStart {
                path: PathBuf::from("file.txt"),
                size: 5,
                blake3: [2u8; 32],
            },
        )
        .unwrap();
        write_frame(
            archive.as_file_mut(),
            &ArchiveFrame::FileChunk {
                bytes: vec![1, 2, 3, 4, 5],
            },
        )
        .unwrap();
        write_frame(archive.as_file_mut(), &ArchiveFrame::FileEnd).unwrap();
        archive.as_file_mut().flush().unwrap();

        assert!(
            unpack_archive_from_reader(&dst, Compression::None, archive.reopen().unwrap(), false)
                .is_err()
        );
    }
}
