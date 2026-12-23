use crate::{
    compression::resolved_compression_for_size,
    scan::{MetadataEntry, scan_metadata_checked},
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
    io::{self, BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, mpsc as std_mpsc},
};
use tempfile::NamedTempFile;
use zstd::stream::write::Encoder as ZstdEncoder;

const ARCHIVE_FILE_CHUNK_SIZE: usize = 64 * 1024;
const FIRST_CUT_THROUGH_FILE_CHUNK_SIZE: usize = 16 * 1024;
const ZSTD_COMPRESSION_LEVEL: i32 = 3;
pub const INLINE_ARCHIVE_MAX_RAW_BYTES: u64 = 256 * 1024;
const PLAN_SAMPLE_MAX_FILES: usize = 8;
const PLAN_SAMPLE_SLICE_BYTES: usize = 8 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArchiveFrame {
    Manifest(Manifest),
    Directory { path: PathBuf },
    FileStart { path: PathBuf, size: u64 },
    FileChunk { bytes: Vec<u8> },
    FileEnd { blake3: [u8; 32] },
}

#[derive(Debug)]
pub struct Archive {
    pub manifest: Manifest,
    pub compression: Compression,
    pub resource_id: ResourceId,
    pub archive_blake3: [u8; 32],
    pub raw_archive_bytes: u64,
    pub files: usize,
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
        let mut hasher = blake3::Hasher::new();
        {
            let mut writer = HashingWriter {
                writer: file.as_file_mut(),
                hasher: &mut hasher,
            };
            io::copy(&mut reader, &mut writer)?;
            writer.flush()?;
        }
        let archive_blake3 = *hasher.finalize().as_bytes();
        let files = manifest
            .entries
            .iter()
            .filter(|entry| entry.kind == EntryKind::File)
            .count();
        Ok(Self {
            manifest,
            compression,
            resource_id,
            archive_blake3,
            raw_archive_bytes: len,
            files,
            file,
            len,
        })
    }
}

/// Fast cut-through transfer plan prepared via `stat` metadata (and in-memory buffering
/// for tiny inputs `<= 256 KiB`) so connection handshakes and first-batch streaming start
/// immediately without pre-archiving multi-gigabyte inputs to temporary disk files.
#[derive(Clone, Debug)]
pub struct TransferPlan {
    pub manifest: Manifest,
    pub compression: Compression,
    pub resource_id: ResourceId,
    pub archive_bytes: Option<u64>,
    pub raw_archive_bytes: u64,
    pub files: usize,
    payload: PlanPayload,
}

#[derive(Clone, Debug)]
enum PlanPayload {
    Inline {
        bytes: Arc<[u8]>,
        archive_blake3: [u8; 32],
    },
    CutThrough {
        entries: Arc<[MetadataEntry]>,
    },
}

impl TransferPlan {
    pub fn prepare(paths: &[PathBuf], compression: Compression) -> anyhow::Result<Self> {
        Self::prepare_checked(paths, compression, || Ok(()))
    }

    pub fn prepare_checked(
        paths: &[PathBuf],
        compression: Compression,
        check: impl Fn() -> anyhow::Result<()>,
    ) -> anyhow::Result<Self> {
        let entries = scan_metadata_checked(paths, &check)?;
        let files = entries
            .iter()
            .filter(|entry| entry.kind == EntryKind::File)
            .count();
        let manifest_entries = entries
            .iter()
            .map(MetadataEntry::to_manifest_entry)
            .collect::<Vec<_>>();
        let mut manifest = Manifest::new(compression, manifest_entries);
        let probe_raw_bytes = exact_raw_archive_len(&manifest, &entries, false)?;
        let actual_compression = resolved_compression_for_size(compression, probe_raw_bytes);
        manifest.compression = actual_compression;
        manifest.id = deterministic_manifest_id(actual_compression, &manifest.entries);

        let split_first_file_chunk = probe_raw_bytes > INLINE_ARCHIVE_MAX_RAW_BYTES;
        let raw_archive_bytes = exact_raw_archive_len(&manifest, &entries, split_first_file_chunk)?;

        if !split_first_file_chunk {
            let mut encoded = Vec::with_capacity(raw_archive_bytes as usize);
            let mut hasher = blake3::Hasher::new();
            {
                let mut output = HashingWriter {
                    writer: &mut encoded,
                    hasher: &mut hasher,
                };
                compress_raw_stream(
                    actual_compression,
                    &manifest,
                    &entries,
                    false,
                    &mut output,
                    &check,
                )?;
                output.flush()?;
            }
            let archive_blake3 = *hasher.finalize().as_bytes();
            let archive_len = encoded.len() as u64;
            return Ok(Self {
                manifest,
                compression: actual_compression,
                resource_id: ResourceId::from_bytes(archive_blake3),
                archive_bytes: Some(archive_len),
                raw_archive_bytes,
                files,
                payload: PlanPayload::Inline {
                    bytes: Arc::from(encoded),
                    archive_blake3,
                },
            });
        }

        let resource_id =
            sample_plan_resource_id(actual_compression, raw_archive_bytes, &entries, &check)?;
        let archive_bytes = (actual_compression == Compression::None).then_some(raw_archive_bytes);

        Ok(Self {
            manifest,
            compression: actual_compression,
            resource_id,
            archive_bytes,
            raw_archive_bytes,
            files,
            payload: PlanPayload::CutThrough {
                entries: Arc::from(entries),
            },
        })
    }

    pub fn is_inline(&self) -> bool {
        matches!(self.payload, PlanPayload::Inline { .. })
    }

    pub fn inline_bytes(&self) -> Option<(&[u8], [u8; 32])> {
        match &self.payload {
            PlanPayload::Inline {
                bytes,
                archive_blake3,
            } => Some((bytes.as_ref(), *archive_blake3)),
            PlanPayload::CutThrough { .. } => None,
        }
    }

    /// Stream the deterministic compressed archive bytes into `writer` in a single pass,
    /// returning `(total_archive_bytes, archive_blake3)`.
    pub fn stream_into(
        &self,
        writer: &mut dyn Write,
        check: &impl Fn() -> anyhow::Result<()>,
    ) -> anyhow::Result<(u64, [u8; 32])> {
        match &self.payload {
            PlanPayload::Inline {
                bytes,
                archive_blake3,
            } => {
                check()?;
                writer.write_all(bytes)?;
                writer.flush()?;
                Ok((bytes.len() as u64, *archive_blake3))
            }
            PlanPayload::CutThrough { entries } => {
                let mut counter = CountingHashingWriter {
                    writer,
                    hasher: blake3::Hasher::new(),
                    written: 0,
                };
                compress_raw_stream(
                    self.compression,
                    &self.manifest,
                    entries,
                    true,
                    &mut counter,
                    check,
                )?;
                counter.flush()?;
                Ok((counter.written, *counter.hasher.finalize().as_bytes()))
            }
        }
    }
}

pub fn create_archive(paths: &[PathBuf], compression: Compression) -> anyhow::Result<Archive> {
    create_archive_checked(paths, compression, || Ok(()))
}

/// Single-pass archive builder: scans only `stat` metadata first, then reads each file
/// once while hashing, framing, and compressing simultaneously.
pub fn create_archive_checked(
    paths: &[PathBuf],
    compression: Compression,
    check: impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<Archive> {
    let entries = scan_metadata_checked(paths, &check)?;
    let files = entries
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .count();
    let manifest_entries = entries
        .iter()
        .map(MetadataEntry::to_manifest_entry)
        .collect::<Vec<_>>();
    let mut manifest = Manifest::new(compression, manifest_entries);
    let raw_archive_bytes = exact_raw_archive_len(&manifest, &entries, false)?;
    let actual_compression = resolved_compression_for_size(compression, raw_archive_bytes);
    manifest.compression = actual_compression;
    manifest.id = deterministic_manifest_id(actual_compression, &manifest.entries);
    let raw_archive_bytes = exact_raw_archive_len(&manifest, &entries, false)?;

    let mut file = NamedTempFile::new()?;
    let mut hasher = blake3::Hasher::new();
    {
        let mut output = BufWriter::with_capacity(
            256 * 1024,
            HashingWriter {
                writer: file.as_file_mut(),
                hasher: &mut hasher,
            },
        );
        compress_raw_stream(
            actual_compression,
            &manifest,
            &entries,
            false,
            &mut output,
            &check,
        )?;
        output.flush()?;
    }
    let archive_blake3 = *hasher.finalize().as_bytes();
    let resource_id = ResourceId::from_bytes(archive_blake3);
    let len = file.as_file().metadata()?.len();

    Ok(Archive {
        manifest,
        compression: actual_compression,
        resource_id,
        archive_blake3,
        raw_archive_bytes,
        files,
        file,
        len,
    })
}

fn compress_raw_stream(
    actual_compression: Compression,
    manifest: &Manifest,
    entries: &[MetadataEntry],
    cut_through_first_flush: bool,
    output: &mut dyn Write,
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    match actual_compression {
        Compression::None => {
            write_frame(&mut *output, &ArchiveFrame::Manifest(manifest.clone()))?;
            write_archive_body(output, entries, cut_through_first_flush, check)?;
        }
        Compression::Zstd | Compression::Auto => {
            let mut encoder = ZstdEncoder::new(output, ZSTD_COMPRESSION_LEVEL)?;
            write_frame(&mut encoder, &ArchiveFrame::Manifest(manifest.clone()))?;
            write_archive_body(&mut encoder, entries, cut_through_first_flush, check)?;
            encoder.finish()?;
        }
        Compression::Lzma => {
            let (tx, rx) = std_mpsc::sync_channel::<io::Result<Vec<u8>>>(8);
            let manifest_clone = manifest.clone();
            let entries_vec = entries.to_vec();
            let producer_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let producer_failed_bg = Arc::clone(&producer_failed);
            let producer = std::thread::spawn(move || -> anyhow::Result<()> {
                let mut pipe = ChannelPipeWriter::new(tx.clone());
                let res = (|| -> anyhow::Result<()> {
                    write_frame(&mut pipe, &ArchiveFrame::Manifest(manifest_clone))?;
                    write_archive_body(&mut pipe, &entries_vec, cut_through_first_flush, &|| {
                        Ok(())
                    })?;
                    pipe.flush()?;
                    Ok(())
                })();
                if let Err(ref err) = res {
                    let is_broken_pipe = err
                        .downcast_ref::<io::Error>()
                        .is_some_and(|io_err| io_err.kind() == io::ErrorKind::BrokenPipe);
                    if !is_broken_pipe {
                        producer_failed_bg.store(true, std::sync::atomic::Ordering::Release);
                        let _ = tx.send(Err(io::Error::other(err.to_string())));
                    }
                }
                res
            });
            let mut pipe_reader = BufReader::new(ChannelPipeReader::new(rx));
            let mut cancel_error: Option<anyhow::Error> = None;
            let compress_res = {
                let mut checked_out = CheckedWriter {
                    writer: output,
                    check,
                    cancel_error: &mut cancel_error,
                };
                let mut out_ref: &mut dyn Write = &mut checked_out;
                lzma_rs::lzma_compress(&mut pipe_reader, &mut out_ref)
            };
            drop(pipe_reader);
            let prod_res = match producer.join() {
                Ok(res) => res,
                Err(_) => anyhow::bail!("lzma archive stream producer panicked"),
            };
            if let Some(err) = cancel_error {
                return Err(err);
            }
            if producer_failed.load(std::sync::atomic::Ordering::Acquire) {
                prod_res?;
                compress_res?;
            } else {
                compress_res?;
                prod_res?;
            }
            check()?;
        }
    }
    Ok(())
}

struct CheckedWriter<'a, F> {
    writer: &'a mut dyn Write,
    check: &'a F,
    cancel_error: &'a mut Option<anyhow::Error>,
}

impl<F: Fn() -> anyhow::Result<()>> Write for CheckedWriter<'_, F> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Err(err) = (self.check)() {
            let msg = err.to_string();
            *self.cancel_error = Some(err);
            return Err(io::Error::other(msg));
        }
        self.writer.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Err(err) = (self.check)() {
            let msg = err.to_string();
            *self.cancel_error = Some(err);
            return Err(io::Error::other(msg));
        }
        self.writer.flush()
    }
}

struct ChannelPipeWriter {
    tx: std_mpsc::SyncSender<io::Result<Vec<u8>>>,
    buf: Vec<u8>,
}

impl ChannelPipeWriter {
    fn new(tx: std_mpsc::SyncSender<io::Result<Vec<u8>>>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(ARCHIVE_FILE_CHUNK_SIZE),
        }
    }
}

impl Write for ChannelPipeWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(bytes);
        if self.buf.len() >= ARCHIVE_FILE_CHUNK_SIZE {
            let chunk =
                std::mem::replace(&mut self.buf, Vec::with_capacity(ARCHIVE_FILE_CHUNK_SIZE));
            self.tx
                .send(Ok(chunk))
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "lzma pipe closed"))?;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let chunk = std::mem::take(&mut self.buf);
            self.tx
                .send(Ok(chunk))
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "lzma pipe closed"))?;
        }
        Ok(())
    }
}

struct ChannelPipeReader {
    rx: std_mpsc::Receiver<io::Result<Vec<u8>>>,
    current: Cursor<Vec<u8>>,
}

impl ChannelPipeReader {
    fn new(rx: std_mpsc::Receiver<io::Result<Vec<u8>>>) -> Self {
        Self {
            rx,
            current: Cursor::new(Vec::new()),
        }
    }
}

impl Read for ChannelPipeReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            let n = self.current.read(out)?;
            if n > 0 {
                return Ok(n);
            }
            match self.rx.recv() {
                Ok(Ok(next)) => self.current = Cursor::new(next),
                Ok(Err(err)) => return Err(err),
                Err(_) => return Ok(0),
            }
        }
    }
}

pub fn resource_id_for_reader(mut reader: impl Read) -> anyhow::Result<ResourceId> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 256 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(ResourceId::from_bytes(*hasher.finalize().as_bytes()))
}

struct HashingWriter<'a, W: ?Sized> {
    writer: &'a mut W,
    hasher: &'a mut blake3::Hasher,
}

impl<W: Write + ?Sized> Write for HashingWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.writer.write(bytes)?;
        self.hasher.update(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

struct CountingHashingWriter<'a> {
    writer: &'a mut dyn Write,
    hasher: blake3::Hasher,
    written: u64,
}

impl Write for CountingHashingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.writer.write(bytes)?;
        self.hasher.update(&bytes[..n]);
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

fn deterministic_manifest_id(compression: Compression, entries: &[ManifestEntry]) -> TransferId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"peerline:manifest-id:v5");
    hasher.update(&[compression_tag(compression)]);
    for entry in entries {
        hasher.update(&[entry_kind_tag(entry.kind)]);
        let path = entry.path.to_string_lossy();
        hasher.update(&(path.len() as u64).to_be_bytes());
        hasher.update(path.as_bytes());
        hasher.update(&entry.size.to_be_bytes());
    }
    let hash = hasher.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&hash.as_bytes()[..16]);
    TransferId::from_bytes(id)
}

fn sample_plan_resource_id(
    compression: Compression,
    raw_archive_bytes: u64,
    entries: &[MetadataEntry],
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<ResourceId> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"peerline:stream-plan:v5");
    hasher.update(&[compression_tag(compression)]);
    hasher.update(&raw_archive_bytes.to_be_bytes());
    for entry in entries {
        hasher.update(&[entry_kind_tag(entry.kind)]);
        let path = entry.relative_path.to_string_lossy();
        hasher.update(&(path.len() as u64).to_be_bytes());
        hasher.update(path.as_bytes());
        hasher.update(&entry.size.to_be_bytes());
    }

    let non_empty_files = entries
        .iter()
        .filter(|entry| entry.kind == EntryKind::File && entry.size > 0)
        .collect::<Vec<_>>();
    let total = non_empty_files.len();
    let mut sampled_indices = Vec::with_capacity(PLAN_SAMPLE_MAX_FILES);
    if total <= PLAN_SAMPLE_MAX_FILES {
        sampled_indices.extend(0..total);
    } else {
        for slot in 0..PLAN_SAMPLE_MAX_FILES {
            sampled_indices.push(slot * (total - 1) / (PLAN_SAMPLE_MAX_FILES - 1));
        }
        sampled_indices.dedup();
    }

    let mut sample_buf = [0u8; PLAN_SAMPLE_SLICE_BYTES];
    for index in sampled_indices {
        check()?;
        let entry = non_empty_files[index];
        let mut file = fs::File::open(&entry.source_path)?;
        let head_len = (entry.size as usize).min(PLAN_SAMPLE_SLICE_BYTES);
        file.read_exact(&mut sample_buf[..head_len])?;
        hasher.update(&(index as u64).to_be_bytes());
        hasher.update(&sample_buf[..head_len]);
        if entry.size > PLAN_SAMPLE_SLICE_BYTES as u64 {
            let tail_offset = entry.size - PLAN_SAMPLE_SLICE_BYTES as u64;
            file.seek(SeekFrom::Start(tail_offset))?;
            file.read_exact(&mut sample_buf)?;
            hasher.update(&sample_buf);
        }
    }

    Ok(ResourceId::from_bytes(*hasher.finalize().as_bytes()))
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

fn exact_raw_archive_len(
    manifest: &Manifest,
    entries: &[MetadataEntry],
    split_first_file_chunk: bool,
) -> anyhow::Result<u64> {
    let mut total = 4 + archive_frame_len(&ArchiveFrame::Manifest(manifest.clone()))? as u64;
    let file_end_len = 4 + archive_frame_len(&ArchiveFrame::FileEnd { blake3: [0u8; 32] })? as u64;
    let mut first_chunk_pending = split_first_file_chunk;

    for entry in entries {
        match entry.kind {
            EntryKind::Directory => {
                total += 4 + archive_frame_len(&ArchiveFrame::Directory {
                    path: entry.relative_path.clone(),
                })? as u64;
            }
            EntryKind::File => {
                total += 4 + archive_frame_len(&ArchiveFrame::FileStart {
                    path: entry.relative_path.clone(),
                    size: entry.size,
                })? as u64;
                let mut remaining = entry.size;
                if first_chunk_pending && remaining > 0 {
                    let first_len = remaining.min(FIRST_CUT_THROUGH_FILE_CHUNK_SIZE as u64);
                    total += file_chunk_wire_len(first_len as usize) as u64;
                    remaining -= first_len;
                    first_chunk_pending = false;
                }
                let full_chunks = remaining / ARCHIVE_FILE_CHUNK_SIZE as u64;
                let rem = (remaining % ARCHIVE_FILE_CHUNK_SIZE as u64) as usize;
                total += full_chunks * file_chunk_wire_len(ARCHIVE_FILE_CHUNK_SIZE) as u64;
                if rem > 0 {
                    total += file_chunk_wire_len(rem) as u64;
                }
                total += file_end_len;
            }
        }
    }
    Ok(total)
}

fn file_chunk_wire_len(chunk_len: usize) -> usize {
    4 + 1 + u64_varint_len(chunk_len as u64) + chunk_len
}

fn u64_varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn encode_u64_varint(mut value: u64, out: &mut [u8; 10]) -> usize {
    let mut i = 0;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out[i] = byte;
        i += 1;
        if value == 0 {
            break;
        }
    }
    i
}

/// Zero-allocation encoder for `ArchiveFrame::FileChunk { bytes }` (Postcard variant 3).
fn write_file_chunk_frame(writer: &mut dyn Write, bytes: &[u8]) -> io::Result<()> {
    let mut varint = [0u8; 10];
    let vlen = encode_u64_varint(bytes.len() as u64, &mut varint);
    let payload_len = (1 + vlen + bytes.len()) as u32;
    let mut header = [0u8; 15];
    header[..4].copy_from_slice(&payload_len.to_be_bytes());
    header[4] = 0x03; // ArchiveFrame::FileChunk
    header[5..5 + vlen].copy_from_slice(&varint[..vlen]);
    writer.write_all(&header[..5 + vlen])?;
    writer.write_all(bytes)?;
    Ok(())
}

fn write_archive_body(
    writer: &mut dyn Write,
    entries: &[MetadataEntry],
    cut_through_first_flush: bool,
    check: &impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut first_chunk_pending = cut_through_first_flush;
    let mut buffer = vec![0u8; ARCHIVE_FILE_CHUNK_SIZE];

    for entry in entries {
        check()?;
        match entry.kind {
            EntryKind::Directory => {
                write_frame(
                    &mut *writer,
                    &ArchiveFrame::Directory {
                        path: entry.relative_path.clone(),
                    },
                )?;
            }
            EntryKind::File => {
                let mut file = fs::File::open(&entry.source_path)?;
                let expected_size = entry.size;
                write_frame(
                    &mut *writer,
                    &ArchiveFrame::FileStart {
                        path: entry.relative_path.clone(),
                        size: expected_size,
                    },
                )?;
                let mut file_hasher = blake3::Hasher::new();
                let mut bytes_read_total = 0u64;
                loop {
                    check()?;
                    let target_len = if first_chunk_pending {
                        FIRST_CUT_THROUGH_FILE_CHUNK_SIZE
                    } else {
                        ARCHIVE_FILE_CHUNK_SIZE
                    };
                    let read = read_full_or_eof(&mut file, &mut buffer[..target_len])?;
                    if read == 0 {
                        break;
                    }
                    bytes_read_total += read as u64;
                    anyhow::ensure!(
                        bytes_read_total <= expected_size,
                        "source file grew during transfer: {}",
                        entry.source_path.display()
                    );
                    file_hasher.update(&buffer[..read]);
                    write_file_chunk_frame(writer, &buffer[..read])?;
                    if first_chunk_pending {
                        first_chunk_pending = false;
                        // Flush the initial 16 KiB block immediately so first-batch bytes
                        // hit the wire without waiting for a full 128 KiB zstd block.
                        writer.flush()?;
                    }
                }
                anyhow::ensure!(
                    bytes_read_total == expected_size,
                    "source file shrank during transfer: {}",
                    entry.source_path.display()
                );
                let blake3 = *file_hasher.finalize().as_bytes();
                write_frame(&mut *writer, &ArchiveFrame::FileEnd { blake3 })?;
            }
        }
    }
    Ok(())
}

fn read_full_or_eof(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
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
    let buffered = BufReader::with_capacity(256 * 1024, reader);
    match compression {
        Compression::None => unpack_raw_archive(destination, scratch, buffered, overwrite),
        Compression::Zstd | Compression::Auto => {
            let decoder = zstd::stream::read::Decoder::with_buffer(buffered)?;
            unpack_raw_archive(destination, scratch, decoder, overwrite)
        }
        Compression::Lzma => {
            fs::create_dir_all(scratch)?;
            let mut decoded = NamedTempFile::new_in(scratch)?;
            {
                let mut input = buffered;
                let mut out = BufWriter::with_capacity(256 * 1024, decoded.as_file_mut());
                lzma_rs::lzma_decompress(&mut input, &mut out)?;
                out.flush()?;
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
    let mut verified_hashes: HashMap<PathBuf, [u8; 32]> = HashMap::new();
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
            ArchiveFrame::FileStart { path, size } => {
                if current_file.is_some() {
                    anyhow::bail!("nested file frame");
                }
                let entry = expected_manifest_entry(&remaining_entries, &path, EntryKind::File)?;
                if entry.size != size {
                    anyhow::bail!("file frame metadata mismatch for {}", path.display());
                }
                let manifest_hash = entry.blake3;
                fs::create_dir_all(scratch)?;
                current_file = Some(ActiveFile {
                    relative: path,
                    writer: BufWriter::with_capacity(256 * 1024, NamedTempFile::new_in(scratch)?),
                    expected_size: size,
                    manifest_hash,
                    hasher: blake3::Hasher::new(),
                    bytes_written: 0,
                });
            }
            ArchiveFrame::FileChunk { bytes } => {
                let Some(active) = current_file.as_mut() else {
                    anyhow::bail!("file chunk without file start");
                };
                active.writer.write_all(&bytes)?;
                active.hasher.update(&bytes);
                active.bytes_written += bytes.len() as u64;
                if active.bytes_written > active.expected_size {
                    anyhow::bail!(
                        "file larger than manifest size for {}",
                        active.relative.display()
                    );
                }
            }
            ArchiveFrame::FileEnd { blake3 } => {
                let Some(active) = current_file.take() else {
                    anyhow::bail!("file end without file start");
                };
                if active.bytes_written != active.expected_size {
                    anyhow::bail!("file size mismatch for {}", active.relative.display());
                }
                let actual_hash = *active.hasher.finalize().as_bytes();
                if actual_hash != blake3 {
                    anyhow::bail!("file hash mismatch for {}", active.relative.display());
                }
                if let Some(expected_manifest_hash) = active.manifest_hash
                    && expected_manifest_hash != blake3
                {
                    anyhow::bail!(
                        "file frame metadata mismatch for {}",
                        active.relative.display()
                    );
                }
                let mut temp_file = active.writer.into_inner().map_err(|err| err.into_error())?;
                temp_file.as_file_mut().sync_data()?;
                let mut path = output_path(&active.relative)?;
                if !overwrite {
                    path = non_overwriting_path(&path);
                }
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                temp_file.persist(&path)?;
                if remaining_entries
                    .remove(active.relative.as_path())
                    .is_none()
                {
                    anyhow::bail!(
                        "file manifest entry already consumed or missing for {}",
                        active.relative.display()
                    );
                }
                verified_hashes.insert(active.relative, blake3);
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

    for entry in &mut manifest.entries {
        if let Some(hash) = verified_hashes.get(&entry.path) {
            entry.blake3 = Some(*hash);
        }
        if let Some(path) = output_paths.get(&entry.path) {
            entry.path.clone_from(path);
        }
    }
    Ok(manifest)
}

/// Senders serialize native paths. On POSIX, recognize a Windows tree only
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
    writer: BufWriter<NamedTempFile>,
    expected_size: u64,
    manifest_hash: Option<[u8; 32]>,
    hasher: blake3::Hasher,
    bytes_written: u64,
}

fn validate_manifest_entries(entries: &[ManifestEntry]) -> anyhow::Result<()> {
    for entry in entries {
        peerline_core::path::validate_relative_path(&entry.path)
            .with_context(|| format!("invalid manifest path {}", entry.path.display()))?;
        if entry.kind == EntryKind::Directory && (entry.blake3.is_some() || entry.size != 0) {
            anyhow::bail!(
                "directory manifest entry must not carry file metadata for {}",
                entry.path.display()
            );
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
    // Fast zero-copy path for `ArchiveFrame::FileChunk` (Postcard variant 3).
    if len > 1 && len <= ARCHIVE_FILE_CHUNK_SIZE + 16 {
        let mut raw = vec![0u8; len];
        reader.read_exact(&mut raw)?;
        if raw[0] == 0x03 {
            let (chunk_len, rest) = postcard::take_from_bytes::<usize>(&raw[1..])?;
            if rest.len() == chunk_len {
                let header_len = raw.len() - chunk_len;
                raw.drain(..header_len);
                return Ok(Some(ArchiveFrame::FileChunk { bytes: raw }));
            }
        }
        return Ok(Some(postcard::from_bytes(&raw)?));
    }
    // Grow large manifest buffers incrementally as data arrives.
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
    fn preparation_can_stop_while_streaming_a_file() {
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

    #[test]
    fn preparation_can_stop_while_streaming_lzma_archive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lzma_large.bin");
        let payload: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
        fs::write(&path, payload).unwrap();
        let checks = std::cell::Cell::new(0);
        let result = create_archive_checked(&[path], Compression::Lzma, || {
            checks.set(checks.get() + 1);
            anyhow::ensure!(checks.get() < 5, "cancelled during lzma");
            Ok(())
        });
        assert_eq!(result.unwrap_err().to_string(), "cancelled during lzma");
    }

    #[test]
    fn exact_raw_archive_len_matches_serialized_bytes_and_cut_through_plan_roundtrips() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("tree");
        let dst = temp.path().join("dst");
        fs::create_dir_all(src.join("empty_dir")).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("zero.bin"), b"").unwrap();
        fs::write(src.join("small.txt"), b"hello cut-through").unwrap();
        let big = (0..(512 * 1024 + 37))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        fs::write(src.join("big.bin"), &big).unwrap();

        for compression in [Compression::None, Compression::Zstd, Compression::Lzma] {
            let plan = TransferPlan::prepare(std::slice::from_ref(&src), compression).unwrap();
            assert!(!plan.is_inline());
            let mut streamed = Vec::new();
            let (written, hash) = plan.stream_into(&mut streamed, &|| Ok(())).unwrap();
            assert_eq!(written, streamed.len() as u64);
            assert_eq!(hash, *blake3::hash(&streamed).as_bytes());
            if compression == Compression::None {
                assert_eq!(plan.archive_bytes, Some(written));
                assert_eq!(plan.raw_archive_bytes, written);
            } else {
                assert!(plan.archive_bytes.is_none());
            }

            let out_dir = dst.join(format!("{compression:?}"));
            fs::create_dir_all(&out_dir).unwrap();
            let manifest = unpack_archive(&out_dir, plan.compression, &streamed, false).unwrap();
            assert_eq!(
                manifest
                    .entries
                    .iter()
                    .filter(|e| e.blake3.is_some())
                    .count(),
                3
            );
            assert_eq!(fs::read(out_dir.join("tree/big.bin")).unwrap(), big);
        }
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
    fn archive_resource_id_is_stable_for_same_inputs() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("stable.txt");
        fs::write(&src, "same content").unwrap();

        let first = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();
        let second = create_archive(std::slice::from_ref(&src), Compression::None).unwrap();

        assert_eq!(first.manifest.id, second.manifest.id);
        assert_eq!(first.resource_id, second.resource_id);
        assert_eq!(
            resource_id_for_reader(first.reader().unwrap()).unwrap(),
            first.resource_id
        );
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
        write_frame(
            archive.as_file_mut(),
            &ArchiveFrame::FileEnd { blake3: [2u8; 32] },
        )
        .unwrap();
        archive.as_file_mut().flush().unwrap();

        assert!(
            unpack_archive_from_reader(&dst, Compression::None, archive.reopen().unwrap(), false)
                .is_err()
        );
    }
}
