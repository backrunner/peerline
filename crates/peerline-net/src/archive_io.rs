use peerline_transfer::{Archive, TransferPlan};
use std::io::{self, Read, Seek, SeekFrom, Write};
use tokio::sync::{mpsc, oneshot};

// Up to 16 adaptive chunks in flight (~8 MiB read-ahead at steady-state 512 KiB chunks).
const PREFETCH_CHUNKS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChunkSchedule {
    /// Starts at 16 KiB so `ClientFinish + Header + Chunk #0` fits in ~IW10 for instant
    /// first-batch delivery on degraded links, then ramps to 512 KiB to saturate high-BDP pipes.
    Network,
    /// Smaller frames suited for offline BLE GATT streams.
    #[cfg_attr(not(any(test, feature = "desktop")), allow(dead_code))]
    Compact,
}

impl ChunkSchedule {
    pub(crate) fn chunk_size_at(self, chunk_index: usize) -> usize {
        match self {
            Self::Network => match chunk_index {
                0 => 16 * 1024,
                1 => 32 * 1024,
                2 => 64 * 1024,
                3 => 128 * 1024,
                4 => 256 * 1024,
                _ => 512 * 1024,
            },
            Self::Compact => match chunk_index {
                0 => 4 * 1024,
                1 => 8 * 1024,
                2 => 16 * 1024,
                _ => 32 * 1024,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StreamInit {
    pub(crate) effective_offset: u64,
    pub(crate) reset_resume: bool,
}

#[derive(Debug)]
pub(crate) enum StreamSegment {
    Chunk(Vec<u8>),
    Done {
        archive_bytes: u64,
        archive_blake3: [u8; 32],
    },
}

pub(crate) struct PreparedChunkStream {
    pub(crate) init_rx: oneshot::Receiver<anyhow::Result<StreamInit>>,
    pub(crate) segments: mpsc::Receiver<anyhow::Result<StreamSegment>>,
}

pub(crate) fn spawn_archive_chunks(
    archive: &Archive,
    resume_offset: u64,
    expected_resume_blake3: Option<[u8; 32]>,
    schedule: ChunkSchedule,
) -> anyhow::Result<PreparedChunkStream> {
    if resume_offset > archive.len() {
        anyhow::bail!("invalid archive offset");
    }
    let mut file = archive.reader()?;
    let total_len = archive.len();
    let archive_blake3 = archive.archive_blake3;
    let (init_tx, init_rx) = oneshot::channel();
    let (seg_tx, seg_rx) = mpsc::channel(PREFETCH_CHUNKS);

    std::thread::spawn(move || {
        let mut effective_offset = resume_offset;
        let mut reset_resume = false;
        if resume_offset > 0
            && let Some(expected_prefix) = expected_resume_blake3
        {
            match hash_file_prefix(&mut file, resume_offset) {
                Ok(actual) if actual == expected_prefix => {}
                Ok(_) => {
                    effective_offset = 0;
                    reset_resume = true;
                }
                Err(err) => {
                    let _ = init_tx.send(Err(err.into()));
                    return;
                }
            }
        }
        if let Err(err) = file.seek(SeekFrom::Start(effective_offset)) {
            let _ = init_tx.send(Err(err.into()));
            return;
        }
        if init_tx
            .send(Ok(StreamInit {
                effective_offset,
                reset_resume,
            }))
            .is_err()
        {
            return;
        }

        let mut remaining = total_len - effective_offset;
        let mut chunk_index = 0usize;
        while remaining > 0 {
            let target = schedule.chunk_size_at(chunk_index).min(remaining as usize);
            chunk_index = chunk_index.saturating_add(1);
            let mut bytes = vec![0u8; target];
            if let Err(err) = file.read_exact(&mut bytes) {
                let _ = seg_tx.blocking_send(Err(err.into()));
                return;
            }
            remaining -= target as u64;
            if seg_tx
                .blocking_send(Ok(StreamSegment::Chunk(bytes)))
                .is_err()
            {
                return;
            }
        }
        let _ = seg_tx.blocking_send(Ok(StreamSegment::Done {
            archive_bytes: total_len,
            archive_blake3,
        }));
    });

    Ok(PreparedChunkStream {
        init_rx,
        segments: seg_rx,
    })
}

pub(crate) fn spawn_plan_chunks(
    plan: TransferPlan,
    resume_offset: u64,
    expected_resume_blake3: Option<[u8; 32]>,
    schedule: ChunkSchedule,
) -> PreparedChunkStream {
    let (init_tx, init_rx) = oneshot::channel();
    let (seg_tx, seg_rx) = mpsc::channel(PREFETCH_CHUNKS);

    std::thread::spawn(move || {
        if let Some((bytes, archive_blake3)) = plan.inline_bytes() {
            let total_len = bytes.len() as u64;
            if resume_offset > total_len {
                let _ = init_tx.send(Err(anyhow::anyhow!("invalid archive offset")));
                return;
            }
            let mut effective_offset = resume_offset as usize;
            let mut reset_resume = false;
            if effective_offset > 0
                && let Some(expected_prefix) = expected_resume_blake3
            {
                let actual = *blake3::hash(&bytes[..effective_offset]).as_bytes();
                if actual != expected_prefix {
                    effective_offset = 0;
                    reset_resume = true;
                }
            }
            if init_tx
                .send(Ok(StreamInit {
                    effective_offset: effective_offset as u64,
                    reset_resume,
                }))
                .is_err()
            {
                return;
            }
            let mut cursor = effective_offset;
            let mut chunk_index = 0usize;
            while cursor < bytes.len() {
                let len = schedule
                    .chunk_size_at(chunk_index)
                    .min(bytes.len() - cursor);
                chunk_index = chunk_index.saturating_add(1);
                if seg_tx
                    .blocking_send(Ok(StreamSegment::Chunk(
                        bytes[cursor..cursor + len].to_vec(),
                    )))
                    .is_err()
                {
                    return;
                }
                cursor += len;
            }
            let _ = seg_tx.blocking_send(Ok(StreamSegment::Done {
                archive_bytes: total_len,
                archive_blake3,
            }));
            return;
        }

        // Cut-through streaming path:
        // If `resume_offset == 0`, immediately announce `StreamInit` so `Header` and `Chunk #0`
        // can leave in the very first flight without waiting for later files to be read.
        if resume_offset == 0 {
            if init_tx
                .send(Ok(StreamInit {
                    effective_offset: 0,
                    reset_resume: false,
                }))
                .is_err()
            {
                return;
            }
            run_cut_through_attempt(&plan, 0, None, None, &seg_tx, schedule);
            return;
        }

        // Resuming a cut-through stream: verify `0..resume_offset` matches `expected_resume_blake3`
        // before emitting chunks; if source files changed on disk, reset cleanly to offset 0.
        let mut init_slot = Some(init_tx);
        match run_cut_through_attempt(
            &plan,
            resume_offset,
            expected_resume_blake3,
            Some(&mut init_slot),
            &seg_tx,
            schedule,
        ) {
            CutThroughOutcome::Done | CutThroughOutcome::ReceiverClosed => {}
            CutThroughOutcome::PrefixMismatch => {
                if let Some(tx) = init_slot.take()
                    && tx
                        .send(Ok(StreamInit {
                            effective_offset: 0,
                            reset_resume: true,
                        }))
                        .is_err()
                {
                    return;
                }
                run_cut_through_attempt(&plan, 0, None, None, &seg_tx, schedule);
            }
        }
    });

    PreparedChunkStream {
        init_rx,
        segments: seg_rx,
    }
}

enum CutThroughOutcome {
    Done,
    PrefixMismatch,
    ReceiverClosed,
}

fn run_cut_through_attempt(
    plan: &TransferPlan,
    skip_prefix: u64,
    expected_prefix_blake3: Option<[u8; 32]>,
    mut init_tx: Option<&mut Option<oneshot::Sender<anyhow::Result<StreamInit>>>>,
    seg_tx: &mpsc::Sender<anyhow::Result<StreamSegment>>,
    schedule: ChunkSchedule,
) -> CutThroughOutcome {
    let has_init_tx = init_tx.is_some();
    let prefix_mismatch_flag = std::cell::Cell::new(false);
    let receiver_closed_flag = std::cell::Cell::new(false);
    let mut sink = AdaptiveChunkSink {
        initial_skip_prefix: skip_prefix,
        skip_remaining: skip_prefix,
        expected_prefix_blake3,
        prefix_hasher: (skip_prefix > 0 && expected_prefix_blake3.is_some())
            .then(blake3::Hasher::new),
        prefix_mismatch: &prefix_mismatch_flag,
        receiver_closed: &receiver_closed_flag,
        init_tx: init_tx.as_deref_mut(),
        seg_tx,
        schedule,
        chunk_index: 0,
        buffer: Vec::with_capacity(schedule.chunk_size_at(0)),
    };

    let result = plan.stream_into(&mut sink, &|| {
        if prefix_mismatch_flag.get() {
            anyhow::bail!("__prefix_mismatch__");
        }
        if receiver_closed_flag.get() {
            anyhow::bail!("__receiver_closed__");
        }
        Ok(())
    });

    if prefix_mismatch_flag.get() {
        return CutThroughOutcome::PrefixMismatch;
    }
    if receiver_closed_flag.get() {
        return CutThroughOutcome::ReceiverClosed;
    }

    match result {
        Ok((archive_bytes, archive_blake3)) => {
            if sink.skip_remaining > 0 && (expected_prefix_blake3.is_some() || has_init_tx) {
                // `resume_offset` exceeded actual generated archive length -> reset to 0!
                return CutThroughOutcome::PrefixMismatch;
            }
            if let Err(err) = sink.finish_tail() {
                let _ = seg_tx.blocking_send(Err(err.into()));
                return CutThroughOutcome::Done;
            }
            let _ = seg_tx.blocking_send(Ok(StreamSegment::Done {
                archive_bytes,
                archive_blake3,
            }));
            CutThroughOutcome::Done
        }
        Err(err) => {
            drop(sink);
            if let Some(Some(tx)) = init_tx.map(Option::take) {
                let _ = tx.send(Err(err));
            } else {
                let _ = seg_tx.blocking_send(Err(err));
            }
            CutThroughOutcome::Done
        }
    }
}

struct AdaptiveChunkSink<'a, 'b, 'c> {
    initial_skip_prefix: u64,
    skip_remaining: u64,
    expected_prefix_blake3: Option<[u8; 32]>,
    prefix_hasher: Option<blake3::Hasher>,
    prefix_mismatch: &'c std::cell::Cell<bool>,
    receiver_closed: &'c std::cell::Cell<bool>,
    init_tx: Option<&'a mut Option<oneshot::Sender<anyhow::Result<StreamInit>>>>,
    seg_tx: &'b mpsc::Sender<anyhow::Result<StreamSegment>>,
    schedule: ChunkSchedule,
    chunk_index: usize,
    buffer: Vec<u8>,
}

impl AdaptiveChunkSink<'_, '_, '_> {
    fn maybe_complete_prefix(&mut self) -> io::Result<()> {
        if self.skip_remaining == 0 {
            if let Some(hasher) = self.prefix_hasher.take()
                && let Some(expected) = self.expected_prefix_blake3
                && *hasher.finalize().as_bytes() != expected
            {
                self.prefix_mismatch.set(true);
                return Err(io::Error::other("prefix mismatch"));
            }
            if let Some(slot) = self.init_tx.as_mut()
                && let Some(tx) = slot.take()
                && tx
                    .send(Ok(StreamInit {
                        effective_offset: self.initial_skip_prefix,
                        reset_resume: false,
                    }))
                    .is_err()
            {
                self.receiver_closed.set(true);
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"));
            }
        }
        Ok(())
    }

    fn emit_ready_chunks(&mut self, force_partial: bool) -> io::Result<()> {
        loop {
            let target = self.schedule.chunk_size_at(self.chunk_index);
            if self.buffer.len() < target && !(force_partial && !self.buffer.is_empty()) {
                break;
            }
            let take_len = self.buffer.len().min(target);
            self.chunk_index = self.chunk_index.saturating_add(1);
            let next_target = self.schedule.chunk_size_at(self.chunk_index);
            let chunk = if take_len == self.buffer.len() {
                std::mem::replace(&mut self.buffer, Vec::with_capacity(next_target))
            } else {
                self.buffer.drain(..take_len).collect()
            };
            if self
                .seg_tx
                .blocking_send(Ok(StreamSegment::Chunk(chunk)))
                .is_err()
            {
                self.receiver_closed.set(true);
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"));
            }
            if force_partial && self.buffer.is_empty() {
                break;
            }
        }
        Ok(())
    }

    fn finish_tail(&mut self) -> io::Result<()> {
        self.maybe_complete_prefix()?;
        self.emit_ready_chunks(true)
    }
}

impl Write for AdaptiveChunkSink<'_, '_, '_> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let total = bytes.len();
        if self.skip_remaining > 0 {
            let skip = (bytes.len() as u64).min(self.skip_remaining) as usize;
            if let Some(hasher) = self.prefix_hasher.as_mut() {
                hasher.update(&bytes[..skip]);
            }
            bytes = &bytes[skip..];
            self.skip_remaining -= skip as u64;
            if self.skip_remaining == 0 {
                self.maybe_complete_prefix()?;
            }
        }
        if !bytes.is_empty() {
            self.buffer.extend_from_slice(bytes);
            self.emit_ready_chunks(false)?;
        }
        Ok(total)
    }

    fn flush(&mut self) -> io::Result<()> {
        // When `ZstdEncoder` or raw body flushes the initial 16 KiB cut-through batch,
        // emit whatever is buffered immediately so small/first batches don't wait!
        if self.skip_remaining == 0 && self.chunk_index == 0 && !self.buffer.is_empty() {
            self.emit_ready_chunks(true)?;
        }
        Ok(())
    }
}

fn hash_file_prefix(file: &mut std::fs::File, mut remaining: u64) -> io::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 256 * 1024];
    while remaining > 0 {
        let to_read = (buf.len() as u64).min(remaining) as usize;
        file.read_exact(&mut buf[..to_read])?;
        hasher.update(&buf[..to_read]);
        remaining -= to_read as u64;
    }
    Ok(*hasher.finalize().as_bytes())
}
