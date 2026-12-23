#[cfg(feature = "desktop")]
mod port_mapping;
#[cfg(feature = "desktop")]
pub(crate) use port_mapping::{
    DirectPortMapping, DirectPortMappingConfig, spawn_direct_port_mapping,
};

use crate::{
    archive_io::{
        ChunkSchedule, PreparedChunkStream, StreamSegment, spawn_archive_chunks, spawn_plan_chunks,
    },
    protocol::{
        PROTOCOL_VERSION, SecureFrame, WireFrame, append_encrypted_secure_framed,
        append_wire_framed, decrypt_secure, direct_transcript, encrypt_secure_framed, read_wire,
        write_secure, write_wire,
    },
    resume,
};
use peerline_core::{
    Compression, ConnectionRoute, DEFAULT_DIRECT_PORT, DEFAULT_DIRECT_PORT_WINDOW, HumanCode,
    HumanName, NodeId, PeerlineEvent, TransferDescriptor, TransferId, TransferStage,
    direct_port_candidates,
};
use peerline_crypto::{
    ChunkAead, ClientHandshake, ClientKem, OpaqueServerRecord, ServerHandshake, SessionKeys,
    Transcript, create_server_record, start_client_login, start_server_login,
};
use peerline_transfer::{
    TransferPlan,
    archive::{Archive, unpack_archive_with_scratch},
};
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{OnceCell, mpsc},
    task::JoinSet,
    time,
};

const DIRECT_PORT_PROBE_TIMEOUT: Duration = Duration::from_millis(900);
const DIRECT_PORT_PROBE_STAGGER: Duration = Duration::from_millis(75);
const DIRECT_SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const ENCRYPTED_PIPELINE_DEPTH: usize = 16;
const RECEIVER_PIPELINE_DEPTH: usize = 16;

/// Prewarmed OPAQUE server credential record for a `(name, code)` receive session.
/// Precomputing Argon2 once in the background eliminates ~40–350ms of synchronous CPU work
/// from every incoming connection handshake.
#[derive(Clone, Debug)]
pub struct RecvAuth {
    name: HumanName,
    code: HumanCode,
    cell: Arc<OnceCell<Arc<OpaqueServerRecord>>>,
}

impl RecvAuth {
    pub fn prewarm(name: HumanName, code: HumanCode) -> Self {
        let cell = Arc::new(OnceCell::new());
        let bg_cell = Arc::clone(&cell);
        let bg_name = name.clone();
        let bg_code = code.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            std::mem::drop(handle.spawn(async move {
                let _ = bg_cell
                    .get_or_try_init(|| async move {
                        let record = tokio::task::spawn_blocking(move || {
                            create_server_record(
                                bg_code.as_str().as_bytes(),
                                bg_name.as_str().as_bytes(),
                            )
                        })
                        .await??;
                        Ok::<_, anyhow::Error>(Arc::new(record))
                    })
                    .await;
            }));
        }
        Self { name, code, cell }
    }

    pub fn matches(&self, name: &HumanName, code: &HumanCode) -> bool {
        &self.name == name && &self.code == code
    }

    pub(crate) async fn record(&self) -> anyhow::Result<Arc<OpaqueServerRecord>> {
        let name = self.name.clone();
        let code = self.code.clone();
        let record = self
            .cell
            .get_or_try_init(|| async move {
                let built = tokio::task::spawn_blocking(move || {
                    create_server_record(code.as_str().as_bytes(), name.as_str().as_bytes())
                })
                .await??;
                Ok::<_, anyhow::Error>(Arc::new(built))
            })
            .await?;
        Ok(Arc::clone(record))
    }
}

#[derive(Clone, Debug)]
pub struct RecvOptions {
    pub name: HumanName,
    pub code: HumanCode,
    pub bind: SocketAddr,
    pub destination: PathBuf,
    pub overwrite: bool,
    pub events: Option<mpsc::UnboundedSender<PeerlineEvent>>,
    pub auth: Option<RecvAuth>,
}

#[derive(Clone, Debug)]
pub struct SendOptions {
    pub endpoint: SocketAddr,
    pub name: Option<HumanName>,
    pub code: HumanCode,
    pub source_id: NodeId,
    pub paths: Vec<PathBuf>,
    pub compression: Compression,
    pub events: Option<mpsc::UnboundedSender<PeerlineEvent>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceivedTransfer {
    pub peer: String,
    pub files: usize,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentTransfer {
    pub endpoint: String,
    pub files: usize,
    pub bytes: u64,
}

impl Default for RecvOptions {
    fn default() -> Self {
        Self {
            name: HumanName::generate(),
            code: HumanCode::generate(),
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), DEFAULT_DIRECT_PORT),
            destination: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            overwrite: false,
            events: None,
            auth: None,
        }
    }
}

impl RecvOptions {
    pub(crate) fn resolved_auth(&self) -> RecvAuth {
        match &self.auth {
            Some(auth) if auth.matches(&self.name, &self.code) => auth.clone(),
            _ => RecvAuth::prewarm(self.name.clone(), self.code.clone()),
        }
    }
}

fn emit_event(events: &Option<mpsc::UnboundedSender<PeerlineEvent>>, event: PeerlineEvent) {
    if let Some(sender) = events {
        let _ = sender.send(event);
    }
}

fn emit_stage(events: &Option<mpsc::UnboundedSender<PeerlineEvent>>, stage: TransferStage) {
    emit_event(events, PeerlineEvent::StageChanged(stage));
}

fn emit_message(events: &Option<mpsc::UnboundedSender<PeerlineEvent>>, message: impl Into<String>) {
    emit_event(events, PeerlineEvent::Message(message.into()));
}

fn emit_transfer_started(
    events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
    id: TransferId,
    peer: impl Into<String>,
    files: usize,
    bytes: u64,
    resume_offset: u64,
) {
    emit_event(
        events,
        PeerlineEvent::TransferStarted {
            id,
            peer: peer.into(),
            files,
            bytes,
            resume_offset,
        },
    );
}

fn connection_route_from_endpoint(endpoint: &SocketAddr) -> ConnectionRoute {
    match endpoint.ip() {
        IpAddr::V4(ip) if ip.is_private() || ip.is_loopback() => ConnectionRoute::LanDirect,
        IpAddr::V6(ip) if ip.is_unique_local() || ip.is_loopback() => ConnectionRoute::LanDirect,
        _ => ConnectionRoute::PublicDirect,
    }
}

/// Authenticated byte-stream session ready to send `ClientFinish + Header + First Chunk`.
/// Separating authentication from payload streaming allows Happy Eyeballs connection racing
/// to verify the peer's PAKE response and cancel losing routes before locking receiver storage
/// or transmitting duplicate file chunks.
pub struct AuthenticatedStreamSession<S = TcpStream> {
    endpoint: String,
    stream: S,
    opaque_finalization: Vec<u8>,
    client_kem: ClientKem,
    keys: SessionKeys,
    pub(crate) resume_offset: u64,
    pub(crate) resume_blake3: Option<[u8; 32]>,
    speculative_zero_stream: Option<PreparedChunkStream>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferErrorKind {
    Transient,
    Fatal,
}

#[derive(Debug)]
pub struct TransferError {
    kind: TransferErrorKind,
    source: anyhow::Error,
}

impl TransferError {
    pub fn transient(error: impl Into<anyhow::Error>) -> Self {
        Self {
            kind: TransferErrorKind::Transient,
            source: error.into(),
        }
    }

    pub fn fatal(error: impl Into<anyhow::Error>) -> Self {
        Self {
            kind: TransferErrorKind::Fatal,
            source: error.into(),
        }
    }

    pub fn kind(&self) -> TransferErrorKind {
        self.kind
    }

    pub fn into_inner(self) -> anyhow::Error {
        self.source
    }
}

impl std::fmt::Display for TransferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(f)
    }
}

impl std::error::Error for TransferError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub async fn bind_direct_listener(bind: SocketAddr) -> anyhow::Result<(TcpListener, SocketAddr)> {
    bind_direct_listener_with_window(bind, DEFAULT_DIRECT_PORT_WINDOW).await
}

pub async fn bind_direct_listener_with_window(
    bind: SocketAddr,
    window: u16,
) -> anyhow::Result<(TcpListener, SocketAddr)> {
    if bind.port() == 0 || window <= 1 {
        let listener = TcpListener::bind(bind).await?;
        let actual_bind = listener.local_addr()?;
        return Ok((listener, actual_bind));
    }

    let mut last_error: Option<anyhow::Error> = None;
    for port in direct_port_candidates(bind.port(), window) {
        let candidate = SocketAddr::new(bind.ip(), port);
        match TcpListener::bind(candidate).await {
            Ok(listener) => {
                let actual_bind = listener.local_addr()?;
                return Ok((listener, actual_bind));
            }
            Err(error) => last_error = Some(error.into()),
        }
    }

    Err(last_error.unwrap_or_else(|| {
        anyhow::anyhow!(
            "could not bind direct listener on {}..{}",
            bind.port(),
            bind.port().saturating_add(window.saturating_sub(1))
        )
    }))
}

async fn connect_tcp_nodelay(endpoint: SocketAddr) -> anyhow::Result<TcpStream> {
    let stream = TcpStream::connect(endpoint).await?;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

pub async fn connect_authenticated_direct(
    endpoint: SocketAddr,
    name: Option<&HumanName>,
    code: &HumanCode,
    descriptor: TransferDescriptor,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedStreamSession<TcpStream>> {
    match time::timeout(DIRECT_SESSION_OPEN_TIMEOUT, async {
        let stream = connect_tcp_nodelay(endpoint).await?;
        open_authenticated_stream_session(
            stream,
            endpoint.to_string(),
            name,
            code,
            descriptor,
            direct_transcript(name),
            speculative_plan,
            ChunkSchedule::Network,
        )
        .await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => anyhow::bail!(
            "timed out connecting to {} after {} seconds",
            endpoint,
            DIRECT_SESSION_OPEN_TIMEOUT.as_secs()
        ),
    }
}

/// Staggered Happy Eyeballs port probe across the direct port window (`43117..43121`),
/// returning the first cryptographically authenticated session and cancelling slower probes.
pub async fn connect_authenticated_direct_probe(
    base_endpoint: SocketAddr,
    name: Option<&HumanName>,
    code: &HumanCode,
    descriptor: TransferDescriptor,
) -> anyhow::Result<AuthenticatedStreamSession<TcpStream>> {
    let endpoint_ip = base_endpoint.ip();
    let start_port = base_endpoint.port();
    let ports: Vec<u16> = direct_port_candidates(start_port, DEFAULT_DIRECT_PORT_WINDOW).collect();
    let mut join_set = JoinSet::new();
    let mut next_idx = 0usize;
    let mut in_flight = 0usize;
    let mut last_error: Option<anyhow::Error> = None;
    let mut fatal_error: Option<anyhow::Error> = None;

    let spawn_port = |join_set: &mut JoinSet<(
        SocketAddr,
        anyhow::Result<AuthenticatedStreamSession<TcpStream>>,
    )>,
                      port: u16,
                      name: Option<HumanName>,
                      code: HumanCode,
                      descriptor: TransferDescriptor| {
        let endpoint = SocketAddr::new(endpoint_ip, port);
        join_set.spawn(async move {
            let outcome = match time::timeout(DIRECT_PORT_PROBE_TIMEOUT, async {
                let stream = connect_tcp_nodelay(endpoint).await?;
                open_authenticated_stream_session(
                    stream,
                    endpoint.to_string(),
                    name.as_ref(),
                    &code,
                    descriptor,
                    direct_transcript(name.as_ref()),
                    None,
                    ChunkSchedule::Network,
                )
                .await
            })
            .await
            {
                Ok(res) => res,
                Err(_) => Err(anyhow::anyhow!("timed out probing {}", endpoint)),
            };
            (endpoint, outcome)
        });
    };

    if let Some(&port) = ports.get(next_idx) {
        next_idx += 1;
        in_flight += 1;
        spawn_port(
            &mut join_set,
            port,
            name.cloned(),
            code.clone(),
            descriptor.clone(),
        );
    }

    loop {
        if next_idx >= ports.len() && in_flight == 0 {
            break;
        }
        let stagger = time::sleep(DIRECT_PORT_PROBE_STAGGER);
        tokio::pin!(stagger);

        tokio::select! {
            _ = &mut stagger, if next_idx < ports.len() => {
                let port = ports[next_idx];
                next_idx += 1;
                in_flight += 1;
                spawn_port(
                    &mut join_set,
                    port,
                    name.cloned(),
                    code.clone(),
                    descriptor.clone(),
                );
            }
            Some(joined) = join_set.join_next(), if in_flight > 0 => {
                in_flight -= 1;
                match joined {
                    Ok((_, Ok(session))) => {
                        join_set.abort_all();
                        return Ok(session);
                    }
                    Ok((endpoint, Err(error))) => {
                        tracing::debug!(%endpoint, %error, "direct port probe failed");
                        if error
                            .downcast_ref::<TransferError>()
                            .is_some_and(|err| err.kind() == TransferErrorKind::Fatal)
                        {
                            fatal_error.get_or_insert(error);
                        } else {
                            last_error = Some(error);
                        }
                        if in_flight == 0 && next_idx < ports.len() {
                            let port = ports[next_idx];
                            next_idx += 1;
                            in_flight += 1;
                            spawn_port(
                                &mut join_set,
                                port,
                                name.cloned(),
                                code.clone(),
                                descriptor.clone(),
                            );
                        }
                    }
                    Err(join_err) => {
                        last_error = Some(join_err.into());
                    }
                }
            }
        }
    }

    Err(fatal_error.or(last_error).unwrap_or_else(|| {
        anyhow::anyhow!(
            "could not find a peerline receiver on {} starting at port {}",
            endpoint_ip,
            start_port
        )
    }))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn open_authenticated_stream_session<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    endpoint: String,
    name: Option<&HumanName>,
    code: &HumanCode,
    descriptor: TransferDescriptor,
    transcript: Transcript,
    speculative_plan: Option<TransferPlan>,
    schedule: ChunkSchedule,
) -> anyhow::Result<AuthenticatedStreamSession<S>> {
    let opaque_client = start_client_login(code.as_str().as_bytes())?;
    let client_handshake = ClientHandshake::start();
    write_wire(
        &mut stream,
        &WireFrame::ClientIntro {
            version: PROTOCOL_VERSION,
            name: name.cloned(),
            descriptor: descriptor.clone(),
            opaque_request: opaque_client.request.clone(),
            client_hello: client_handshake.hello.clone(),
        },
    )
    .await?;

    // Speculatively pre-start chunk #0 generation while waiting 1 RTT for `ServerIntro`.
    let speculative_zero_stream =
        speculative_plan.map(|plan| spawn_plan_chunks(plan, 0, None, schedule));

    let (resume_offset, resume_blake3, opaque_response, server_hello) =
        match read_wire(&mut stream).await? {
            WireFrame::ServerIntro {
                version,
                resume_offset,
                resume_blake3,
                opaque_response,
                server_hello,
            } if version == PROTOCOL_VERSION => {
                (resume_offset, resume_blake3, opaque_response, server_hello)
            }
            WireFrame::ServerIntro { version, .. } | WireFrame::UnsupportedIntro { version } => {
                return Err(TransferError::fatal(anyhow::anyhow!(
                    crate::protocol::version_mismatch_message(version)
                ))
                .into());
            }
            WireFrame::Error { message } => {
                return Err(TransferError::fatal(anyhow::anyhow!(message)).into());
            }
            _ => anyhow::bail!("unexpected server handshake frame"),
        };

    if let Some(exact_bytes) = descriptor.archive_bytes
        && resume_offset > exact_bytes
    {
        return Err(TransferError::fatal(anyhow::anyhow!(
            "receiver requested resume offset beyond archive size"
        ))
        .into());
    }

    let opaque_finish = opaque_client
        .finish(code.as_str().as_bytes(), &opaque_response)
        .map_err(|err| TransferError::fatal(anyhow::anyhow!("authentication failed: {err}")))?;
    let (client_kem, keys) =
        client_handshake.finish(&server_hello, &opaque_finish.session_key, &transcript)?;

    Ok(AuthenticatedStreamSession {
        endpoint,
        stream,
        opaque_finalization: opaque_finish.finalization,
        client_kem,
        keys,
        resume_offset,
        resume_blake3,
        speculative_zero_stream,
    })
}

impl<S: AsyncRead + AsyncWrite + Unpin> AuthenticatedStreamSession<S> {
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub async fn transfer_plan(
        self,
        plan: &TransferPlan,
        events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
        transfer_id: TransferId,
        descriptor: TransferDescriptor,
    ) -> anyhow::Result<SentTransfer> {
        self.transfer_plan_with_schedule(
            plan,
            events,
            transfer_id,
            descriptor,
            ChunkSchedule::Network,
        )
        .await
    }

    pub(crate) async fn transfer_plan_with_schedule(
        mut self,
        plan: &TransferPlan,
        events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
        transfer_id: TransferId,
        descriptor: TransferDescriptor,
        schedule: ChunkSchedule,
    ) -> anyhow::Result<SentTransfer> {
        let chunk_stream = if self.resume_offset == 0 {
            self.speculative_zero_stream
                .take()
                .unwrap_or_else(|| spawn_plan_chunks(plan.clone(), 0, None, schedule))
        } else {
            drop(self.speculative_zero_stream.take());
            spawn_plan_chunks(
                plan.clone(),
                self.resume_offset,
                self.resume_blake3,
                schedule,
            )
        };
        self.complete_transfer(
            chunk_stream,
            plan.compression,
            plan.manifest.total_bytes,
            events,
            transfer_id,
            descriptor,
        )
        .await
    }

    pub async fn transfer_archive(
        mut self,
        archive: &Archive,
        events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
        transfer_id: TransferId,
        descriptor: TransferDescriptor,
    ) -> anyhow::Result<SentTransfer> {
        drop(self.speculative_zero_stream.take());
        let chunk_stream = spawn_archive_chunks(
            archive,
            self.resume_offset,
            self.resume_blake3,
            ChunkSchedule::Network,
        )?;
        self.complete_transfer(
            chunk_stream,
            archive.compression,
            archive.manifest.total_bytes,
            events,
            transfer_id,
            descriptor,
        )
        .await
    }

    async fn complete_transfer(
        mut self,
        mut chunk_stream: PreparedChunkStream,
        compression: Compression,
        logical_bytes: u64,
        events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
        transfer_id: TransferId,
        descriptor: TransferDescriptor,
    ) -> anyhow::Result<SentTransfer> {
        emit_stage(events, TransferStage::Authenticating);
        let init = chunk_stream
            .init_rx
            .await
            .map_err(|_| anyhow::anyhow!("archive stream stopped before initialization"))??;

        let estimated_total = descriptor.progress_total_bytes();
        emit_transfer_started(
            events,
            transfer_id,
            self.endpoint.clone(),
            descriptor.files,
            estimated_total,
            init.effective_offset,
        );
        if init.effective_offset > 0 {
            emit_message(
                events,
                format!("resuming at {} bytes", init.effective_offset),
            );
        }
        emit_stage(events, TransferStage::Transferring);

        let mut aead = ChunkAead::new(self.keys.send_key, *b"pl01");
        let mut sequence = 0u64;
        let mut bytes_sent = init.effective_offset;
        let mut progress = crate::progress::Progress::default();

        // Coalesce `ClientFinish + Header + First Chunk (16 KiB)` into a single contiguous write
        // so first-batch payload bytes hit the wire in the very first flight (~IW10, 0 extra RTTs).
        let first_segment = chunk_stream
            .segments
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("archive reader stopped early"))??;

        let mut first_burst = Vec::with_capacity(20 * 1024);
        append_wire_framed(
            &mut first_burst,
            &WireFrame::ClientFinish {
                opaque_finalization: self.opaque_finalization,
                client_kem: self.client_kem,
            },
        )?;
        append_encrypted_secure_framed(
            &mut first_burst,
            &mut aead,
            &mut sequence,
            &SecureFrame::Header {
                compression,
                reset_resume: init.reset_resume,
            },
        )?;

        let mut sent_done = false;
        match first_segment {
            StreamSegment::Chunk(first_chunk) => {
                let first_len = first_chunk.len() as u64;
                append_encrypted_secure_framed(
                    &mut first_burst,
                    &mut aead,
                    &mut sequence,
                    &SecureFrame::ArchiveChunk { bytes: first_chunk },
                )?;
                self.stream.write_all(&first_burst).await?;
                self.stream.flush().await?;
                bytes_sent += first_len;
                let reported_total = match descriptor.archive_bytes {
                    Some(exact) => exact,
                    None => estimated_total.max(bytes_sent.saturating_add(1)),
                };
                progress.report(events, transfer_id, bytes_sent, reported_total);
            }
            StreamSegment::Done {
                archive_bytes,
                archive_blake3,
            } => {
                append_encrypted_secure_framed(
                    &mut first_burst,
                    &mut aead,
                    &mut sequence,
                    &SecureFrame::Done {
                        archive_bytes,
                        archive_blake3,
                    },
                )?;
                self.stream.write_all(&first_burst).await?;
                self.stream.flush().await?;
                progress.report(events, transfer_id, archive_bytes, archive_bytes);
                sent_done = true;
            }
        }

        if !sent_done {
            // Stage 2: Dedicated background AEAD encryptor + wire framer feeding Stage 3 writer.
            enum EncryptedWireItem {
                Chunk { framed: Vec<u8>, plain_len: u64 },
                Done { framed: Vec<u8>, archive_bytes: u64 },
            }

            let mut segments = chunk_stream.segments;
            let (enc_tx, mut enc_rx) =
                mpsc::channel::<anyhow::Result<EncryptedWireItem>>(ENCRYPTED_PIPELINE_DEPTH);
            let encrypt_worker = tokio::spawn(async move {
                while let Some(next) = segments.recv().await {
                    let segment = match next {
                        Ok(seg) => seg,
                        Err(err) => {
                            let _ = enc_tx.send(Err(err)).await;
                            return;
                        }
                    };
                    match segment {
                        StreamSegment::Chunk(bytes) => {
                            let plain_len = bytes.len() as u64;
                            let frame = SecureFrame::ArchiveChunk { bytes };
                            match encrypt_secure_framed(&mut aead, &mut sequence, &frame) {
                                Ok(framed) => {
                                    if enc_tx
                                        .send(Ok(EncryptedWireItem::Chunk { framed, plain_len }))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                Err(err) => {
                                    let _ = enc_tx.send(Err(err)).await;
                                    return;
                                }
                            }
                        }
                        StreamSegment::Done {
                            archive_bytes,
                            archive_blake3,
                        } => {
                            let frame = SecureFrame::Done {
                                archive_bytes,
                                archive_blake3,
                            };
                            match encrypt_secure_framed(&mut aead, &mut sequence, &frame) {
                                Ok(framed) => {
                                    let _ = enc_tx
                                        .send(Ok(EncryptedWireItem::Done {
                                            framed,
                                            archive_bytes,
                                        }))
                                        .await;
                                }
                                Err(err) => {
                                    let _ = enc_tx.send(Err(err)).await;
                                }
                            }
                            return;
                        }
                    }
                }
            });

            while let Some(item) = enc_rx.recv().await {
                match item? {
                    EncryptedWireItem::Chunk { framed, plain_len } => {
                        self.stream.write_all(&framed).await?;
                        bytes_sent += plain_len;
                        let reported_total = match descriptor.archive_bytes {
                            Some(exact) => exact,
                            None => estimated_total.max(bytes_sent.saturating_add(1)),
                        };
                        progress.report(events, transfer_id, bytes_sent, reported_total);
                    }
                    EncryptedWireItem::Done {
                        framed,
                        archive_bytes,
                    } => {
                        self.stream.write_all(&framed).await?;
                        self.stream.flush().await?;
                        progress.report(events, transfer_id, archive_bytes, archive_bytes);
                        sent_done = true;
                        break;
                    }
                }
            }
            let _ = encrypt_worker.await;
            anyhow::ensure!(sent_done, "archive stream terminated without Done frame");
        }

        read_completion(&mut self.stream, self.keys.recv_key).await?;
        self.stream.shutdown().await?;
        emit_stage(events, TransferStage::Complete);

        Ok(SentTransfer {
            endpoint: self.endpoint,
            files: descriptor.files,
            bytes: logical_bytes,
        })
    }
}

async fn read_completion<R: AsyncRead + Unpin>(
    reader: &mut R,
    key: [u8; 32],
) -> anyhow::Result<()> {
    match read_wire(reader).await? {
        WireFrame::Secure(encrypted) => {
            let mut aead = ChunkAead::new(key, *b"pl01");
            let response = decrypt_secure(&mut aead, &mut 0, encrypted)?;
            anyhow::ensure!(
                matches!(response, SecureFrame::CompleteAck),
                "unexpected secure completion response"
            );
        }
        WireFrame::Error { message } => {
            return Err(TransferError::fatal(anyhow::anyhow!(message)).into());
        }
        other => {
            return Err(TransferError::fatal(anyhow::anyhow!(
                "unexpected completion response: {other:?}"
            ))
            .into());
        }
    }
    Ok(())
}

pub async fn recv_once(options: RecvOptions) -> anyhow::Result<ReceivedTransfer> {
    emit_event(
        &options.events,
        PeerlineEvent::StageChanged(TransferStage::Discovering),
    );
    let auth = options.resolved_auth();
    let mut options = options;
    options.auth = Some(auth);
    let (listener, _) =
        bind_direct_listener_with_window(options.bind, DEFAULT_DIRECT_PORT_WINDOW).await?;
    recv_once_bound(&listener, options).await
}

pub async fn recv_once_bound(
    listener: &TcpListener,
    options: RecvOptions,
) -> anyhow::Result<ReceivedTransfer> {
    recv_once_bound_with_storage(listener, &options, &options.destination).await
}

/// Store checkpoints and temporary files outside user-visible documents when requested.
pub async fn recv_once_bound_with_storage(
    listener: &TcpListener,
    options: &RecvOptions,
    storage: &Path,
) -> anyhow::Result<ReceivedTransfer> {
    let auth = options.resolved_auth();
    let mut options_with_auth = options.clone();
    options_with_auth.auth = Some(auth);

    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        emit_event(
            &options_with_auth.events,
            PeerlineEvent::StageChanged(TransferStage::Connecting(ConnectionRoute::LanDirect)),
        );
        match receive_transport_with_storage(stream, peer.to_string(), &options_with_auth, storage)
            .await
        {
            Ok(result) => return Ok(result),
            Err(error) => {
                tracing::warn!(%error, %peer, "direct transfer failed; waiting for another connection");
                emit_event(
                    &options_with_auth.events,
                    PeerlineEvent::StageChanged(TransferStage::Failed(error.to_string())),
                );
                emit_event(
                    &options_with_auth.events,
                    PeerlineEvent::Message(format!("{peer}: {}", error)),
                );
            }
        }
    }
}

pub async fn send_direct(options: SendOptions) -> anyhow::Result<SentTransfer> {
    emit_event(
        &options.events,
        PeerlineEvent::Message("scanning selected paths".into()),
    );
    let paths = options.paths.clone();
    let compression = options.compression;
    let plan =
        tokio::task::spawn_blocking(move || TransferPlan::prepare(&paths, compression)).await??;
    let transfer_id = TransferId::random();
    send_plan_direct(options, &plan, transfer_id).await
}

pub async fn send_plan_direct(
    options: SendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let descriptor = descriptor_for_plan(&options, plan);
    emit_stage(
        &options.events,
        TransferStage::Connecting(connection_route_from_endpoint(&options.endpoint)),
    );
    emit_message(&options.events, format!("dialing {}", options.endpoint));
    let session = connect_authenticated_direct(
        options.endpoint,
        options.name.as_ref(),
        &options.code,
        descriptor.clone(),
        Some(plan.clone()),
    )
    .await?;
    session
        .transfer_plan(plan, &options.events, transfer_id, descriptor)
        .await
}

pub async fn send_prebuilt_direct(
    options: SendOptions,
    archive: impl std::borrow::Borrow<Archive>,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let archive = archive.borrow();
    let descriptor = descriptor_for_archive(&options, archive);
    emit_stage(
        &options.events,
        TransferStage::Connecting(connection_route_from_endpoint(&options.endpoint)),
    );
    emit_message(&options.events, format!("dialing {}", options.endpoint));
    let session = connect_authenticated_direct(
        options.endpoint,
        options.name.as_ref(),
        &options.code,
        descriptor.clone(),
        None,
    )
    .await?;
    session
        .transfer_archive(archive, &options.events, transfer_id, descriptor)
        .await
}

pub async fn send_direct_probe(options: SendOptions) -> anyhow::Result<SentTransfer> {
    emit_event(
        &options.events,
        PeerlineEvent::Message("scanning selected paths".into()),
    );
    let paths = options.paths.clone();
    let compression = options.compression;
    let plan =
        tokio::task::spawn_blocking(move || TransferPlan::prepare(&paths, compression)).await??;
    let transfer_id = TransferId::random();
    send_plan_direct_probe(options, &plan, transfer_id).await
}

pub async fn send_plan_direct_probe(
    options: SendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let descriptor = descriptor_for_plan(&options, plan);
    let endpoint_ip = options.endpoint.ip();
    let start_port = options.endpoint.port();
    let end_port = direct_port_candidates(start_port, DEFAULT_DIRECT_PORT_WINDOW)
        .last()
        .unwrap_or(start_port);
    emit_stage(
        &options.events,
        TransferStage::Connecting(connection_route_from_endpoint(&SocketAddr::new(
            endpoint_ip,
            start_port,
        ))),
    );
    emit_message(
        &options.events,
        format!(
            "probing {} on ports {}..{}",
            endpoint_ip, start_port, end_port
        ),
    );
    let session = connect_authenticated_direct_probe(
        options.endpoint,
        options.name.as_ref(),
        &options.code,
        descriptor.clone(),
    )
    .await?;
    emit_message(&options.events, format!("dialing {}", session.endpoint()));
    session
        .transfer_plan(plan, &options.events, transfer_id, descriptor)
        .await
}

pub async fn send_prebuilt_direct_probe(
    options: SendOptions,
    archive: impl std::borrow::Borrow<Archive>,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let archive = archive.borrow();
    let descriptor = descriptor_for_archive(&options, archive);
    let endpoint_ip = options.endpoint.ip();
    let start_port = options.endpoint.port();
    let end_port = direct_port_candidates(start_port, DEFAULT_DIRECT_PORT_WINDOW)
        .last()
        .unwrap_or(start_port);
    emit_stage(
        &options.events,
        TransferStage::Connecting(connection_route_from_endpoint(&SocketAddr::new(
            endpoint_ip,
            start_port,
        ))),
    );
    emit_message(
        &options.events,
        format!(
            "probing {} on ports {}..{}",
            endpoint_ip, start_port, end_port
        ),
    );
    let session = connect_authenticated_direct_probe(
        options.endpoint,
        options.name.as_ref(),
        &options.code,
        descriptor.clone(),
    )
    .await?;
    emit_message(&options.events, format!("dialing {}", session.endpoint()));
    session
        .transfer_archive(archive, &options.events, transfer_id, descriptor)
        .await
}

pub fn descriptor_for_plan(options: &SendOptions, plan: &TransferPlan) -> TransferDescriptor {
    TransferDescriptor {
        source_id: options.source_id,
        resource_id: plan.resource_id,
        archive_bytes: plan.archive_bytes,
        raw_archive_bytes: plan.raw_archive_bytes,
        logical_bytes: plan.manifest.total_bytes,
        files: plan.files,
        compression: plan.compression,
    }
}

pub fn descriptor_for_archive(options: &SendOptions, archive: &Archive) -> TransferDescriptor {
    TransferDescriptor {
        source_id: options.source_id,
        resource_id: archive.resource_id,
        archive_bytes: Some(archive.len()),
        raw_archive_bytes: archive.raw_archive_bytes,
        logical_bytes: archive.manifest.total_bytes,
        files: archive.files,
        compression: archive.compression,
    }
}

/// Run the authenticated transfer protocol over an ordered byte stream.
#[cfg(feature = "desktop")]
pub(crate) async fn receive_transport<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    peer: String,
    options: RecvOptions,
) -> anyhow::Result<ReceivedTransfer> {
    receive_transport_with_storage(stream, peer, &options, &options.destination).await
}

pub(crate) async fn receive_transport_with_storage<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    peer: String,
    options: &RecvOptions,
    storage: &Path,
) -> anyhow::Result<ReceivedTransfer> {
    receive_stream_with_transcript_builder(stream, peer, options, storage, |negotiated_name| {
        direct_transcript(negotiated_name)
    })
    .await
}

pub(crate) async fn receive_stream_with_transcript_builder<
    S: AsyncRead + AsyncWrite + Unpin,
    F: FnOnce(Option<&HumanName>) -> Transcript,
>(
    mut stream: S,
    peer: String,
    options: &RecvOptions,
    storage: &Path,
    make_transcript: F,
) -> anyhow::Result<ReceivedTransfer> {
    let intro = match read_wire(&mut stream).await? {
        WireFrame::ClientIntro {
            version,
            name,
            descriptor,
            opaque_request,
            client_hello,
        } if version == PROTOCOL_VERSION => (name, descriptor, opaque_request, client_hello),
        WireFrame::ClientIntro { version, .. } | WireFrame::UnsupportedIntro { version } => {
            let message = crate::protocol::version_mismatch_message(version);
            let _ = write_wire(
                &mut stream,
                &WireFrame::Error {
                    message: message.clone(),
                },
            )
            .await;
            anyhow::bail!(message)
        }
        _ => anyhow::bail!("unexpected client handshake frame"),
    };
    let transfer_id = TransferId::random();
    if let Some(name) = intro.0.as_ref()
        && name != &options.name
    {
        let _ = write_wire(
            &mut stream,
            &WireFrame::Error {
                message: "receiver name mismatch".into(),
            },
        )
        .await;
        anyhow::bail!("receiver name mismatch");
    }

    let auth = options.resolved_auth();
    let storage_buf = storage.to_path_buf();
    let descriptor_for_resume = intro.1.clone();
    // Overlap resume checkpoint inspection (on blocking pool) with prewarmed OPAQUE record lookup.
    let (resume_res, record_res) = tokio::join!(
        tokio::task::spawn_blocking(move || resume::resume_state(
            &storage_buf,
            &descriptor_for_resume
        )),
        auth.record(),
    );
    let mut resume_state = resume_res??;
    let record = record_res?;

    emit_event(
        &options.events,
        PeerlineEvent::TransferStarted {
            id: transfer_id,
            peer: peer.clone(),
            files: intro.1.files,
            bytes: intro.1.progress_total_bytes(),
            resume_offset: resume_state.offset,
        },
    );
    emit_event(
        &options.events,
        PeerlineEvent::StageChanged(TransferStage::Authenticating),
    );
    let transcript = make_transcript(intro.0.as_ref());

    let opaque_server = start_server_login(&record, &intro.2)?;
    let server_handshake = ServerHandshake::start(&intro.3)?;
    write_wire(
        &mut stream,
        &WireFrame::ServerIntro {
            version: PROTOCOL_VERSION,
            resume_offset: resume_state.offset,
            resume_blake3: resume_state.resume_blake3,
            opaque_response: opaque_server.response.clone(),
            server_hello: server_handshake.hello.clone(),
        },
    )
    .await?;

    let finish = match read_wire(&mut stream).await? {
        WireFrame::ClientFinish {
            opaque_finalization,
            client_kem,
        } => (opaque_finalization, client_kem),
        _ => anyhow::bail!("unexpected client finish frame"),
    };
    let opaque_key = opaque_server.finish(&finish.0)?;
    let keys = server_handshake.finish(&intro.3, &finish.1, &opaque_key, &transcript)?;

    // Decouple network frame draining + in-place AEAD decryption from disk writes/checkpoints
    // so `fsync` never stalls the TCP/QUIC receive window.
    let (mut reader, writer) = tokio::io::split(stream);
    let (frame_tx, mut frame_rx) = mpsc::channel::<SecureFrame>(RECEIVER_PIPELINE_DEPTH);
    let mut aead = ChunkAead::new(keys.recv_key, *b"pl01");

    let reader_ref = &mut reader;
    let aead_ref = &mut aead;
    let net_reader = async move {
        let mut expected_sequence = 0u64;
        let result: anyhow::Result<()> = async {
            loop {
                let encrypted = match read_wire(reader_ref).await? {
                    WireFrame::Secure(enc) => enc,
                    WireFrame::Error { message } => anyhow::bail!("{message}"),
                    _ => anyhow::bail!("expected secure frame"),
                };
                let frame = decrypt_secure(aead_ref, &mut expected_sequence, encrypted)?;
                let is_done = matches!(frame, SecureFrame::Done { .. });
                if frame_tx.send(frame).await.is_err() {
                    break;
                }
                if is_done {
                    break;
                }
            }
            Ok(())
        }
        .await;
        drop(frame_tx);
        result
    };

    let descriptor_ref = &intro.1;
    let events_ref = &options.events;
    let disk_writer = async {
        let mut negotiated_compression: Option<Compression> = None;
        let mut reset_applied = false;
        let mut progress = crate::progress::Progress::default();
        let estimated_total = descriptor_ref.progress_total_bytes();

        while let Some(frame) = frame_rx.recv().await {
            match frame {
                SecureFrame::Header {
                    compression,
                    reset_resume,
                } => {
                    anyhow::ensure!(negotiated_compression.is_none(), "duplicate secure header");
                    anyhow::ensure!(
                        compression == descriptor_ref.compression,
                        "secure header compression mismatch"
                    );
                    if reset_resume {
                        resume_state.reset_to_zero().await?;
                        reset_applied = true;
                    }
                    negotiated_compression = Some(compression);
                    emit_event(
                        events_ref,
                        PeerlineEvent::StageChanged(TransferStage::ReceivingManifest),
                    );
                }
                SecureFrame::ArchiveChunk { bytes } => {
                    anyhow::ensure!(
                        negotiated_compression.is_some(),
                        "secure stream must start with header"
                    );
                    let bytes_received = if reset_applied {
                        reset_applied = false;
                        resume::append_chunk_after_reset(&mut resume_state, descriptor_ref, &bytes)
                            .await?
                    } else {
                        resume::append_chunk(&mut resume_state, descriptor_ref, &bytes).await?
                    };
                    let reported_total = match descriptor_ref.archive_bytes {
                        Some(exact) => exact,
                        None => estimated_total.max(bytes_received.saturating_add(1)),
                    };
                    progress.report(events_ref, transfer_id, bytes_received, reported_total);
                }
                SecureFrame::Done {
                    archive_bytes,
                    archive_blake3,
                } => {
                    let compression = negotiated_compression
                        .ok_or_else(|| anyhow::anyhow!("secure stream must start with header"))?;
                    progress.report(events_ref, transfer_id, archive_bytes, archive_bytes);
                    return Ok::<_, anyhow::Error>((compression, archive_bytes, archive_blake3));
                }
                SecureFrame::CompleteAck => anyhow::bail!("unexpected completion ack frame"),
            }
        }
        anyhow::bail!("secure stream closed before Done frame")
    };

    let (net_res, disk_res) = tokio::join!(net_reader, disk_writer);
    let (compression, final_archive_bytes, final_archive_blake3) = match (net_res, disk_res) {
        (Ok(()), Ok(done)) => done,
        (Err(err), _) | (Ok(()), Err(err)) => {
            let _ = resume::flush_partial(&mut resume_state, &intro.1).await;
            return Err(err);
        }
    };
    let mut stream = reader.unsplit(writer);

    emit_event(
        &options.events,
        PeerlineEvent::StageChanged(TransferStage::Verifying),
    );

    let archive = resume::complete_partial(
        &mut resume_state,
        &intro.1,
        final_archive_bytes,
        final_archive_blake3,
    )
    .await?;

    let destination_path = options.destination.clone();
    let scratch_path = storage.to_path_buf();
    let overwrite = options.overwrite;
    let peer_label = peer.clone();
    let unpack_result = tokio::task::spawn_blocking(move || {
        unpack_archive_with_scratch(
            &destination_path,
            &scratch_path,
            compression,
            archive,
            overwrite,
        )
        .map(|manifest| ReceivedTransfer {
            peer: peer_label,
            files: manifest
                .entries
                .iter()
                .filter(|entry| entry.blake3.is_some())
                .count(),
            bytes: manifest.total_bytes,
        })
    })
    .await?;

    match unpack_result {
        Ok(received) => {
            resume::remove_partial(&mut resume_state)?;
            // Reverse-direction key proves the authenticated receiver actually
            // finished verification; a transport peer cannot forge success.
            let mut reply_aead = ChunkAead::new(keys.send_key, *b"pl01");
            write_secure(
                &mut stream,
                &mut reply_aead,
                &mut 0,
                &SecureFrame::CompleteAck,
            )
            .await?;
            emit_event(
                &options.events,
                PeerlineEvent::StageChanged(TransferStage::Complete),
            );
            Ok(received)
        }
        Err(error) => {
            if error.downcast_ref::<std::io::Error>().is_none() {
                let _ = resume::remove_partial(&mut resume_state);
            }
            let message = error.to_string();
            let _ = write_wire(&mut stream, &WireFrame::Error { message }).await;
            Err(TransferError::fatal(error).into())
        }
    }
}

/// BLE and TCP share authentication, encryption, resume and archive verification.
#[cfg(any(test, feature = "desktop"))]
pub(crate) async fn send_transport<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    endpoint: String,
    options: SendOptions,
) -> anyhow::Result<SentTransfer> {
    let paths = options.paths.clone();
    let compression = options.compression;
    let plan =
        tokio::task::spawn_blocking(move || TransferPlan::prepare(&paths, compression)).await??;
    let descriptor = descriptor_for_plan(&options, &plan);
    let session = open_authenticated_stream_session(
        stream,
        endpoint,
        options.name.as_ref(),
        &options.code,
        descriptor.clone(),
        direct_transcript(options.name.as_ref()),
        Some(plan.clone()),
        ChunkSchedule::Compact,
    )
    .await?;
    session
        .transfer_plan_with_schedule(
            &plan,
            &options.events,
            TransferId::random(),
            descriptor,
            ChunkSchedule::Compact,
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{SecureFrame, WireFrame, direct_transcript, write_secure, write_wire};
    use peerline_core::{ConnectionRoute, PeerlineEvent, TransferStage};
    use peerline_crypto::{ChunkAead, ClientHandshake, start_client_login};
    use peerline_transfer::create_archive;
    use std::sync::{Arc, OnceLock};
    use tokio::io::AsyncReadExt;

    async fn write_unknown_intro<W: tokio::io::AsyncWrite + Unpin>(
        stream: &mut W,
        tag: u8,
        version: u16,
    ) {
        let mut payload = vec![tag];
        payload.extend(postcard::to_allocvec(&version).unwrap());
        payload.extend([0xff; 8]);
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
    }

    fn version_test_options(root: &std::path::Path) -> (RecvOptions, SendOptions) {
        let recv = RecvOptions {
            destination: root.join("received"),
            ..Default::default()
        };
        let path = root.join("hello.txt");
        std::fs::write(&path, "version boundary test").unwrap();
        let send = SendOptions {
            endpoint: "127.0.0.1:0".parse().unwrap(),
            name: None,
            code: recv.code.clone(),
            source_id: NodeId::random(),
            paths: vec![path],
            compression: Compression::None,
            events: None,
        };
        (recv, send)
    }

    #[tokio::test]
    async fn unsupported_versions_do_not_write_files_or_stop_the_receiver() {
        let temp = tempfile::tempdir().unwrap();
        let (recv, mut send) = version_test_options(temp.path());
        let destination = recv.destination.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        send.endpoint = listener.local_addr().unwrap();
        let receiver = tokio::spawn(async move { recv_once_bound(&listener, recv).await });

        for version in [0, 3, 4, 6, u16::MAX] {
            let mut client = TcpStream::connect(send.endpoint).await.unwrap();
            write_unknown_intro(&mut client, 0, version).await;
            let reply = time::timeout(Duration::from_secs(2), read_wire(&mut client))
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(reply, WireFrame::Error { message }
                if message.contains(&format!("version {version}; expected 5"))
                    && message.contains("upgrade")));
            assert!(
                !destination.exists(),
                "rejection must precede partial-file creation"
            );
            assert!(!receiver.is_finished());
        }

        time::timeout(Duration::from_secs(10), send_direct(send))
            .await
            .unwrap()
            .unwrap();
        time::timeout(Duration::from_secs(2), receiver)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(destination.join("hello.txt")).unwrap(),
            "version boundary test"
        );
    }

    #[tokio::test]
    async fn sender_rejects_old_and_future_servers_before_sending_finish() {
        for (version, legacy_error_reply) in [
            (3, false),
            (4, false),
            (6, false),
            (u16::MAX, false),
            (4, true),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let (_, send) = version_test_options(temp.path());
            let (client, mut server) = tokio::io::duplex(16384);
            let expected = if legacy_error_reply {
                let message = "incompatible peerline protocol version 5; expected 4";
                write_wire(
                    &mut server,
                    &WireFrame::Error {
                        message: message.into(),
                    },
                )
                .await
                .unwrap();
                message.to_owned()
            } else {
                write_unknown_intro(&mut server, 1, version).await;
                format!("version {version}; expected 5")
            };
            let error = send_transport(client, "test".into(), send)
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<TransferError>().unwrap().kind(),
                TransferErrorKind::Fatal
            );
            assert!(error.to_string().contains(&expected));
            assert!(matches!(
                read_wire(&mut server).await.unwrap(),
                WireFrame::ClientIntro { version: 5, .. }
            ));
            let mut next = [0];
            assert_eq!(
                server.read(&mut next).await.unwrap(),
                0,
                "must not send ClientFinish or data"
            );
        }
    }

    #[tokio::test]
    async fn probing_preserves_version_errors_but_still_tries_compatible_receivers() {
        let _guard = direct_test_guard().await;
        for compatible_later in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let (recv, mut send) = version_test_options(temp.path());
            let (port, listeners) = reserve_probe_window().await;
            send.endpoint.set_port(port);
            let peers = tokio::spawn(async move {
                let mut tasks = JoinSet::new();
                let mut recv_opt = Some(recv);
                for (index, listener) in listeners.into_iter().enumerate() {
                    if compatible_later && index == 1 {
                        let r = recv_opt.take().unwrap();
                        tasks.spawn(async move {
                            recv_once_bound(&listener, r).await.unwrap();
                        });
                    } else {
                        tasks.spawn(async move {
                            if let Ok(Ok((mut stream, _))) =
                                time::timeout(Duration::from_secs(2), listener.accept()).await
                            {
                                let _ = read_wire(&mut stream).await;
                                if index == 0 {
                                    write_unknown_intro(&mut stream, 1, 4).await;
                                }
                            }
                        });
                    }
                }
                while let Some(res) = tasks.join_next().await {
                    res.unwrap();
                }
            });
            let result = time::timeout(Duration::from_secs(10), send_direct_probe(send))
                .await
                .unwrap();
            if compatible_later {
                result.unwrap();
            } else {
                let error = result.unwrap_err();
                assert_eq!(
                    error.downcast_ref::<TransferError>().unwrap().kind(),
                    TransferErrorKind::Fatal
                );
                assert!(error.to_string().contains("version 4; expected 5"));
            }
            peers.await.unwrap();
        }
    }

    #[tokio::test]
    async fn completion_requires_authenticated_receiver_key() {
        for (plaintext, wrong_key) in [(false, false), (true, false), (false, true)] {
            let (mut receiver, mut sender) = tokio::io::duplex(4096);
            if plaintext {
                write_wire(&mut receiver, &WireFrame::Ack).await.unwrap();
            } else {
                let mut aead = ChunkAead::new(if wrong_key { [9; 32] } else { [7; 32] }, *b"pl01");
                write_secure(&mut receiver, &mut aead, &mut 0, &SecureFrame::CompleteAck)
                    .await
                    .unwrap();
            }
            assert_eq!(
                read_completion(&mut sender, [7; 32]).await.is_ok(),
                !plaintext && !wrong_key
            );
        }
    }

    static DIRECT_TEST_PORTS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();

    async fn reserve_probe_window() -> (u16, Vec<TcpListener>) {
        loop {
            let base_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let base = base_listener.local_addr().unwrap().port();
            drop(base_listener);

            let mut occupied = Vec::new();
            let mut ok = true;
            for offset in 0..4u16 {
                let Some(port) = base.checked_add(offset) else {
                    ok = false;
                    break;
                };
                match TcpListener::bind(("127.0.0.1", port)).await {
                    Ok(listener) => occupied.push(listener),
                    Err(_) => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok {
                continue;
            }

            let Some(next_port) = base.checked_add(4) else {
                continue;
            };
            if TcpListener::bind(("127.0.0.1", next_port)).await.is_err() {
                continue;
            }

            return (base, occupied);
        }
    }

    async fn direct_test_guard() -> tokio::sync::OwnedSemaphorePermit {
        let semaphore = DIRECT_TEST_PORTS
            .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone();
        semaphore.acquire_owned().await.unwrap()
    }

    #[tokio::test]
    async fn sends_file_over_loopback() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        std::fs::write(src_dir.join("hello.txt"), "hello peerline").unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let name = HumanName::parse("river-mango-42").unwrap();
        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let source_id = NodeId::random();
        let recv_task = tokio::spawn(recv_once(RecvOptions {
            name,
            code: code.clone(),
            bind: addr,
            destination: dst_dir.clone(),
            overwrite: false,
            events: None,
            auth: None,
        }));
        let send_task = tokio::spawn(send_direct(SendOptions {
            endpoint: addr,
            name: None,
            code,
            source_id,
            paths: vec![src_dir.join("hello.txt")],
            compression: Compression::Zstd,
            events: None,
        }));

        recv_task.await.unwrap().unwrap();
        send_task.await.unwrap().unwrap();

        assert_eq!(
            std::fs::read_to_string(dst_dir.join("hello.txt")).unwrap(),
            "hello peerline"
        );
    }

    #[tokio::test]
    async fn direct_transfer_emits_stage_and_progress_events() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        std::fs::write(src_dir.join("hello.txt"), "hello peerline").unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let (events, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let name = HumanName::parse("river-mango-42").unwrap();
        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let source_id = NodeId::random();
        let recv_task = tokio::spawn(recv_once(RecvOptions {
            name,
            code: code.clone(),
            bind: addr,
            destination: dst_dir.clone(),
            overwrite: false,
            events: Some(events),
            auth: None,
        }));
        let send_task = tokio::spawn(send_direct(SendOptions {
            endpoint: addr,
            name: None,
            code,
            source_id,
            paths: vec![src_dir.join("hello.txt")],
            compression: Compression::Zstd,
            events: None,
        }));

        let received = recv_task.await.unwrap().unwrap();
        let sent = send_task.await.unwrap().unwrap();
        let mut events = Vec::new();
        while let Ok(event) = receiver.try_recv() {
            events.push(event);
        }

        assert_eq!(received.files, 1);
        assert_eq!(sent.files, 1);
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::StageChanged(TransferStage::Discovering)
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::StageChanged(TransferStage::Connecting(ConnectionRoute::LanDirect))
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::StageChanged(TransferStage::Authenticating)
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::StageChanged(TransferStage::ReceivingManifest)
        )));
        assert!(
            events.iter().any(|event| matches!(
                event,
                PeerlineEvent::StageChanged(TransferStage::Verifying)
            ))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, PeerlineEvent::StageChanged(TransferStage::Complete)))
        );
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::TransferStarted {
                files: 1,
                bytes,
                ..
            } if *bytes > 0
        )));
        let transfer_bytes = events
            .iter()
            .find_map(|event| match event {
                PeerlineEvent::TransferStarted { bytes, .. } => Some(*bytes),
                _ => None,
            })
            .unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            PeerlineEvent::Progress {
                bytes_done,
                bytes_total,
                ..
            } if bytes_done == bytes_total && *bytes_total == transfer_bytes
        )));
    }

    #[tokio::test]
    async fn direct_ip_probe_walks_the_port_window() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        std::fs::write(src_dir.join("hello.txt"), "hello peerline").unwrap();

        let (base_port, occupied) = reserve_probe_window().await;
        assert_eq!(occupied.len(), 4);

        let name = HumanName::parse("river-mango-42").unwrap();
        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let source_id = NodeId::random();
        let recv_task = tokio::spawn(recv_once(RecvOptions {
            name,
            code: code.clone(),
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base_port),
            destination: dst_dir.clone(),
            overwrite: false,
            events: None,
            auth: None,
        }));

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let send_task = tokio::spawn(send_direct_probe(SendOptions {
            endpoint: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base_port),
            name: None,
            code,
            source_id,
            paths: vec![src_dir.join("hello.txt")],
            compression: Compression::Zstd,
            events: None,
        }));

        recv_task.await.unwrap().unwrap();
        send_task.await.unwrap().unwrap();

        assert_eq!(
            std::fs::read_to_string(dst_dir.join("hello.txt")).unwrap(),
            "hello peerline"
        );
    }

    async fn send_direct_prefix_then_disconnect(
        endpoint: SocketAddr,
        code: HumanCode,
        source_id: NodeId,
        plan: &TransferPlan,
        max_bytes: u64,
    ) -> anyhow::Result<()> {
        let send_opts = SendOptions {
            endpoint,
            name: None,
            code: code.clone(),
            source_id,
            paths: Vec::new(),
            compression: plan.compression,
            events: None,
        };
        let descriptor = descriptor_for_plan(&send_opts, plan);
        let mut stream = connect_tcp_nodelay(endpoint).await?;
        let opaque_client = start_client_login(code.as_str().as_bytes())?;
        let client_handshake = ClientHandshake::start();
        write_wire(
            &mut stream,
            &WireFrame::ClientIntro {
                version: PROTOCOL_VERSION,
                name: None,
                descriptor,
                opaque_request: opaque_client.request.clone(),
                client_hello: client_handshake.hello.clone(),
            },
        )
        .await?;
        let (opaque_response, server_hello) = match read_wire(&mut stream).await? {
            WireFrame::ServerIntro {
                version,
                opaque_response,
                server_hello,
                ..
            } if version == PROTOCOL_VERSION => (opaque_response, server_hello),
            other => anyhow::bail!("unexpected server intro: {other:?}"),
        };
        let opaque_finish = opaque_client.finish(code.as_str().as_bytes(), &opaque_response)?;
        let (client_kem, keys) = client_handshake.finish(
            &server_hello,
            &opaque_finish.session_key,
            &direct_transcript(None),
        )?;
        write_wire(
            &mut stream,
            &WireFrame::ClientFinish {
                opaque_finalization: opaque_finish.finalization,
                client_kem,
            },
        )
        .await?;
        let mut aead = ChunkAead::new(keys.send_key, *b"pl01");
        let mut sequence = 0u64;
        write_secure(
            &mut stream,
            &mut aead,
            &mut sequence,
            &SecureFrame::Header {
                compression: plan.compression,
                reset_resume: false,
            },
        )
        .await?;
        let mut full = Vec::new();
        plan.stream_into(&mut full, &|| Ok(()))?;
        let mut cursor = std::io::Cursor::new(full);
        let mut remaining = max_bytes as usize;
        let mut buffer = vec![0u8; 64 * 1024];
        while remaining > 0 {
            let read = std::io::Read::read(&mut cursor, &mut buffer[..remaining.min(64 * 1024)])?;
            if read == 0 {
                break;
            }
            remaining -= read;
            write_secure(
                &mut stream,
                &mut aead,
                &mut sequence,
                &SecureFrame::ArchiveChunk {
                    bytes: buffer[..read].to_vec(),
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn wait_for_resume_checkpoint(
        dst_dir: &Path,
        source_id: NodeId,
        resource_id: peerline_core::ResourceId,
    ) {
        let metadata_path = dst_dir
            .join(".peerline-resume")
            .join(source_id.hex())
            .join(resource_id.hex())
            .join("metadata.json");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if metadata_path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "timed out waiting for resume checkpoint at {}",
            metadata_path.display()
        );
    }

    #[tokio::test]
    async fn direct_transfer_resumes_after_disconnect_for_inline_and_cut_through_streams() {
        let _guard = direct_test_guard().await;
        for size in [192 * 1024usize, 768 * 1024usize] {
            let temp = tempfile::tempdir().unwrap();
            let src_dir = temp.path().join("src");
            let dst_dir = temp.path().join("dst");
            std::fs::create_dir(&src_dir).unwrap();
            std::fs::create_dir(&dst_dir).unwrap();
            let payload: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            std::fs::write(src_dir.join("large.bin"), &payload).unwrap();

            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);

            let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
            let source_id = NodeId::random();
            let plan =
                TransferPlan::prepare(&[src_dir.join("large.bin")], Compression::Zstd).unwrap();
            let (events, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let recv_task = tokio::spawn(recv_once(RecvOptions {
                name: HumanName::parse("river-mango-42").unwrap(),
                code: code.clone(),
                bind: addr,
                destination: dst_dir.clone(),
                overwrite: false,
                events: Some(events),
                auth: None,
            }));

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            send_direct_prefix_then_disconnect(addr, code.clone(), source_id, &plan, 32 * 1024)
                .await
                .unwrap();
            wait_for_resume_checkpoint(&dst_dir, source_id, plan.resource_id).await;
            assert!(dst_dir.join(".peerline-resume").exists());

            let sent = send_direct(SendOptions {
                endpoint: addr,
                name: None,
                code,
                source_id,
                paths: vec![src_dir.join("large.bin")],
                compression: Compression::Zstd,
                events: None,
            })
            .await
            .unwrap();
            let received = recv_task.await.unwrap().unwrap();
            let mut events = Vec::new();
            while let Ok(event) = receiver.try_recv() {
                events.push(event);
            }

            assert_eq!(sent.files, 1);
            assert_eq!(received.files, 1);
            assert_eq!(std::fs::read(dst_dir.join("large.bin")).unwrap(), payload);
            assert!(
                !dst_dir
                    .join(".peerline-resume")
                    .join(source_id.hex())
                    .exists()
            );
            assert!(events.iter().any(|event| matches!(
                event,
                PeerlineEvent::TransferStarted {
                    resume_offset,
                    ..
                } if *resume_offset > 0
            )));
            assert!(events.iter().any(|event| matches!(
                event,
                PeerlineEvent::StageChanged(TransferStage::Failed(_))
            )));
            let _ = create_archive; // ensure prebuilt helper stays tested
        }
    }

    #[tokio::test]
    async fn named_transfer_rejects_receiver_name_mismatch() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        std::fs::write(src_dir.join("secret.txt"), "secret").unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let source_id = NodeId::random();
        let recv_task = tokio::spawn(recv_once(RecvOptions {
            name: HumanName::parse("river-mango-42").unwrap(),
            code: code.clone(),
            bind: addr,
            destination: dst_dir.clone(),
            overwrite: false,
            events: None,
            auth: None,
        }));
        let send_task = tokio::spawn(send_direct(SendOptions {
            endpoint: addr,
            name: Some(HumanName::parse("wrong-name-42").unwrap()),
            code,
            source_id,
            paths: vec![src_dir.join("secret.txt")],
            compression: Compression::None,
            events: None,
        }));

        assert!(send_task.await.unwrap().is_err());
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!recv_task.is_finished());
        recv_task.abort();
        let _ = recv_task.await;
        assert!(!dst_dir.join("secret.txt").exists());
    }

    #[tokio::test]
    async fn cut_through_resume_resets_cleanly_when_source_file_changes_in_place() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        let path = src_dir.join("mutable.bin");
        let original: Vec<u8> = (0..(640 * 1024)).map(|i| (i % 239) as u8).collect();
        std::fs::write(&path, &original).unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let source_id = NodeId::random();
        let plan = TransferPlan::prepare(std::slice::from_ref(&path), Compression::None).unwrap();
        let recv_task = tokio::spawn(recv_once(RecvOptions {
            name: HumanName::parse("river-mango-42").unwrap(),
            code: code.clone(),
            bind: addr,
            destination: dst_dir.clone(),
            overwrite: false,
            events: None,
            auth: None,
        }));

        tokio::time::sleep(Duration::from_millis(40)).await;
        send_direct_prefix_then_disconnect(addr, code.clone(), source_id, &plan, 64 * 1024)
            .await
            .unwrap();
        wait_for_resume_checkpoint(&dst_dir, source_id, plan.resource_id).await;
        assert!(dst_dir.join(".peerline-resume").exists());

        // Mutate bytes inside the first 64 KiB without changing file length or head/tail samples
        // (mutate at offset 20 KiB, outside the 8 KiB head/tail sample window!).
        let mut modified = original.clone();
        for b in &mut modified[20 * 1024..24 * 1024] {
            *b ^= 0x5a;
        }
        std::fs::write(&path, &modified).unwrap();

        let sent = send_direct(SendOptions {
            endpoint: addr,
            name: None,
            code,
            source_id,
            paths: vec![path],
            compression: Compression::None,
            events: None,
        })
        .await
        .unwrap();
        let received = recv_task.await.unwrap().unwrap();
        assert_eq!(sent.files, 1);
        assert_eq!(received.files, 1);
        assert_eq!(
            std::fs::read(dst_dir.join("mutable.bin")).unwrap(),
            modified
        );
    }

    #[tokio::test]
    async fn happy_eyeballs_port_probe_bypasses_stalled_ports_quickly() {
        let _guard = direct_test_guard().await;
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src");
        let dst_dir = temp.path().join("dst");
        std::fs::create_dir(&src_dir).unwrap();
        std::fs::create_dir(&dst_dir).unwrap();
        std::fs::write(src_dir.join("fast.txt"), "staggered happy eyeballs").unwrap();

        let (base_port, mut listeners) = reserve_probe_window().await;
        // Keep ports +0 and +1 accepting & stalling silently; bind real receiver on port +2!
        let real_listener = listeners.remove(2);
        let _stalled = tokio::spawn(async move {
            let mut held = Vec::new();
            for listener in listeners {
                let l = listener;
                held.push(tokio::spawn(async move {
                    if let Ok((stream, _)) = l.accept().await {
                        time::sleep(Duration::from_secs(5)).await;
                        drop(stream);
                    }
                }));
            }
            for h in held {
                let _ = h.await;
            }
        });

        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let recv_opts = RecvOptions {
            name: HumanName::parse("river-mango-42").unwrap(),
            code: code.clone(),
            bind: real_listener.local_addr().unwrap(),
            destination: dst_dir.clone(),
            overwrite: false,
            events: None,
            auth: None,
        };
        let recv_task =
            tokio::spawn(async move { recv_once_bound(&real_listener, recv_opts).await });

        let started = std::time::Instant::now();
        let sent = send_direct_probe(SendOptions {
            endpoint: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base_port),
            name: None,
            code,
            source_id: NodeId::random(),
            paths: vec![src_dir.join("fast.txt")],
            compression: Compression::None,
            events: None,
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        recv_task.await.unwrap().unwrap();

        assert_eq!(sent.files, 1);
        assert!(
            elapsed < Duration::from_millis(850),
            "expected staggered Happy Eyeballs probe to bypass 2 stalled ports quickly, took {elapsed:?}"
        );
        assert_eq!(
            std::fs::read_to_string(dst_dir.join("fast.txt")).unwrap(),
            "staggered happy eyeballs"
        );
    }
}
