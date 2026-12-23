use crate::{
    archive_io::{
        ChunkSchedule, PreparedChunkStream, StreamSegment, spawn_archive_chunks, spawn_plan_chunks,
    },
    direct::{
        RecvOptions, SendOptions, SentTransfer, TransferError, descriptor_for_archive,
        descriptor_for_plan,
    },
    protocol::{
        PROTOCOL_VERSION, SecureFrame, WireFrame, decode_wire_owned, decrypt_secure,
        direct_transcript_for_route, encode_wire, encrypt_secure_wire_payload,
    },
    resume,
};
use futures::{SinkExt, StreamExt};
use peerline_core::{
    Compression, ConnectionRoute, PeerlineEvent, TransferDescriptor, TransferId, TransferStage,
};
use peerline_crypto::{
    ChunkAead, ClientHandshake, ClientKem, ServerHandshake, SessionKeys, start_client_login,
    start_server_login,
};
use peerline_transfer::{Archive, TransferPlan, unpack_archive_from_reader};
use std::{net::SocketAddr, pin::Pin, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::mpsc,
    time,
};
use tokio_socks::tcp::Socks5Stream;
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async, client_async, connect_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

mod i2p;

pub use i2p::{
    I2pForward, I2pSession, bind_i2p_listener, create_i2p_stream_session, forward_i2p_to_listener,
    i2p_sam_available, normalize_i2p_url,
};

const PUBLIC_TUNNEL_ROUTE_LABEL: &str = "public-tunnel";
const TOR_ONION_ROUTE_LABEL: &str = "tor-onion";
const I2P_ROUTE_LABEL: &str = "i2p";
const PUBLIC_TUNNEL_SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const I2P_SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(75);
const WS_PIPELINE_DEPTH: usize = 16;

pub(crate) trait AsyncStreamIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStreamIo for T {}
pub(crate) type BoxedTransportIo = Pin<Box<dyn AsyncStreamIo>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicTunnelProvider {
    Cloudflared,
    Localtunnel,
    Tmole,
}

impl PublicTunnelProvider {
    pub fn label(self) -> &'static str {
        match self {
            Self::Cloudflared => "cloudflared",
            Self::Localtunnel => "localtunnel",
            Self::Tmole => "tmole",
        }
    }
}

pub fn normalize_public_tunnel_url(raw: &str) -> anyhow::Result<String> {
    let mut url = reqwest::Url::parse(raw)?;
    match url.scheme() {
        "http" => {
            url.set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("could not convert tunnel URL to ws"))?;
        }
        "https" => {
            url.set_scheme("wss")
                .map_err(|_| anyhow::anyhow!("could not convert tunnel URL to wss"))?;
        }
        "ws" | "wss" => {}
        other => anyhow::bail!("unsupported tunnel URL scheme: {other}"),
    }

    if matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1")) {
        anyhow::bail!("public tunnel URL must not point at loopback");
    }

    Ok(url.to_string())
}

pub fn normalize_tor_onion_url(raw: &str) -> anyhow::Result<String> {
    let raw = if raw.contains("://") {
        raw.to_string()
    } else {
        format!("ws://{raw}")
    };
    let mut url = reqwest::Url::parse(&raw)?;
    match url.scheme() {
        "http" => {
            url.set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("could not convert onion URL to ws"))?;
        }
        "ws" => {}
        "https" | "wss" => {
            anyhow::bail!("Tor onion transport currently supports ws/http, not wss/https")
        }
        other => anyhow::bail!("unsupported onion URL scheme: {other}"),
    }

    let Some(host) = url.host_str() else {
        anyhow::bail!("Tor onion URL is missing a host");
    };
    if !host.to_ascii_lowercase().ends_with(".onion") {
        anyhow::bail!("Tor onion URL host must end with .onion");
    }

    Ok(url.to_string())
}

pub async fn bind_public_tunnel_listener() -> anyhow::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let actual = listener.local_addr()?;
    Ok((listener, actual))
}

pub async fn bind_tor_onion_listener() -> anyhow::Result<(TcpListener, SocketAddr)> {
    bind_public_tunnel_listener().await
}

pub async fn recv_public_tunnel_bound(
    listener: &TcpListener,
    options: RecvOptions,
    endpoint_label: String,
) -> anyhow::Result<crate::direct::ReceivedTransfer> {
    recv_ws_bound(
        listener,
        options,
        endpoint_label,
        ConnectionRoute::PublicTunnel,
        PUBLIC_TUNNEL_ROUTE_LABEL,
        "public tunnel",
    )
    .await
}

pub async fn recv_tor_onion_bound(
    listener: &TcpListener,
    options: RecvOptions,
    endpoint_label: String,
) -> anyhow::Result<crate::direct::ReceivedTransfer> {
    recv_ws_bound(
        listener,
        options,
        endpoint_label,
        ConnectionRoute::TorOnion,
        TOR_ONION_ROUTE_LABEL,
        "Tor onion",
    )
    .await
}

pub async fn recv_i2p_bound(
    listener: &TcpListener,
    options: RecvOptions,
    endpoint_label: String,
) -> anyhow::Result<crate::direct::ReceivedTransfer> {
    recv_ws_bound(
        listener,
        options,
        endpoint_label,
        ConnectionRoute::I2p,
        I2P_ROUTE_LABEL,
        "I2P",
    )
    .await
}

async fn recv_ws_bound(
    listener: &TcpListener,
    options: RecvOptions,
    endpoint_label: String,
    route: ConnectionRoute,
    route_label: &'static str,
    log_label: &'static str,
) -> anyhow::Result<crate::direct::ReceivedTransfer> {
    let auth = options.resolved_auth();
    let mut options = options;
    options.auth = Some(auth);

    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        #[allow(clippy::result_large_err)]
        let accept = |req: &Request, response: Response| {
            tracing::debug!(path = %req.uri().path(), route = log_label, "accepted websocket bridge");
            Ok(response)
        };
        let mut ws_stream = match accept_hdr_async(stream, accept).await {
            Ok(ws_stream) => ws_stream,
            Err(error) => {
                tracing::debug!(%error, route = log_label, "websocket bridge handshake failed");
                continue;
            }
        };

        emit_event(
            &options.events,
            PeerlineEvent::StageChanged(TransferStage::Connecting(route.clone())),
        );
        match receive_ws_stream(
            &mut ws_stream,
            endpoint_label.clone(),
            options.clone(),
            route_label,
        )
        .await
        {
            Ok(result) => return Ok(result),
            Err(error) => {
                tracing::warn!(%error, %peer, route = log_label, "websocket bridge transfer failed; waiting for another connection");
                emit_event(
                    &options.events,
                    PeerlineEvent::StageChanged(TransferStage::Failed(error.to_string())),
                );
                emit_event(
                    &options.events,
                    PeerlineEvent::Message(format!("{endpoint_label}: {}", error)),
                );
            }
        }
    }
}

enum TunnelWs {
    Public(Box<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>),
    Boxed(Box<WebSocketStream<BoxedTransportIo>>),
}

impl TunnelWs {
    async fn send(&mut self, msg: Message) -> anyhow::Result<()> {
        match self {
            Self::Public(ws) => ws.send(msg).await?,
            Self::Boxed(ws) => ws.send(msg).await?,
        }
        Ok(())
    }

    async fn feed(&mut self, msg: Message) -> anyhow::Result<()> {
        match self {
            Self::Public(ws) => ws.feed(msg).await?,
            Self::Boxed(ws) => ws.feed(msg).await?,
        }
        Ok(())
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Public(ws) => ws.flush().await?,
            Self::Boxed(ws) => ws.flush().await?,
        }
        Ok(())
    }

    async fn next(&mut self) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
        match self {
            Self::Public(ws) => ws.next().await,
            Self::Boxed(ws) => ws.next().await,
        }
    }

    async fn close(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Public(ws) => (**ws).close(None).await?,
            Self::Boxed(ws) => (**ws).close(None).await?,
        }
        Ok(())
    }
}

pub struct AuthenticatedTunnelSession {
    endpoint: String,
    stream: TunnelWs,
    _transport_control: Option<tokio::net::TcpStream>,
    opaque_finalization: Vec<u8>,
    client_kem: ClientKem,
    keys: SessionKeys,
    resume_offset: u64,
    resume_blake3: Option<[u8; 32]>,
    speculative_zero_stream: Option<PreparedChunkStream>,
}

pub async fn connect_authenticated_public_tunnel(
    endpoint: String,
    name: Option<&peerline_core::HumanName>,
    code: &peerline_core::HumanCode,
    descriptor: TransferDescriptor,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedTunnelSession> {
    let endpoint = normalize_public_tunnel_url(&endpoint)?;
    match time::timeout(PUBLIC_TUNNEL_SESSION_OPEN_TIMEOUT, async {
        let (ws_raw, _) = connect_async_with_config(&endpoint, None, true).await?;
        open_tunnel_ws_session(
            TunnelWs::Public(Box::new(ws_raw)),
            endpoint.clone(),
            name,
            code,
            descriptor,
            PUBLIC_TUNNEL_ROUTE_LABEL,
            speculative_plan,
        )
        .await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => anyhow::bail!(
            "timed out connecting to {} after {} seconds",
            endpoint,
            PUBLIC_TUNNEL_SESSION_OPEN_TIMEOUT.as_secs()
        ),
    }
}

pub async fn connect_authenticated_tor_onion(
    endpoint: String,
    socks_proxy: SocketAddr,
    name: Option<&peerline_core::HumanName>,
    code: &peerline_core::HumanCode,
    descriptor: TransferDescriptor,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedTunnelSession> {
    let endpoint = normalize_tor_onion_url(&endpoint)?;
    match time::timeout(PUBLIC_TUNNEL_SESSION_OPEN_TIMEOUT, async {
        let url = reqwest::Url::parse(&endpoint)?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("Tor onion URL is missing a host"))?
            .to_string();
        let port = url.port_or_known_default().unwrap_or(80);
        let tcp = tokio::net::TcpStream::connect(socks_proxy).await?;
        let _ = tcp.set_nodelay(true);
        let socks = Socks5Stream::connect_with_socket(tcp, (host.as_str(), port)).await?;
        let io: BoxedTransportIo = Box::pin(socks);
        let (ws_stream, _) = client_async(&endpoint, io).await?;
        open_tunnel_ws_session(
            TunnelWs::Boxed(Box::new(ws_stream)),
            endpoint.clone(),
            name,
            code,
            descriptor,
            TOR_ONION_ROUTE_LABEL,
            speculative_plan,
        )
        .await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => anyhow::bail!(
            "timed out connecting to {} after {} seconds",
            endpoint,
            PUBLIC_TUNNEL_SESSION_OPEN_TIMEOUT.as_secs()
        ),
    }
}

pub async fn connect_authenticated_i2p(
    endpoint: String,
    sam_addr: SocketAddr,
    name: Option<&peerline_core::HumanName>,
    code: &peerline_core::HumanCode,
    descriptor: TransferDescriptor,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedTunnelSession> {
    let endpoint = normalize_i2p_url(&endpoint)?;
    match time::timeout(
        I2P_SESSION_OPEN_TIMEOUT,
        i2p::open_i2p_session(
            endpoint.clone(),
            sam_addr,
            name,
            code,
            descriptor,
            speculative_plan,
        ),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => anyhow::bail!(
            "timed out connecting to {} after {} seconds",
            endpoint,
            I2P_SESSION_OPEN_TIMEOUT.as_secs()
        ),
    }
}

pub async fn send_public_tunnel(
    options: SendOptions,
    endpoint: String,
) -> anyhow::Result<SentTransfer> {
    emit_event(
        &options.events,
        PeerlineEvent::Message("scanning selected paths".into()),
    );
    let paths = options.paths.clone();
    let compression = options.compression;
    let plan =
        tokio::task::spawn_blocking(move || TransferPlan::prepare(&paths, compression)).await??;
    let transfer_id = TransferId::random();
    send_plan_public_tunnel(options, &plan, transfer_id, endpoint).await
}

pub async fn send_plan_public_tunnel(
    options: SendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
    endpoint: String,
) -> anyhow::Result<SentTransfer> {
    let endpoint = normalize_public_tunnel_url(&endpoint)?;
    let descriptor = descriptor_for_plan(&options, plan);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::PublicTunnel),
    );
    emit_message(&options.events, format!("dialing {}", endpoint));
    let session = connect_authenticated_public_tunnel(
        endpoint,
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

pub async fn send_prebuilt_public_tunnel(
    options: SendOptions,
    archive: impl std::borrow::Borrow<Archive>,
    transfer_id: TransferId,
    endpoint: String,
) -> anyhow::Result<SentTransfer> {
    let archive = archive.borrow();
    let endpoint = normalize_public_tunnel_url(&endpoint)?;
    let descriptor = descriptor_for_archive(&options, archive);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::PublicTunnel),
    );
    emit_message(&options.events, format!("dialing {}", endpoint));
    let session = connect_authenticated_public_tunnel(
        endpoint,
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

pub async fn send_plan_tor_onion(
    options: SendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
    endpoint: String,
    socks_proxy: SocketAddr,
) -> anyhow::Result<SentTransfer> {
    let endpoint = normalize_tor_onion_url(&endpoint)?;
    let descriptor = descriptor_for_plan(&options, plan);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::TorOnion),
    );
    emit_message(
        &options.events,
        format!("dialing {} via SOCKS5 {}", endpoint, socks_proxy),
    );
    let session = connect_authenticated_tor_onion(
        endpoint,
        socks_proxy,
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

pub async fn send_prebuilt_tor_onion(
    options: SendOptions,
    archive: impl std::borrow::Borrow<Archive>,
    transfer_id: TransferId,
    endpoint: String,
    socks_proxy: SocketAddr,
) -> anyhow::Result<SentTransfer> {
    let archive = archive.borrow();
    let endpoint = normalize_tor_onion_url(&endpoint)?;
    let descriptor = descriptor_for_archive(&options, archive);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::TorOnion),
    );
    emit_message(
        &options.events,
        format!("dialing {} via SOCKS5 {}", endpoint, socks_proxy),
    );
    let session = connect_authenticated_tor_onion(
        endpoint,
        socks_proxy,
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

pub async fn send_plan_i2p(
    options: SendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
    endpoint: String,
    sam_addr: SocketAddr,
) -> anyhow::Result<SentTransfer> {
    let endpoint = normalize_i2p_url(&endpoint)?;
    let descriptor = descriptor_for_plan(&options, plan);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::I2p),
    );
    emit_message(
        &options.events,
        format!("dialing {} via I2P SAM {}", endpoint, sam_addr),
    );
    let session = connect_authenticated_i2p(
        endpoint,
        sam_addr,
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

pub async fn send_prebuilt_i2p(
    options: SendOptions,
    archive: impl std::borrow::Borrow<Archive>,
    transfer_id: TransferId,
    endpoint: String,
    sam_addr: SocketAddr,
) -> anyhow::Result<SentTransfer> {
    let archive = archive.borrow();
    let endpoint = normalize_i2p_url(&endpoint)?;
    let descriptor = descriptor_for_archive(&options, archive);
    emit_stage(
        &options.events,
        TransferStage::Connecting(ConnectionRoute::I2p),
    );
    emit_message(
        &options.events,
        format!("dialing {} via I2P SAM {}", endpoint, sam_addr),
    );
    let session = connect_authenticated_i2p(
        endpoint,
        sam_addr,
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

pub(super) async fn open_websocket_session(
    stream: WebSocketStream<BoxedTransportIo>,
    endpoint: String,
    name: Option<&peerline_core::HumanName>,
    code: &peerline_core::HumanCode,
    descriptor: TransferDescriptor,
    route_label: &'static str,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedTunnelSession> {
    open_tunnel_ws_session(
        TunnelWs::Boxed(Box::new(stream)),
        endpoint,
        name,
        code,
        descriptor,
        route_label,
        speculative_plan,
    )
    .await
}

async fn open_tunnel_ws_session(
    mut stream: TunnelWs,
    endpoint: String,
    name: Option<&peerline_core::HumanName>,
    code: &peerline_core::HumanCode,
    descriptor: TransferDescriptor,
    route_label: &'static str,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedTunnelSession> {
    let transcript = direct_transcript_for_route(name, route_label);
    let opaque_client = start_client_login(code.as_str().as_bytes())?;
    let client_handshake = ClientHandshake::start();
    stream
        .send(Message::Binary(
            encode_wire(&WireFrame::ClientIntro {
                version: PROTOCOL_VERSION,
                name: name.cloned(),
                descriptor: descriptor.clone(),
                opaque_request: opaque_client.request.clone(),
                client_hello: client_handshake.hello.clone(),
            })?
            .into(),
        ))
        .await?;

    let speculative_zero_stream =
        speculative_plan.map(|plan| spawn_plan_chunks(plan, 0, None, ChunkSchedule::Network));

    let (resume_offset, resume_blake3, opaque_response, server_hello) =
        match tunnel_ws_read_wire(&mut stream).await? {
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
            _ => anyhow::bail!("unexpected websocket handshake frame"),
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

    Ok(AuthenticatedTunnelSession {
        endpoint,
        stream,
        _transport_control: None,
        opaque_finalization: opaque_finish.finalization,
        client_kem,
        keys,
        resume_offset,
        resume_blake3,
        speculative_zero_stream,
    })
}

impl AuthenticatedTunnelSession {
    pub(super) fn set_transport_control(&mut self, control: tokio::net::TcpStream) {
        self._transport_control = Some(control);
    }

    pub async fn transfer_plan(
        mut self,
        plan: &TransferPlan,
        events: &Option<mpsc::UnboundedSender<PeerlineEvent>>,
        transfer_id: TransferId,
        descriptor: TransferDescriptor,
    ) -> anyhow::Result<SentTransfer> {
        let chunk_stream = if self.resume_offset == 0 {
            self.speculative_zero_stream
                .take()
                .unwrap_or_else(|| spawn_plan_chunks(plan.clone(), 0, None, ChunkSchedule::Network))
        } else {
            drop(self.speculative_zero_stream.take());
            spawn_plan_chunks(
                plan.clone(),
                self.resume_offset,
                self.resume_blake3,
                ChunkSchedule::Network,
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

        let first_segment = chunk_stream
            .segments
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("archive reader stopped early"))??;

        // Batch `ClientFinish + Header + First Chunk` with `feed()` and flush once!
        self.stream
            .feed(Message::Binary(
                encode_wire(&WireFrame::ClientFinish {
                    opaque_finalization: self.opaque_finalization,
                    client_kem: self.client_kem,
                })?
                .into(),
            ))
            .await?;
        self.stream
            .feed(Message::Binary(
                encrypt_secure_wire_payload(
                    &mut aead,
                    &mut sequence,
                    &SecureFrame::Header {
                        compression,
                        reset_resume: init.reset_resume,
                    },
                )?
                .into(),
            ))
            .await?;

        let mut sent_done = false;
        match first_segment {
            StreamSegment::Chunk(first_chunk) => {
                let first_len = first_chunk.len() as u64;
                let wire = encrypt_secure_wire_payload(
                    &mut aead,
                    &mut sequence,
                    &SecureFrame::ArchiveChunk { bytes: first_chunk },
                )?;
                self.stream.feed(Message::Binary(wire.into())).await?;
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
                let wire = encrypt_secure_wire_payload(
                    &mut aead,
                    &mut sequence,
                    &SecureFrame::Done {
                        archive_bytes,
                        archive_blake3,
                    },
                )?;
                self.stream.feed(Message::Binary(wire.into())).await?;
                self.stream.flush().await?;
                progress.report(events, transfer_id, archive_bytes, archive_bytes);
                sent_done = true;
            }
        }

        if !sent_done {
            enum EncryptedWsItem {
                Chunk {
                    payload: Vec<u8>,
                    plain_len: u64,
                },
                Done {
                    payload: Vec<u8>,
                    archive_bytes: u64,
                },
            }

            let mut segments = chunk_stream.segments;
            let (enc_tx, mut enc_rx) =
                mpsc::channel::<anyhow::Result<EncryptedWsItem>>(WS_PIPELINE_DEPTH);
            let encrypt_worker = tokio::spawn(async move {
                while let Some(next) = segments.recv().await {
                    let seg = match next {
                        Ok(s) => s,
                        Err(err) => {
                            let _ = enc_tx.send(Err(err)).await;
                            return;
                        }
                    };
                    match seg {
                        StreamSegment::Chunk(bytes) => {
                            let plain_len = bytes.len() as u64;
                            let frame = SecureFrame::ArchiveChunk { bytes };
                            match encrypt_secure_wire_payload(&mut aead, &mut sequence, &frame) {
                                Ok(payload) => {
                                    if enc_tx
                                        .send(Ok(EncryptedWsItem::Chunk { payload, plain_len }))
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
                            match encrypt_secure_wire_payload(&mut aead, &mut sequence, &frame) {
                                Ok(payload) => {
                                    let _ = enc_tx
                                        .send(Ok(EncryptedWsItem::Done {
                                            payload,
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

            while let Some(first_ready) = enc_rx.recv().await {
                let mut batch_done = false;
                let mut cur = Some(first_ready);
                let mut fed_in_batch = 0usize;
                while let Some(item) = cur.take() {
                    match item? {
                        EncryptedWsItem::Chunk { payload, plain_len } => {
                            self.stream.feed(Message::Binary(payload.into())).await?;
                            bytes_sent += plain_len;
                            let reported_total = match descriptor.archive_bytes {
                                Some(exact) => exact,
                                None => estimated_total.max(bytes_sent.saturating_add(1)),
                            };
                            progress.report(events, transfer_id, bytes_sent, reported_total);
                        }
                        EncryptedWsItem::Done {
                            payload,
                            archive_bytes,
                        } => {
                            self.stream.feed(Message::Binary(payload.into())).await?;
                            progress.report(events, transfer_id, archive_bytes, archive_bytes);
                            sent_done = true;
                            batch_done = true;
                            break;
                        }
                    }
                    fed_in_batch += 1;
                    if fed_in_batch >= 4 {
                        break;
                    }
                    cur = enc_rx.try_recv().ok();
                }
                self.stream.flush().await?;
                if batch_done {
                    break;
                }
            }
            let _ = encrypt_worker.await;
            anyhow::ensure!(sent_done, "archive stream terminated without Done frame");
        }

        match tunnel_ws_read_wire(&mut self.stream).await? {
            WireFrame::Secure(encrypted) => {
                let mut reply_aead = ChunkAead::new(self.keys.recv_key, *b"pl01");
                let response = decrypt_secure(&mut reply_aead, &mut 0, encrypted)?;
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
        let _ = self.stream.close().await;
        emit_stage(events, TransferStage::Complete);

        Ok(SentTransfer {
            endpoint: self.endpoint,
            files: descriptor.files,
            bytes: logical_bytes,
        })
    }
}

async fn receive_ws_stream<S>(
    stream: &mut WebSocketStream<S>,
    peer: String,
    options: RecvOptions,
    route_label: &'static str,
) -> anyhow::Result<crate::direct::ReceivedTransfer>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let intro = match ws_read_wire(stream).await? {
        WireFrame::ClientIntro {
            version,
            name,
            descriptor,
            opaque_request,
            client_hello,
        } if version == PROTOCOL_VERSION => (name, descriptor, opaque_request, client_hello),
        WireFrame::ClientIntro { version, .. } | WireFrame::UnsupportedIntro { version } => {
            let message = crate::protocol::version_mismatch_message(version);
            let _ = ws_write_wire(
                stream,
                &WireFrame::Error {
                    message: message.clone(),
                },
            )
            .await;
            anyhow::bail!(message)
        }
        _ => anyhow::bail!("unexpected public tunnel client handshake frame"),
    };
    let transfer_id = TransferId::random();
    if let Some(name) = intro.0.as_ref()
        && name != &options.name
    {
        let _ = ws_write_wire(
            stream,
            &WireFrame::Error {
                message: "receiver name mismatch".into(),
            },
        )
        .await;
        anyhow::bail!("receiver name mismatch");
    }

    let auth = options.resolved_auth();
    let dest_for_resume = options.destination.clone();
    let desc_for_resume = intro.1.clone();
    let (resume_res, record_res) = tokio::join!(
        tokio::task::spawn_blocking(move || resume::resume_state(
            &dest_for_resume,
            &desc_for_resume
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
    let transcript = direct_transcript_for_route(intro.0.as_ref(), route_label);

    let opaque_server = start_server_login(&record, &intro.2)?;
    let server_handshake = ServerHandshake::start(&intro.3)?;
    ws_write_wire(
        stream,
        &WireFrame::ServerIntro {
            version: PROTOCOL_VERSION,
            resume_offset: resume_state.offset,
            resume_blake3: resume_state.resume_blake3,
            opaque_response: opaque_server.response.clone(),
            server_hello: server_handshake.hello.clone(),
        },
    )
    .await?;

    let finish = match ws_read_wire(stream).await? {
        WireFrame::ClientFinish {
            opaque_finalization,
            client_kem,
        } => (opaque_finalization, client_kem),
        _ => anyhow::bail!("unexpected public tunnel client finish frame"),
    };
    let opaque_key = opaque_server.finish(&finish.0)?;
    let keys = server_handshake.finish(&intro.3, &finish.1, &opaque_key, &transcript)?;
    let mut aead = ChunkAead::new(keys.recv_key, *b"pl01");
    let mut expected_sequence = 0u64;

    let mut negotiated_compression: Option<Compression> = None;
    let mut reset_applied = false;
    let mut progress = crate::progress::Progress::default();
    let estimated_total = intro.1.progress_total_bytes();
    let stream_res: anyhow::Result<(u64, [u8; 32], Compression)> = async {
        loop {
            match ws_read_secure(stream, &mut aead, &mut expected_sequence).await? {
                SecureFrame::Header {
                    compression,
                    reset_resume,
                } => {
                    anyhow::ensure!(negotiated_compression.is_none(), "duplicate secure header");
                    anyhow::ensure!(
                        compression == intro.1.compression,
                        "secure header compression mismatch"
                    );
                    if reset_resume {
                        resume_state.reset_to_zero().await?;
                        reset_applied = true;
                    }
                    negotiated_compression = Some(compression);
                    emit_event(
                        &options.events,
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
                        resume::append_chunk_after_reset(&mut resume_state, &intro.1, &bytes)
                            .await?
                    } else {
                        resume::append_chunk(&mut resume_state, &intro.1, &bytes).await?
                    };
                    let reported_total = match intro.1.archive_bytes {
                        Some(exact) => exact,
                        None => estimated_total.max(bytes_received.saturating_add(1)),
                    };
                    progress.report(&options.events, transfer_id, bytes_received, reported_total);
                }
                SecureFrame::Done {
                    archive_bytes,
                    archive_blake3,
                } => {
                    let comp = negotiated_compression
                        .ok_or_else(|| anyhow::anyhow!("secure stream must start with header"))?;
                    progress.report(&options.events, transfer_id, archive_bytes, archive_bytes);
                    return Ok((archive_bytes, archive_blake3, comp));
                }
                SecureFrame::CompleteAck => anyhow::bail!("unexpected completion ack frame"),
            }
        }
    }
    .await;
    let (final_archive_bytes, final_archive_blake3, compression) = match stream_res {
        Ok(done) => done,
        Err(err) => {
            let _ = resume::flush_partial(&mut resume_state, &intro.1).await;
            return Err(err);
        }
    };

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
    let dest_path = options.destination.clone();
    let overwrite = options.overwrite;
    let peer_label = peer.clone();
    let result = tokio::task::spawn_blocking(move || {
        unpack_archive_from_reader(&dest_path, compression, archive, overwrite).map(|manifest| {
            crate::direct::ReceivedTransfer {
                peer: peer_label,
                files: manifest
                    .entries
                    .iter()
                    .filter(|entry| entry.blake3.is_some())
                    .count(),
                bytes: manifest.total_bytes,
            }
        })
    })
    .await?;

    match result {
        Ok(received) => {
            resume::remove_partial(&mut resume_state)?;
            let mut reply_aead = ChunkAead::new(keys.send_key, *b"pl01");
            ws_write_secure(stream, &mut reply_aead, &mut 0, &SecureFrame::CompleteAck).await?;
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
            let _ = ws_write_wire(stream, &WireFrame::Error { message }).await;
            Err(TransferError::fatal(error).into())
        }
    }
}

async fn tunnel_ws_read_wire(stream: &mut TunnelWs) -> anyhow::Result<WireFrame> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Binary(payload))) => return decode_wire_owned(Vec::from(payload)),
            Some(Ok(Message::Text(_))) => anyhow::bail!("expected binary websocket frame"),
            Some(Ok(Message::Ping(payload))) => {
                stream.send(Message::Pong(payload)).await?;
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) => anyhow::bail!("websocket closed"),
            Some(Ok(Message::Frame(_))) => {}
            Some(Err(error)) => return Err(error.into()),
            None => anyhow::bail!("websocket closed"),
        }
    }
}

async fn ws_write_wire<S>(stream: &mut WebSocketStream<S>, frame: &WireFrame) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let payload = encode_wire(frame)?;
    stream.send(Message::Binary(payload.into())).await?;
    Ok(())
}

async fn ws_read_wire<S>(stream: &mut WebSocketStream<S>) -> anyhow::Result<WireFrame>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match stream.next().await {
            Some(Ok(Message::Binary(payload))) => return decode_wire_owned(Vec::from(payload)),
            Some(Ok(Message::Text(_))) => anyhow::bail!("expected binary websocket frame"),
            Some(Ok(Message::Ping(payload))) => {
                stream.send(Message::Pong(payload)).await?;
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) => anyhow::bail!("websocket closed"),
            Some(Ok(Message::Frame(_))) => {}
            Some(Err(error)) => return Err(error.into()),
            None => anyhow::bail!("websocket closed"),
        }
    }
}

async fn ws_write_secure<S>(
    stream: &mut WebSocketStream<S>,
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let payload = encrypt_secure_wire_payload(aead, sequence, frame)?;
    stream.send(Message::Binary(payload.into())).await?;
    Ok(())
}

async fn ws_read_secure<S>(
    stream: &mut WebSocketStream<S>,
    aead: &mut ChunkAead,
    expected_sequence: &mut u64,
) -> anyhow::Result<SecureFrame>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let encrypted = match ws_read_wire(stream).await? {
        WireFrame::Secure(encrypted) => encrypted,
        WireFrame::Error { message } => anyhow::bail!("{message}"),
        _ => anyhow::bail!("expected secure frame"),
    };
    decrypt_secure(aead, expected_sequence, encrypted)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn websocket_rejects_unknown_version_before_parsing_body_or_creating_state() {
        use tokio_tungstenite::tungstenite::protocol::Role;
        for version in [3u16, 4, u16::MAX] {
            let temp = tempfile::tempdir().unwrap();
            let destination = temp.path().join("received");
            let (client, server) = tokio::io::duplex(8192);
            let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
            let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
            let mut payload = vec![0];
            payload.extend(postcard::to_allocvec(&version).unwrap());
            payload.extend([0xff; 8]);
            client.send(Message::Binary(payload.into())).await.unwrap();
            let error = receive_ws_stream(
                &mut server,
                "test".into(),
                RecvOptions {
                    destination: destination.clone(),
                    ..Default::default()
                },
                PUBLIC_TUNNEL_ROUTE_LABEL,
            )
            .await
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("version {version}; expected 5"))
            );
            assert!(
                matches!(ws_read_wire(&mut client).await.unwrap(), WireFrame::Error { message }
                if message.contains("upgrade"))
            );
            assert!(!destination.exists());
        }
    }

    #[test]
    fn normalizes_public_tunnel_urls_to_websocket_schemes() {
        assert_eq!(
            normalize_public_tunnel_url("http://example.com:8080/bridge?x=1").unwrap(),
            "ws://example.com:8080/bridge?x=1"
        );
        assert_eq!(
            normalize_public_tunnel_url("https://example.com/path").unwrap(),
            "wss://example.com/path"
        );
        assert_eq!(
            normalize_public_tunnel_url("ws://example.com/socket").unwrap(),
            "ws://example.com/socket"
        );
    }

    #[test]
    fn rejects_loopback_public_tunnel_urls() {
        assert!(normalize_public_tunnel_url("https://127.0.0.1:8080").is_err());
        assert!(normalize_public_tunnel_url("ws://localhost:8080").is_err());
    }

    #[test]
    fn normalizes_tor_onion_urls_to_websocket_schemes() {
        assert_eq!(
            normalize_tor_onion_url("abcdefghijklmnopqrstuvwxyzabcdefghijklmnop.onion").unwrap(),
            "ws://abcdefghijklmnopqrstuvwxyzabcdefghijklmnop.onion/"
        );
        assert_eq!(
            normalize_tor_onion_url("http://abcdefghijklmnopqrstuvwxyzabcdefghijklmnop.onion/x")
                .unwrap(),
            "ws://abcdefghijklmnopqrstuvwxyzabcdefghijklmnop.onion/x"
        );
    }

    #[test]
    fn rejects_non_onion_tor_urls() {
        assert!(normalize_tor_onion_url("https://example.com").is_err());
        assert!(normalize_tor_onion_url("ws://127.0.0.1:8080").is_err());
        assert!(
            normalize_tor_onion_url("wss://abcdefghijklmnopqrstuvwxyzabcdefghijklmnop.onion")
                .is_err()
        );
    }
}
