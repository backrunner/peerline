use super::{
    LIBP2P_STREAM_ROUTE_LABEL, Libp2pSendOptions, behaviour::build_sender_swarm,
    stream_behaviour::Libp2pStreamIo,
};
use crate::{
    archive_io::ChunkSchedule,
    direct::{
        AuthenticatedStreamSession, SendOptions, SentTransfer, descriptor_for_archive,
        descriptor_for_plan, open_authenticated_stream_session,
    },
    protocol::libp2p_transcript,
};
use futures::StreamExt;
use peerline_core::{
    ConnectionRoute, PeerlineEvent, TransferDescriptor, TransferId, TransferStage,
};
use peerline_transfer::{Archive, TransferPlan};
use std::time::Duration;
use tokio::time;

const LIBP2P_STREAM_OPEN_TIMEOUT: Duration = Duration::from_secs(30);

fn emit_event(
    events: &Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
    event: PeerlineEvent,
) {
    if let Some(sender) = events {
        let _ = sender.send(event);
    }
}

fn emit_stage(
    events: &Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
    stage: TransferStage,
) {
    emit_event(events, PeerlineEvent::StageChanged(stage));
}

fn emit_message(
    events: &Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
    message: impl Into<String>,
) {
    emit_event(events, PeerlineEvent::Message(message.into()));
}

fn route_label(route: &ConnectionRoute) -> &'static str {
    match route {
        ConnectionRoute::LanDirect => "lan-direct",
        ConnectionRoute::PublicDirect => "public-direct",
        ConnectionRoute::PublicTunnel => "public-tunnel",
        ConnectionRoute::TorOnion => "tor-onion",
        ConnectionRoute::I2p => "i2p",
        ConnectionRoute::Libp2pQuic => "libp2p-quic",
        ConnectionRoute::Libp2pDcutr => "libp2p-dcutr",
        ConnectionRoute::Libp2pRelay => "libp2p-relay",
        ConnectionRoute::WebRtcDirect => "webrtc-direct",
        ConnectionRoute::WebRtcTurn => "webrtc-turn",
        ConnectionRoute::Ble => "ble",
    }
}

struct DriverGuard(Option<tokio::task::JoinHandle<()>>);

impl Drop for DriverGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub async fn connect_authenticated_libp2p(
    options: &Libp2pSendOptions,
    descriptor: TransferDescriptor,
    speculative_plan: Option<TransferPlan>,
) -> anyhow::Result<AuthenticatedStreamSession<Libp2pStreamIo>> {
    let needs_webrtc = options.addresses.iter().any(|addr| {
        addr.iter()
            .any(|p| matches!(p, libp2p::multiaddr::Protocol::WebRTCDirect))
    });
    let mut swarm = build_sender_swarm(
        false,
        options.enable_upnp,
        needs_webrtc,
        &options.webrtc_ice_servers,
    )
    .await?;

    let stream_rx = swarm
        .behaviour_mut()
        .transfer_stream
        .open_stream(options.peer_id, options.addresses.clone());

    let mut driver = DriverGuard(Some(tokio::spawn(async move {
        loop {
            let _ = swarm.select_next_some().await;
        }
    })));

    let route_name = route_label(&options.route);
    let endpoint_label = format!("{} via {}", options.peer_id, route_name);
    let lookup_key =
        peerline_core::NameCode::new(options.name.clone(), options.code.clone()).lookup_key();
    let transcript = libp2p_transcript(
        &options.name,
        &lookup_key,
        &options.peer_id.to_string(),
        LIBP2P_STREAM_ROUTE_LABEL,
    );

    match time::timeout(LIBP2P_STREAM_OPEN_TIMEOUT, async {
        let (raw_stream, lease) = stream_rx
            .await
            .map_err(|_| anyhow::anyhow!("libp2p stream dial cancelled"))?
            .map_err(|err| anyhow::anyhow!("libp2p stream dial failed: {err}"))?;
        let io = Libp2pStreamIo::new(raw_stream, lease, driver.0.take());
        open_authenticated_stream_session(
            io,
            endpoint_label,
            Some(&options.name),
            &options.code,
            descriptor,
            transcript,
            speculative_plan,
            ChunkSchedule::Network,
        )
        .await
    })
    .await
    {
        Ok(res) => res,
        Err(_) => anyhow::bail!(
            "timed out opening libp2p stream to {} after {} seconds",
            options.peer_id,
            LIBP2P_STREAM_OPEN_TIMEOUT.as_secs()
        ),
    }
}

pub(crate) async fn send_libp2p(options: Libp2pSendOptions) -> anyhow::Result<SentTransfer> {
    emit_message(&options.events, "scanning selected paths");
    let paths = options.paths.clone();
    let compression = options.compression;
    let plan =
        tokio::task::spawn_blocking(move || TransferPlan::prepare(&paths, compression)).await??;
    let transfer_id = TransferId::random();
    send_plan_libp2p(options, &plan, transfer_id).await
}

pub(crate) async fn send_plan_libp2p(
    options: Libp2pSendOptions,
    plan: &TransferPlan,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let descriptor = descriptor_for_plan(
        &SendOptions {
            endpoint: "127.0.0.1:0".parse().expect("static endpoint"),
            name: Some(options.name.clone()),
            code: options.code.clone(),
            source_id: options.source_id,
            paths: Vec::new(),
            compression: options.compression,
            events: options.events.clone(),
        },
        plan,
    );
    emit_stage(
        &options.events,
        TransferStage::Connecting(options.route.clone()),
    );
    emit_message(
        &options.events,
        format!(
            "dialing {} via {}",
            options.peer_id,
            route_label(&options.route)
        ),
    );
    let session =
        connect_authenticated_libp2p(&options, descriptor.clone(), Some(plan.clone())).await?;
    session
        .transfer_plan(plan, &options.events, transfer_id, descriptor)
        .await
}

pub(crate) async fn send_prebuilt_libp2p(
    options: Libp2pSendOptions,
    archive: &Archive,
    transfer_id: TransferId,
) -> anyhow::Result<SentTransfer> {
    let descriptor = descriptor_for_archive(
        &SendOptions {
            endpoint: "127.0.0.1:0".parse().expect("static endpoint"),
            name: Some(options.name.clone()),
            code: options.code.clone(),
            source_id: options.source_id,
            paths: Vec::new(),
            compression: options.compression,
            events: options.events.clone(),
        },
        archive,
    );
    emit_stage(
        &options.events,
        TransferStage::Connecting(options.route.clone()),
    );
    emit_message(
        &options.events,
        format!(
            "dialing {} via {}",
            options.peer_id,
            route_label(&options.route)
        ),
    );
    let session = connect_authenticated_libp2p(&options, descriptor.clone(), None).await?;
    session
        .transfer_archive(archive, &options.events, transfer_id, descriptor)
        .await
}
