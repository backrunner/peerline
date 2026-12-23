use super::{
    DynamicRecvEndpoints, LIBP2P_STREAM_ROUTE_LABEL, Libp2pRecvOptions,
    behaviour::{
        TransferBehaviour, TransferBehaviourEvent, apply_bootstrap, build_receiver_swarm,
        maybe_enable_relay_listeners,
    },
    descriptor::publish_receiver_descriptor,
    stream_behaviour::{Libp2pStreamIo, StreamBehaviourEvent},
};
use crate::{
    direct::{ReceivedTransfer, RecvAuth, RecvOptions, receive_stream_with_transcript_builder},
    discovery::{descriptor_record_key, provider_record_key, rendezvous_protocol},
    pkarr,
    protocol::{PROTOCOL_VERSION, WireFrame, libp2p_transcript, version_mismatch_message},
    rendezvous as http_rendezvous,
};
use futures::{StreamExt, stream::FuturesUnordered};
use libp2p::{
    PeerId, Swarm, identify, kad, mdns, relay, rendezvous as libp2p_rendezvous,
    request_response::{Event as RequestResponseEvent, Message as RequestResponseMessage},
    swarm::SwarmEvent,
};
use peerline_core::{ConnectionRoute, LookupKey, PeerlineEvent, TransferStage};
use std::{future, net::SocketAddr, time::Duration};
use tokio::{sync::watch, task::JoinHandle, time};

const INITIAL_LISTEN_DRAIN_TIMEOUT: Duration = Duration::from_millis(25);

/// Persistent libp2p receiver that keeps its Swarm, port-mapping lease, prewarmed OPAQUE
/// credentials, pkarr publisher, and HTTP rendezvous registration alive across transfers.
pub struct Libp2pReceiver {
    options: Libp2pRecvOptions,
    auth: RecvAuth,
    swarm: Swarm<TransferBehaviour>,
    lookup_key: LookupKey,
    record_key: kad::RecordKey,
    provider_key: kad::RecordKey,
    libp2p_rendezvous_namespace: libp2p_rendezvous::Namespace,
    pkarr_publisher: Option<pkarr::PublishWorker>,
    rendezvous_registration: http_rendezvous::RendezvousRegistrationGuard,
    _direct_mapping: Option<crate::direct::DirectPortMapping>,
    direct_mapping_rx: Option<watch::Receiver<Vec<SocketAddr>>>,
    mapped_direct_endpoints: Vec<SocketAddr>,
    dynamic_endpoints_rx: Option<watch::Receiver<DynamicRecvEndpoints>>,
    current_dynamic_endpoints: Option<DynamicRecvEndpoints>,
    descriptor_interval: time::Interval,
    active_streams: FuturesUnordered<JoinHandle<(PeerId, anyhow::Result<ReceivedTransfer>)>>,
}

impl Libp2pReceiver {
    pub async fn bind(
        options: Libp2pRecvOptions,
        mut dynamic_endpoints_rx: Option<watch::Receiver<DynamicRecvEndpoints>>,
    ) -> anyhow::Result<Self> {
        emit_event(
            &options.events,
            PeerlineEvent::StageChanged(TransferStage::Discovering),
        );
        let auth = match &options.auth {
            Some(existing) if existing.matches(&options.name, &options.code) => existing.clone(),
            _ => RecvAuth::prewarm(options.name.clone(), options.code.clone()),
        };

        let mut swarm = build_receiver_swarm(
            options.discovery.enable_mdns,
            options.discovery.enable_upnp,
            &options.discovery.webrtc_ice_servers,
        )
        .await?;
        let lookup_key =
            peerline_core::NameCode::new(options.name.clone(), options.code.clone()).lookup_key();
        let record_key = descriptor_record_key(&lookup_key);
        let provider_key = provider_record_key(&lookup_key);
        let libp2p_rendezvous_namespace = rendezvous_protocol::receiver_namespace(&lookup_key)?;
        let pkarr_publisher =
            match pkarr::PublishWorker::new(&lookup_key, options.discovery.lookup_timeout) {
                Ok(publisher) => Some(publisher),
                Err(error) => {
                    tracing::warn!(%error, "pkarr publisher unavailable");
                    None
                }
            };

        let mut expected_listeners = 1usize;
        swarm.listen_on("/ip4/0.0.0.0/tcp/0".parse()?)?;
        if options.discovery.enable_quic {
            swarm.listen_on("/ip4/0.0.0.0/udp/0/quic-v1".parse()?)?;
            expected_listeners += 1;
        }
        if swarm
            .listen_on("/ip4/0.0.0.0/udp/0/webrtc-direct".parse()?)
            .is_ok()
        {
            expected_listeners += 1;
        }

        // Briefly drain local `NewListenAddr` events (< 2ms on local sockets) so the very first
        // Rendezvous POST and pkarr DHT announcement carry full TCP/QUIC/WebRTC endpoints.
        drain_initial_listen_addrs(&mut swarm, expected_listeners).await;

        apply_bootstrap(&mut swarm, &options.discovery);
        maybe_enable_relay_listeners(&mut swarm, &options.discovery);
        rendezvous_protocol::dial_configured_rendezvous(
            &mut swarm,
            &options.discovery.libp2p_rendezvous_peers,
        );

        let connecting_route = if options.discovery.enable_quic {
            ConnectionRoute::Libp2pQuic
        } else {
            ConnectionRoute::Libp2pDcutr
        };
        emit_event(
            &options.events,
            PeerlineEvent::StageChanged(TransferStage::Connecting(connecting_route)),
        );
        emit_event(
            &options.events,
            PeerlineEvent::Message(
                "listening on direct TCP, libp2p TCP/QUIC/WebRTC, public tunnel publishing, and relay fallback".into(),
            ),
        );

        let descriptor_publish_interval = Duration::from_secs(10);
        let descriptor_interval = time::interval_at(
            time::Instant::now() + descriptor_publish_interval,
            descriptor_publish_interval,
        );
        let direct_mapping = options.discovery.port_mapping_enabled().then(|| {
            crate::direct::spawn_direct_port_mapping(
                options.direct_bind,
                crate::direct::DirectPortMappingConfig {
                    enable_upnp: options.discovery.enable_upnp,
                    enable_natpmp_pcp: options.discovery.enable_natpmp_pcp,
                },
            )
        });
        let direct_mapping_rx = direct_mapping
            .as_ref()
            .map(crate::direct::DirectPortMapping::subscribe);
        let mapped_direct_endpoints = direct_mapping
            .as_ref()
            .map(crate::direct::DirectPortMapping::endpoints)
            .unwrap_or_default();
        let current_dynamic_endpoints = dynamic_endpoints_rx
            .as_mut()
            .map(|rx| rx.borrow_and_update().clone());

        let descriptor = publish_receiver_descriptor(
            &mut swarm,
            record_key.clone(),
            provider_key.clone(),
            &options,
            current_dynamic_endpoints.as_ref(),
            &mapped_direct_endpoints,
        )?;
        let rendezvous_registration = http_rendezvous::RendezvousRegistrationGuard::new(
            options.name.clone(),
            options.code.clone(),
            descriptor.clone(),
            options.discovery.rendezvous.clone(),
        );
        register_receiver_libp2p_rendezvous(
            &mut swarm,
            &libp2p_rendezvous_namespace,
            &options.discovery,
        );
        publish_pkarr_receiver_descriptor(
            pkarr_publisher.as_ref().map(|publisher| (publisher, true)),
            &descriptor,
        );

        Ok(Self {
            options,
            auth,
            swarm,
            lookup_key,
            record_key,
            provider_key,
            libp2p_rendezvous_namespace,
            pkarr_publisher,
            rendezvous_registration,
            _direct_mapping: direct_mapping,
            direct_mapping_rx,
            mapped_direct_endpoints,
            dynamic_endpoints_rx,
            current_dynamic_endpoints,
            descriptor_interval,
            active_streams: FuturesUnordered::new(),
        })
    }

    pub async fn recv_next(&mut self) -> anyhow::Result<ReceivedTransfer> {
        loop {
            tokio::select! {
                Some(joined) = self.active_streams.next(), if !self.active_streams.is_empty() => {
                    if let Ok((peer, result)) = joined {
                        match result {
                            Ok(done) => return Ok(done),
                            Err(error) => {
                                tracing::warn!(%error, %peer, "libp2p stream transfer failed; waiting for another connection");
                                emit_event(
                                    &self.options.events,
                                    PeerlineEvent::StageChanged(TransferStage::Failed(error.to_string())),
                                );
                                emit_event(
                                    &self.options.events,
                                    PeerlineEvent::Message(format!("{peer}: {error}")),
                                );
                            }
                        }
                    }
                }
                _ = self.descriptor_interval.tick() => {
                    self.republish(true);
                }
                endpoints = wait_for_direct_mapping_change(&mut self.direct_mapping_rx) => {
                    if let Some(endpoints) = endpoints {
                        self.mapped_direct_endpoints = endpoints;
                        self.republish(false);
                    }
                }
                dyn_ep = wait_for_dynamic_endpoints_change(&mut self.dynamic_endpoints_rx) => {
                    if let Some(dyn_ep) = dyn_ep {
                        self.current_dynamic_endpoints = Some(dyn_ep);
                        self.republish(false);
                    }
                }
                event = self.swarm.select_next_some() => {
                    self.handle_swarm_event(event);
                }
            }
        }
    }

    pub async fn shutdown(mut self) {
        self.rendezvous_registration.unregister().await;
        unregister_receiver_libp2p_rendezvous(
            &mut self.swarm,
            &self.libp2p_rendezvous_namespace,
            &self.options.discovery,
        );
    }

    fn republish(&mut self, force_pkarr: bool) {
        republish_receiver_descriptor(
            &mut self.swarm,
            self.record_key.clone(),
            self.provider_key.clone(),
            &self.options,
            self.current_dynamic_endpoints.as_ref(),
            &self.mapped_direct_endpoints,
            &self.rendezvous_registration,
            self.pkarr_publisher
                .as_ref()
                .map(|publisher| (publisher, force_pkarr)),
        );
    }

    fn handle_swarm_event(&mut self, event: SwarmEvent<TransferBehaviourEvent>) {
        match event {
            SwarmEvent::ConnectionEstablished { peer_id, .. }
                if self
                    .options
                    .discovery
                    .libp2p_rendezvous_peers
                    .iter()
                    .any(|peer| peer.peer_id == peer_id) =>
            {
                register_receiver_libp2p_rendezvous(
                    &mut self.swarm,
                    &self.libp2p_rendezvous_namespace,
                    &self.options.discovery,
                );
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::TransferStream(
                StreamBehaviourEvent::InboundStream {
                    peer,
                    stream,
                    lease,
                },
            )) => {
                let io = Libp2pStreamIo::new(stream, lease, None);
                let recv_opts = RecvOptions {
                    name: self.options.name.clone(),
                    code: self.options.code.clone(),
                    bind: self.options.direct_bind,
                    destination: self.options.destination.clone(),
                    overwrite: self.options.overwrite,
                    events: self.options.events.clone(),
                    auth: Some(self.auth.clone()),
                };
                let storage = self.options.destination.clone();
                let default_name = self.options.name.clone();
                let lookup_key = self.lookup_key.clone();
                let receiver_peer_id = self.swarm.local_peer_id().to_string();
                self.active_streams.push(tokio::spawn(async move {
                    let outcome = receive_stream_with_transcript_builder(
                        io,
                        peer.to_string(),
                        &recv_opts,
                        &storage,
                        move |negotiated_name| {
                            let name = negotiated_name.unwrap_or(&default_name);
                            libp2p_transcript(
                                name,
                                &lookup_key,
                                &receiver_peer_id,
                                LIBP2P_STREAM_ROUTE_LABEL,
                            )
                        },
                    )
                    .await;
                    (peer, outcome)
                }));
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Transfer(event)) => {
                handle_legacy_transfer_event(&mut self.swarm, event, &self.options);
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Identify(
                identify::Event::Received { peer_id, info, .. },
            )) => {
                for addr in info.listen_addrs {
                    self.swarm.behaviour_mut().kad.add_address(&peer_id, addr);
                }
                self.republish(false);
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Mdns(mdns::Event::Discovered(peers))) => {
                for (peer, addr) in peers {
                    self.swarm.behaviour_mut().kad.add_address(&peer, addr);
                }
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Relay(event)) => {
                if matches!(
                    event,
                    relay::client::Event::ReservationReqAccepted { .. }
                        | relay::client::Event::OutboundCircuitEstablished { .. }
                        | relay::client::Event::InboundCircuitEstablished { .. }
                ) {
                    self.republish(false);
                }
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Rendezvous(event)) => {
                log_libp2p_rendezvous_event(&event);
            }
            SwarmEvent::Behaviour(TransferBehaviourEvent::Kad(
                kad::Event::OutboundQueryProgressed { result, .. },
            )) => {
                log_dht_publish_result(&result);
            }
            SwarmEvent::NewListenAddr { .. }
            | SwarmEvent::ConnectionEstablished { .. }
            | SwarmEvent::ExternalAddrConfirmed { .. }
            | SwarmEvent::ExternalAddrExpired { .. }
            | SwarmEvent::NewExternalAddrCandidate { .. } => {
                self.republish(false);
                register_receiver_libp2p_rendezvous(
                    &mut self.swarm,
                    &self.libp2p_rendezvous_namespace,
                    &self.options.discovery,
                );
            }
            _ => {}
        }
    }
}

impl Drop for Libp2pReceiver {
    fn drop(&mut self) {
        for task in self.active_streams.iter() {
            task.abort();
        }
    }
}

pub(crate) async fn recv_libp2p(options: Libp2pRecvOptions) -> anyhow::Result<ReceivedTransfer> {
    let mut receiver = Libp2pReceiver::bind(options, None).await?;
    let result = receiver.recv_next().await;
    // Allow final stream frames to flush over underlying muxer before tearing down one-shot swarms.
    time::sleep(Duration::from_millis(25)).await;
    receiver.shutdown().await;
    result
}

async fn drain_initial_listen_addrs(
    swarm: &mut Swarm<TransferBehaviour>,
    expected_listeners: usize,
) {
    let deadline = time::Instant::now() + INITIAL_LISTEN_DRAIN_TIMEOUT;
    let mut seen = 0usize;
    while seen < expected_listeners {
        let Ok(event) = time::timeout_at(deadline, swarm.select_next_some()).await else {
            break;
        };
        if matches!(event, SwarmEvent::NewListenAddr { .. }) {
            seen += 1;
        }
    }
}

/// Keep `/peerline/transfer/1` responsive with explicit version-mismatch errors for legacy peers.
fn handle_legacy_transfer_event(
    swarm: &mut Swarm<TransferBehaviour>,
    event: RequestResponseEvent<WireFrame, WireFrame>,
    options: &Libp2pRecvOptions,
) {
    if let RequestResponseEvent::Message {
        message: RequestResponseMessage::Request {
            request, channel, ..
        },
        ..
    } = event
    {
        let reply = match request {
            WireFrame::ClientIntro { version, .. } | WireFrame::UnsupportedIntro { version }
                if version != PROTOCOL_VERSION =>
            {
                WireFrame::Error {
                    message: version_mismatch_message(version),
                }
            }
            WireFrame::ClientIntro { name, .. }
                if name.as_ref().is_some_and(|n| n != &options.name) =>
            {
                WireFrame::Error {
                    message: "receiver name mismatch".into(),
                }
            }
            _ => WireFrame::Error {
                message: format!(
                    "legacy libp2p request-response protocol is superseded by protocol version {PROTOCOL_VERSION}; upgrade the sender"
                ),
            },
        };
        let _ = swarm.behaviour_mut().transfer.send_response(channel, reply);
    }
}

#[allow(clippy::too_many_arguments)]
fn republish_receiver_descriptor(
    swarm: &mut Swarm<TransferBehaviour>,
    record_key: kad::RecordKey,
    provider_key: kad::RecordKey,
    options: &Libp2pRecvOptions,
    dynamic_endpoints: Option<&DynamicRecvEndpoints>,
    extra_direct_endpoints: &[SocketAddr],
    rendezvous_registration: &http_rendezvous::RendezvousRegistrationGuard,
    pkarr_publish: Option<(&pkarr::PublishWorker, bool)>,
) {
    if let Ok(descriptor) = publish_receiver_descriptor(
        swarm,
        record_key,
        provider_key,
        options,
        dynamic_endpoints,
        extra_direct_endpoints,
    ) {
        rendezvous_registration.update_descriptor(descriptor.clone());
        publish_pkarr_receiver_descriptor(pkarr_publish, &descriptor);
    }
}

fn publish_pkarr_receiver_descriptor(
    publisher: Option<(&pkarr::PublishWorker, bool)>,
    descriptor: &peerline_rendezvous_model::PeerDescriptor,
) {
    let Some((publisher, force)) = publisher else {
        return;
    };
    publisher.publish_descriptor(descriptor, force);
}

fn register_receiver_libp2p_rendezvous(
    swarm: &mut Swarm<TransferBehaviour>,
    namespace: &libp2p_rendezvous::Namespace,
    discovery: &crate::discovery::DiscoveryConfig,
) {
    if discovery.libp2p_rendezvous_peers.is_empty() {
        return;
    }
    rendezvous_protocol::refresh_external_addresses_for_rendezvous(
        swarm,
        discovery.allow_loopback_endpoints,
    );
    for peer in &discovery.libp2p_rendezvous_peers {
        match swarm
            .behaviour_mut()
            .rendezvous
            .register(namespace.clone(), peer.peer_id, None)
        {
            Ok(()) => {
                tracing::debug!(peer = %peer.peer_id, namespace = %namespace, "libp2p rendezvous registration requested");
            }
            Err(libp2p_rendezvous::client::RegisterError::NoExternalAddresses) => {
                tracing::debug!(peer = %peer.peer_id, "libp2p rendezvous registration waiting for external addresses");
            }
            Err(error) => {
                tracing::warn!(peer = %peer.peer_id, %error, "libp2p rendezvous registration failed to start");
            }
        }
    }
}

fn unregister_receiver_libp2p_rendezvous(
    swarm: &mut Swarm<TransferBehaviour>,
    namespace: &libp2p_rendezvous::Namespace,
    discovery: &crate::discovery::DiscoveryConfig,
) {
    for peer in &discovery.libp2p_rendezvous_peers {
        swarm
            .behaviour_mut()
            .rendezvous
            .unregister(namespace.clone(), peer.peer_id);
    }
}

fn log_libp2p_rendezvous_event(event: &libp2p_rendezvous::client::Event) {
    match event {
        libp2p_rendezvous::client::Event::Registered {
            rendezvous_node,
            ttl,
            namespace,
        } => {
            tracing::debug!(
                peer = %rendezvous_node,
                ttl,
                namespace = %namespace,
                "libp2p rendezvous registration accepted"
            );
        }
        libp2p_rendezvous::client::Event::RegisterFailed {
            rendezvous_node,
            error,
            namespace,
        } => {
            tracing::warn!(
                peer = %rendezvous_node,
                ?error,
                namespace = %namespace,
                "libp2p rendezvous registration rejected"
            );
        }
        libp2p_rendezvous::client::Event::Discovered { .. }
        | libp2p_rendezvous::client::Event::DiscoverFailed { .. }
        | libp2p_rendezvous::client::Event::Expired { .. } => {}
    }
}

async fn wait_for_direct_mapping_change(
    receiver: &mut Option<watch::Receiver<Vec<SocketAddr>>>,
) -> Option<Vec<SocketAddr>> {
    let Some(receiver) = receiver.as_mut() else {
        future::pending::<()>().await;
        return None;
    };
    receiver.changed().await.ok()?;
    Some(receiver.borrow().clone())
}

async fn wait_for_dynamic_endpoints_change(
    receiver: &mut Option<watch::Receiver<DynamicRecvEndpoints>>,
) -> Option<DynamicRecvEndpoints> {
    let Some(receiver) = receiver.as_mut() else {
        future::pending::<()>().await;
        return None;
    };
    receiver.changed().await.ok()?;
    Some(receiver.borrow_and_update().clone())
}

fn log_dht_publish_result(result: &kad::QueryResult) {
    match result {
        kad::QueryResult::PutRecord(Ok(ok)) => {
            tracing::debug!(key = ?ok.key, "DHT descriptor published");
        }
        kad::QueryResult::PutRecord(Err(kad::PutRecordError::QuorumFailed {
            success,
            quorum,
            ..
        })) if success.is_empty() => {
            tracing::debug!(
                stored = success.len(),
                needed = %quorum,
                "DHT descriptor publish waiting for peers"
            );
        }
        kad::QueryResult::PutRecord(Err(error)) => {
            tracing::warn!(%error, "DHT descriptor publish failed");
        }
        kad::QueryResult::StartProviding(Ok(ok)) => {
            tracing::debug!(key = ?ok.key, "DHT provider record published");
        }
        kad::QueryResult::StartProviding(Err(error)) => {
            tracing::warn!(%error, "DHT provider record publish failed");
        }
        kad::QueryResult::Bootstrap(Ok(ok)) => {
            tracing::debug!(peer = %ok.peer, remaining = ok.num_remaining, "DHT bootstrap progressed");
        }
        kad::QueryResult::Bootstrap(Err(error)) => {
            tracing::debug!(%error, "DHT bootstrap failed");
        }
        _ => {}
    }
}

fn emit_event(
    events: &Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
    event: PeerlineEvent,
) {
    if let Some(sender) = events {
        let _ = sender.send(event);
    }
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[tokio::test]
    async fn incompatible_libp2p_peer_gets_error_without_creating_a_session() {
        let temp = tempfile::tempdir().unwrap();
        let options = Libp2pRecvOptions {
            name: peerline_core::HumanName::generate(),
            code: peerline_core::HumanCode::generate(),
            direct_bind: "127.0.0.1:0".parse().unwrap(),
            destination: temp.path().join("received"),
            overwrite: false,
            discovery: crate::discovery::DiscoveryConfig::default(),
            public_tunnel_endpoints: vec![],
            tor_onion_endpoints: vec![],
            i2p_endpoints: vec![],
            events: None,
            auth: None,
        };
        let mut server = build_receiver_swarm(false, false, &[]).await.unwrap();
        let mut client = super::super::behaviour::build_sender_swarm(false, false, false, &[])
            .await
            .unwrap();
        server
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let address = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
                break address;
            }
        };
        let server_id = *server.local_peer_id();
        for version in [3, 4, u16::MAX] {
            let request = WireFrame::ClientIntro {
                version,
                name: None,
                descriptor: peerline_core::TransferDescriptor {
                    source_id: peerline_core::NodeId::random(),
                    resource_id: peerline_core::ResourceId::from_bytes([0; 32]),
                    archive_bytes: Some(0),
                    raw_archive_bytes: 0,
                    logical_bytes: 0,
                    files: 0,
                    compression: peerline_core::Compression::None,
                },
                opaque_request: vec![], // Authentication must never be attempted.
                client_hello: peerline_crypto::ClientHandshake::start().hello,
            };
            client.behaviour_mut().transfer.send_request_with_addresses(
                &server_id,
                request,
                vec![address.clone()],
            );
            time::timeout(Duration::from_secs(10), async {
                loop {
                    tokio::select! {
                        event = server.select_next_some() => {
                            if let SwarmEvent::Behaviour(TransferBehaviourEvent::Transfer(event)) = event {
                                handle_legacy_transfer_event(&mut server, event, &options);
                            }
                        }
                        event = client.select_next_some() => {
                            if let SwarmEvent::Behaviour(TransferBehaviourEvent::Transfer(
                                RequestResponseEvent::Message {
                                    message: RequestResponseMessage::Response { response, .. },
                                    ..
                                }
                            )) = event {
                                assert!(matches!(
                                    response,
                                    WireFrame::Error { message }
                                    if message.contains(&format!("version {version}; expected 5"))
                                        && message.contains("upgrade")
                                ));
                                break;
                            }
                        }
                    }
                }
            })
            .await
            .unwrap();
            assert!(!options.destination.exists());
        }
    }
}
