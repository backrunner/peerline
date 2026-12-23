use super::{Libp2pRecvOptions, Libp2pSendOptions, recv_libp2p, send_libp2p};
use crate::discovery::{DiscoveryConfig, Libp2pRendezvousPeer, RouteKind};
use crate::rendezvous::RendezvousConfig;
use futures::StreamExt;
use libp2p::{
    SwarmBuilder, identify,
    multiaddr::Protocol,
    noise, ping, rendezvous,
    swarm::{NetworkBehaviour, SwarmEvent},
    tcp, yamux,
};
use peerline_core::{Compression, HumanCode, HumanName, NodeId, PeerlineEvent};
use peerline_transfer::create_archive;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::time;

fn test_identity() -> (HumanName, HumanCode) {
    (HumanName::generate(), HumanCode::generate())
}

async fn spawn_bootstrap_peer() -> (String, tokio::task::JoinHandle<()>) {
    let mut swarm = super::behaviour::build_receiver_swarm(false, false, &[])
        .await
        .unwrap();
    swarm
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();

    let listen_addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
            break address;
        }
    };

    let peer_id = *swarm.local_peer_id();
    let bootstrap_addr = listen_addr.with(Protocol::P2p(peer_id)).to_string();
    let handle = tokio::spawn(async move {
        let mut swarm = swarm;
        loop {
            let _ = swarm.select_next_some().await;
        }
    });

    (bootstrap_addr, handle)
}

// Scope the Rust 1.100 workaround to generated behaviour code.
// https://github.com/libp2p/rust-libp2p/issues/6600
#[allow(unreachable_code)]
mod derived {
    use super::*;

    #[derive(NetworkBehaviour)]
    pub(super) struct RendezvousServerBehaviour {
        pub(super) rendezvous: rendezvous::server::Behaviour,
        pub(super) identify: identify::Behaviour,
        pub(super) ping: ping::Behaviour,
    }
}

use derived::RendezvousServerBehaviour;

async fn spawn_rendezvous_peer() -> (Libp2pRendezvousPeer, tokio::task::JoinHandle<()>) {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|key| {
            Ok(RendezvousServerBehaviour {
                rendezvous: rendezvous::server::Behaviour::new(
                    rendezvous::server::Config::default(),
                ),
                identify: identify::Behaviour::new(identify::Config::new(
                    "/peerline-rendezvous-test/0.1.0".into(),
                    key.public(),
                )),
                ping: ping::Behaviour::default(),
            })
        })
        .unwrap()
        .build();
    swarm
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();

    let listen_addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
            break address;
        }
    };
    let peer = Libp2pRendezvousPeer {
        peer_id: *swarm.local_peer_id(),
        address: listen_addr,
    };
    let handle = tokio::spawn(async move {
        let mut swarm = swarm;
        loop {
            let _ = swarm.select_next_some().await;
        }
    });

    (peer, handle)
}

#[tokio::test]
async fn libp2p_roundtrip_works_without_direct_endpoints() {
    let temp = tempfile::tempdir().unwrap();
    let src_dir = temp.path().join("src");
    let dst_dir = temp.path().join("dst");
    std::fs::create_dir(&src_dir).unwrap();
    std::fs::create_dir(&dst_dir).unwrap();
    std::fs::write(src_dir.join("hello.txt"), "hello libp2p").unwrap();

    let (name, code) = test_identity();
    let source_id = peerline_core::NodeId::random();
    let (bootstrap_peer, bootstrap_handle) = spawn_bootstrap_peer().await;
    let discovery = DiscoveryConfig {
        min_candidate_diversity: 1,
        lookup_timeout: Duration::from_secs(5),
        enable_mdns: false,
        enable_upnp: false,
        enable_natpmp_pcp: false,
        enable_quic: true,
        enable_dcutr: true,
        enable_turn: true,
        enable_public_tunnels: true,
        enable_tor: true,
        enable_i2p: false,
        i2p_sam: SocketAddr::from(([127, 0, 0, 1], 7656)),
        tor_socks_proxy: SocketAddr::from(([127, 0, 0, 1], 9050)),
        allow_loopback_endpoints: false,
        allow_relay_data_fallback: false,
        bootstrap_peers: vec![bootstrap_peer],
        relay_peers: vec![],
        libp2p_rendezvous_peers: vec![],
        webrtc_ice_servers: vec![],
        rendezvous: RendezvousConfig::disabled(),
    };

    let recv_task = tokio::spawn(recv_libp2p(Libp2pRecvOptions {
        name: name.clone(),
        code: code.clone(),
        direct_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        destination: dst_dir.clone(),
        overwrite: false,
        discovery: discovery.clone(),
        public_tunnel_endpoints: vec![],
        tor_onion_endpoints: vec![],
        i2p_endpoints: vec![],
        events: None,
        auth: None,
    }));

    let candidate = time::timeout(Duration::from_secs(60), async {
        loop {
            let candidates =
                crate::discovery::discover_peer_candidates(&name, &code, discovery.clone())
                    .await
                    .unwrap();
            if let Some(candidate) = candidates.into_iter().find(|candidate| {
                !matches!(
                    candidate.route,
                    RouteKind::LanDirect | RouteKind::PublicDirect
                )
            }) {
                break candidate;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("expected a libp2p candidate within timeout");

    let peer_id = candidate.peer_id.parse().unwrap();
    let addresses = candidate
        .addresses
        .iter()
        .map(|address| address.parse())
        .collect::<Result<Vec<libp2p::Multiaddr>, _>>()
        .unwrap();

    let sent = send_libp2p(Libp2pSendOptions {
        peer_id,
        addresses,
        name: name.clone(),
        code: code.clone(),
        source_id,
        paths: vec![src_dir.join("hello.txt")],
        compression: Compression::None,
        route: candidate.route.connection_route(),
        enable_upnp: discovery.enable_upnp,
        webrtc_ice_servers: discovery.webrtc_ice_servers.clone(),
        events: None,
    })
    .await
    .unwrap();
    let received = recv_task.await.unwrap().unwrap();
    bootstrap_handle.abort();
    let _ = bootstrap_handle.await;
    assert_eq!(
        std::fs::read_to_string(dst_dir.join("hello.txt")).unwrap(),
        "hello libp2p"
    );
    assert_eq!(sent.files, 1);
    assert_eq!(received.files, 1);
    assert_eq!(received.bytes, sent.bytes);
}

#[tokio::test]
async fn libp2p_roundtrip_can_discover_through_configured_rendezvous_peer() {
    let temp = tempfile::tempdir().unwrap();
    let src_dir = temp.path().join("src");
    let dst_dir = temp.path().join("dst");
    std::fs::create_dir(&src_dir).unwrap();
    std::fs::create_dir(&dst_dir).unwrap();
    std::fs::write(src_dir.join("hello.txt"), "hello rendezvous").unwrap();

    let (name, code) = test_identity();
    let source_id = peerline_core::NodeId::random();
    let (rendezvous_peer, rendezvous_handle) = spawn_rendezvous_peer().await;
    let discovery = DiscoveryConfig {
        min_candidate_diversity: 1,
        lookup_timeout: Duration::from_secs(5),
        enable_mdns: false,
        enable_upnp: false,
        enable_natpmp_pcp: false,
        enable_quic: false,
        enable_dcutr: true,
        enable_turn: true,
        enable_public_tunnels: false,
        enable_tor: false,
        enable_i2p: false,
        i2p_sam: SocketAddr::from(([127, 0, 0, 1], 7656)),
        tor_socks_proxy: SocketAddr::from(([127, 0, 0, 1], 9050)),
        allow_loopback_endpoints: true,
        allow_relay_data_fallback: false,
        bootstrap_peers: vec![],
        relay_peers: vec![],
        libp2p_rendezvous_peers: vec![rendezvous_peer],
        webrtc_ice_servers: vec![],
        rendezvous: RendezvousConfig::disabled(),
    };

    let recv_task = tokio::spawn(recv_libp2p(Libp2pRecvOptions {
        name: name.clone(),
        code: code.clone(),
        direct_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        destination: dst_dir.clone(),
        overwrite: false,
        discovery: discovery.clone(),
        public_tunnel_endpoints: vec![],
        tor_onion_endpoints: vec![],
        i2p_endpoints: vec![],
        events: None,
        auth: None,
    }));

    let candidate = time::timeout(Duration::from_secs(60), async {
        loop {
            let candidates =
                crate::discovery::discover_peer_candidates(&name, &code, discovery.clone())
                    .await
                    .unwrap();
            if let Some(candidate) = candidates
                .into_iter()
                .find(|candidate| matches!(candidate.route, RouteKind::Libp2pDcutr))
            {
                break candidate;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("expected a rendezvous-discovered libp2p candidate");
    let addresses = candidate
        .addresses
        .iter()
        .map(|addr| addr.parse())
        .collect::<Result<Vec<libp2p::Multiaddr>, _>>()
        .unwrap();
    let peer_id = candidate.peer_id.parse().unwrap();

    let sent = send_libp2p(Libp2pSendOptions {
        peer_id,
        addresses,
        name: name.clone(),
        code: code.clone(),
        source_id,
        paths: vec![src_dir.join("hello.txt")],
        compression: Compression::None,
        route: candidate.route.connection_route(),
        enable_upnp: discovery.enable_upnp,
        webrtc_ice_servers: discovery.webrtc_ice_servers.clone(),
        events: None,
    })
    .await
    .expect("send should complete through rendezvous-discovered peer");

    let received = recv_task.await.unwrap().unwrap();
    assert_eq!(sent.files, 1);
    assert_eq!(received.files, 1);
    assert_eq!(
        std::fs::read_to_string(dst_dir.join("hello.txt")).unwrap(),
        "hello rendezvous"
    );
    rendezvous_handle.abort();
}

#[tokio::test]
async fn libp2p_resumes_after_sender_disconnects_mid_transfer() {
    let temp = tempfile::tempdir().unwrap();
    let src_dir = temp.path().join("src");
    let dst_dir = temp.path().join("dst");
    std::fs::create_dir(&src_dir).unwrap();
    std::fs::create_dir(&dst_dir).unwrap();
    std::fs::write(src_dir.join("large.bin"), vec![7u8; 2 * 1024 * 1024]).unwrap();

    let (name, code) = test_identity();
    let source_id = NodeId::random();
    let archive_one = create_archive(
        std::slice::from_ref(&src_dir.join("large.bin")),
        Compression::None,
    )
    .unwrap();
    let archive_two = create_archive(
        std::slice::from_ref(&src_dir.join("large.bin")),
        Compression::None,
    )
    .unwrap();

    let (bootstrap_peer, bootstrap_handle) = spawn_bootstrap_peer().await;
    let discovery = DiscoveryConfig {
        min_candidate_diversity: 1,
        lookup_timeout: Duration::from_secs(5),
        enable_mdns: false,
        enable_upnp: false,
        enable_natpmp_pcp: false,
        enable_quic: true,
        enable_dcutr: true,
        enable_turn: true,
        enable_public_tunnels: true,
        enable_tor: true,
        enable_i2p: false,
        i2p_sam: SocketAddr::from(([127, 0, 0, 1], 7656)),
        tor_socks_proxy: SocketAddr::from(([127, 0, 0, 1], 9050)),
        allow_loopback_endpoints: false,
        allow_relay_data_fallback: false,
        bootstrap_peers: vec![bootstrap_peer],
        relay_peers: vec![],
        libp2p_rendezvous_peers: vec![],
        webrtc_ice_servers: vec![],
        rendezvous: RendezvousConfig::disabled(),
    };

    let (events, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let recv_task = tokio::spawn(recv_libp2p(Libp2pRecvOptions {
        name: name.clone(),
        code: code.clone(),
        direct_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        destination: dst_dir.clone(),
        overwrite: false,
        discovery: discovery.clone(),
        public_tunnel_endpoints: vec![],
        tor_onion_endpoints: vec![],
        i2p_endpoints: vec![],
        events: Some(events),
        auth: None,
    }));

    let candidate = time::timeout(Duration::from_secs(60), async {
        loop {
            let candidates =
                crate::discovery::discover_peer_candidates(&name, &code, discovery.clone())
                    .await
                    .unwrap();
            if let Some(candidate) = candidates.into_iter().find(|candidate| {
                !matches!(
                    candidate.route,
                    RouteKind::LanDirect | RouteKind::PublicDirect
                )
            }) {
                break candidate;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("expected a libp2p candidate within timeout");

    let peer_id = candidate.peer_id.parse().unwrap();
    let addresses = candidate
        .addresses
        .iter()
        .map(|address| address.parse())
        .collect::<Result<Vec<libp2p::Multiaddr>, _>>()
        .unwrap();
    let route = candidate.route.connection_route();

    let first_send = tokio::spawn(super::send_prebuilt_libp2p(
        Libp2pSendOptions {
            peer_id,
            addresses: addresses.clone(),
            name: name.clone(),
            code: code.clone(),
            source_id,
            paths: vec![src_dir.join("large.bin")],
            compression: Compression::None,
            route: route.clone(),
            enable_upnp: discovery.enable_upnp,
            webrtc_ice_servers: discovery.webrtc_ice_servers.clone(),
            events: None,
        },
        archive_one,
        peerline_core::TransferId::random(),
    ));

    loop {
        let event = time::timeout(Duration::from_secs(30), event_rx.recv())
            .await
            .expect("expected receiver events")
            .expect("event channel closed unexpectedly");
        match event {
            PeerlineEvent::Progress {
                bytes_done,
                bytes_total,
                ..
            } if bytes_done > 0 && bytes_done < bytes_total => {
                break;
            }
            _ => {}
        }
    }
    first_send.abort();
    let _ = first_send.await;
    time::timeout(Duration::from_secs(30), async {
        loop {
            if dst_dir.join(".peerline-resume").exists() {
                break;
            }
            time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("expected partial resume cache after disconnect");

    let second_send = tokio::spawn(super::send_prebuilt_libp2p(
        Libp2pSendOptions {
            peer_id,
            addresses,
            name: name.clone(),
            code: code.clone(),
            source_id,
            paths: vec![src_dir.join("large.bin")],
            compression: Compression::None,
            route,
            enable_upnp: discovery.enable_upnp,
            webrtc_ice_servers: discovery.webrtc_ice_servers.clone(),
            events: None,
        },
        archive_two,
        peerline_core::TransferId::random(),
    ));
    let (received, sent) = tokio::join!(
        async {
            time::timeout(Duration::from_secs(60), recv_task)
                .await
                .expect("receiver should finish")
                .expect("receiver task should succeed")
                .unwrap()
        },
        async {
            time::timeout(Duration::from_secs(60), second_send)
                .await
                .expect("second sender should finish")
                .expect("second sender task should succeed")
                .unwrap()
        }
    );

    bootstrap_handle.abort();
    let _ = bootstrap_handle.await;

    let mut events = Vec::new();
    while let Ok(event) = event_rx.try_recv() {
        events.push(event);
    }

    assert_eq!(
        std::fs::read(dst_dir.join("large.bin")).unwrap(),
        vec![7u8; 2 * 1024 * 1024]
    );
    assert_eq!(sent.files, 1);
    assert_eq!(received.files, 1);
    assert!(!dst_dir.join(".peerline-resume").exists());
    assert!(events.iter().any(|event| matches!(
        event,
        PeerlineEvent::TransferStarted {
            resume_offset,
            ..
        } if *resume_offset > 0
    )));
}

#[tokio::test]
async fn persistent_libp2p_receiver_handles_multiple_consecutive_stream_transfers() {
    let temp = tempfile::tempdir().unwrap();
    let src_dir = temp.path().join("src");
    let dst_dir = temp.path().join("dst");
    std::fs::create_dir(&src_dir).unwrap();
    std::fs::create_dir(&dst_dir).unwrap();
    std::fs::write(src_dir.join("batch1.txt"), "first persistent batch").unwrap();
    let second_payload = vec![0x42u8; 320 * 1024];
    std::fs::write(src_dir.join("batch2.bin"), &second_payload).unwrap();

    let (name, code) = test_identity();
    let (bootstrap_peer, bootstrap_handle) = spawn_bootstrap_peer().await;
    let discovery = DiscoveryConfig {
        min_candidate_diversity: 1,
        lookup_timeout: Duration::from_secs(5),
        enable_mdns: false,
        enable_upnp: false,
        enable_natpmp_pcp: false,
        enable_quic: true,
        enable_dcutr: true,
        enable_turn: false,
        enable_public_tunnels: false,
        enable_tor: false,
        enable_i2p: false,
        i2p_sam: SocketAddr::from(([127, 0, 0, 1], 7656)),
        tor_socks_proxy: SocketAddr::from(([127, 0, 0, 1], 9050)),
        allow_loopback_endpoints: false,
        allow_relay_data_fallback: false,
        bootstrap_peers: vec![bootstrap_peer],
        relay_peers: vec![],
        libp2p_rendezvous_peers: vec![],
        webrtc_ice_servers: vec![],
        rendezvous: RendezvousConfig::disabled(),
    };

    let mut receiver = super::Libp2pReceiver::bind(
        Libp2pRecvOptions {
            name: name.clone(),
            code: code.clone(),
            direct_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            destination: dst_dir.clone(),
            overwrite: false,
            discovery: discovery.clone(),
            public_tunnel_endpoints: vec![],
            tor_onion_endpoints: vec![],
            i2p_endpoints: vec![],
            events: None,
            auth: None,
        },
        None,
    )
    .await
    .unwrap();

    let recv_task = tokio::spawn(async move {
        let first = receiver.recv_next().await.unwrap();
        let second = receiver.recv_next().await.unwrap();
        time::sleep(Duration::from_millis(25)).await;
        receiver.shutdown().await;
        (first, second)
    });

    let candidate = time::timeout(Duration::from_secs(30), async {
        loop {
            let candidates =
                crate::discovery::discover_peer_candidates(&name, &code, discovery.clone())
                    .await
                    .unwrap();
            if let Some(c) = candidates
                .into_iter()
                .find(|c| !matches!(c.route, RouteKind::LanDirect | RouteKind::PublicDirect))
            {
                break c;
            }
            time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("expected libp2p candidate");

    let peer_id = candidate.peer_id.parse().unwrap();
    let addresses: Vec<libp2p::Multiaddr> = candidate
        .addresses
        .iter()
        .map(|a| a.parse().unwrap())
        .collect();
    let route = candidate.route.connection_route();

    for file_name in ["batch1.txt", "batch2.bin"] {
        send_libp2p(Libp2pSendOptions {
            peer_id,
            addresses: addresses.clone(),
            name: name.clone(),
            code: code.clone(),
            source_id: NodeId::random(),
            paths: vec![src_dir.join(file_name)],
            compression: Compression::Auto,
            route: route.clone(),
            enable_upnp: false,
            webrtc_ice_servers: vec![],
            events: None,
        })
        .await
        .unwrap();
    }

    let (first_rx, second_rx) = recv_task.await.unwrap();
    bootstrap_handle.abort();
    assert_eq!(first_rx.files, 1);
    assert_eq!(second_rx.files, 1);
    assert_eq!(
        std::fs::read_to_string(dst_dir.join("batch1.txt")).unwrap(),
        "first persistent batch"
    );
    assert_eq!(
        std::fs::read(dst_dir.join("batch2.bin")).unwrap(),
        second_payload
    );
}

#[tokio::test]
async fn active_stream_lease_prevents_idle_connection_teardown() {
    use super::stream_behaviour::{Libp2pStreamIo, StreamBehaviour, StreamBehaviourEvent};
    use libp2p::{SwarmBuilder, noise, swarm::SwarmEvent, yamux};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let build_short_idle_swarm = || {
        SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                Default::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|_| StreamBehaviour::default())
            .unwrap()
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_millis(120)))
            .build()
    };

    let mut server = build_short_idle_swarm();
    let mut client = build_short_idle_swarm();
    server
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    let listen_addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
            break address;
        }
    };
    let server_peer = *server.local_peer_id();
    let stream_rx = client
        .behaviour_mut()
        .open_stream(server_peer, vec![listen_addr]);

    let (inbound_tx, inbound_rx) = tokio::sync::oneshot::channel::<Libp2pStreamIo>();
    let server_driver = tokio::spawn(async move {
        let mut inbound_tx = Some(inbound_tx);
        loop {
            if let SwarmEvent::Behaviour(StreamBehaviourEvent::InboundStream {
                stream, lease, ..
            }) = server.select_next_some().await
                && let Some(tx) = inbound_tx.take()
            {
                let _ = tx.send(Libp2pStreamIo::new(stream, lease, None));
            }
        }
    });
    let client_driver = tokio::spawn(async move {
        loop {
            let _ = client.select_next_some().await;
        }
    });

    let (out_stream, out_lease) = stream_rx.await.unwrap().unwrap();
    let mut client_io = Libp2pStreamIo::new(out_stream, out_lease, Some(client_driver));
    let mut server_io = inbound_rx.await.unwrap();

    client_io.write_all(b"ping").await.unwrap();
    client_io.flush().await.unwrap();
    let mut ping_buf = [0u8; 4];
    server_io.read_exact(&mut ping_buf).await.unwrap();
    assert_eq!(&ping_buf, b"ping");

    // Pause for 3x `idle_connection_timeout` (360ms > 120ms) while `StreamLease` is held.
    time::sleep(Duration::from_millis(360)).await;

    client_io.write_all(b"still-alive").await.unwrap();
    client_io.flush().await.unwrap();
    let mut alive_buf = [0u8; 11];
    server_io.read_exact(&mut alive_buf).await.unwrap();
    assert_eq!(&alive_buf, b"still-alive");

    server_driver.abort();
}
