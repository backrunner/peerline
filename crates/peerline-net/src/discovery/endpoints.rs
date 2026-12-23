use super::{Candidate, DiscoveryConfig, RouteKind};
#[cfg(test)]
pub(super) use crate::addresses::direct_endpoints_from_ips;
pub(crate) use crate::addresses::{
    LocalDirectNetworks, direct_endpoints_with_extra, discovered_direct_endpoint_candidates,
};
use libp2p::Multiaddr;
use peerline_rendezvous_model::{
    I2pEndpoint, PeerDescriptor, PublicTunnelEndpoint, TorOnionEndpoint,
};
use std::net::{IpAddr, SocketAddr};

pub(crate) fn libp2p_endpoint_candidates(descriptor: &PeerDescriptor) -> Vec<Multiaddr> {
    let mut endpoints = descriptor
        .libp2p_endpoints
        .iter()
        .filter_map(|endpoint| endpoint.parse().ok())
        .filter(is_dialable_multiaddr)
        .collect::<Vec<_>>();
    endpoints.sort_by_key(libp2p_endpoint_priority);
    endpoints.dedup();
    endpoints
}

pub(super) fn descriptor_candidates_for_discovery(
    descriptor: &PeerDescriptor,
    local_networks: Option<&LocalDirectNetworks>,
    allow_unverified_lan: bool,
    config: &DiscoveryConfig,
) -> Vec<Candidate> {
    let mut candidates = Vec::new();
    let peer_id = descriptor.peer_id.clone();
    let direct =
        discovered_direct_endpoint_candidates(descriptor, local_networks, allow_unverified_lan)
            .into_iter()
            .map(|endpoint| Candidate {
                peer_id: peer_id.clone(),
                addresses: vec![endpoint.to_string()],
                route: route_kind_from_direct_endpoint(&endpoint),
            });
    candidates.extend(direct);

    let public_tunnels = public_tunnel_endpoint_candidates(descriptor)
        .into_iter()
        .map(|endpoint| Candidate {
            peer_id: peer_id.clone(),
            addresses: vec![endpoint.url],
            route: RouteKind::PublicTunnel,
        });
    candidates.extend(public_tunnels);

    let tor_onions = tor_onion_endpoint_candidates(descriptor)
        .into_iter()
        .map(|endpoint| Candidate {
            peer_id: peer_id.clone(),
            addresses: vec![endpoint.url],
            route: RouteKind::TorOnion,
        });
    candidates.extend(tor_onions);

    let i2p = i2p_endpoint_candidates(descriptor)
        .into_iter()
        .map(|endpoint| Candidate {
            peer_id: peer_id.clone(),
            addresses: vec![endpoint.url],
            route: RouteKind::I2p,
        });
    candidates.extend(i2p);

    let mut libp2p_grouped: Vec<(RouteKind, Vec<String>)> = Vec::new();
    for addr in libp2p_endpoint_candidates(descriptor) {
        let route = route_kind_from_multiaddr(&addr, config.enable_turn);
        let addr_str = addr.to_string();
        if let Some((_, addrs)) = libp2p_grouped.iter_mut().find(|(kind, _)| *kind == route) {
            if !addrs.contains(&addr_str) {
                addrs.push(addr_str);
            }
        } else {
            libp2p_grouped.push((route, vec![addr_str]));
        }
    }
    for (route, addresses) in libp2p_grouped {
        candidates.push(Candidate {
            peer_id: peer_id.clone(),
            addresses,
            route,
        });
    }
    rank_candidates(
        candidates
            .into_iter()
            .filter(|candidate| config.route_enabled(&candidate.route)),
    )
}

pub(crate) fn public_tunnel_endpoint_candidates(
    descriptor: &PeerDescriptor,
) -> Vec<PublicTunnelEndpoint> {
    let mut endpoints = descriptor
        .public_endpoints
        .iter()
        .filter_map(|endpoint| {
            let url = crate::tunnel::normalize_public_tunnel_url(&endpoint.url).ok()?;
            Some(PublicTunnelEndpoint {
                provider: endpoint.provider.clone(),
                url,
            })
        })
        .collect::<Vec<_>>();
    endpoints.sort_by(|left, right| left.url.cmp(&right.url));
    endpoints.dedup_by(|left, right| left.url == right.url);
    endpoints
}

pub(crate) fn tor_onion_endpoint_candidates(descriptor: &PeerDescriptor) -> Vec<TorOnionEndpoint> {
    let mut endpoints = descriptor
        .tor_endpoints
        .iter()
        .filter_map(|endpoint| {
            let url = crate::tunnel::normalize_tor_onion_url(&endpoint.url).ok()?;
            Some(TorOnionEndpoint { url })
        })
        .collect::<Vec<_>>();
    endpoints.sort_by(|left, right| left.url.cmp(&right.url));
    endpoints.dedup_by(|left, right| left.url == right.url);
    endpoints
}

pub(crate) fn i2p_endpoint_candidates(descriptor: &PeerDescriptor) -> Vec<I2pEndpoint> {
    let mut endpoints = descriptor
        .i2p_endpoints
        .iter()
        .filter_map(|endpoint| {
            let url = crate::tunnel::normalize_i2p_url(&endpoint.url).ok()?;
            Some(I2pEndpoint { url })
        })
        .collect::<Vec<_>>();
    endpoints.sort_by(|left, right| left.url.cmp(&right.url));
    endpoints.dedup_by(|left, right| left.url == right.url);
    endpoints
}

fn libp2p_endpoint_priority(endpoint: &Multiaddr) -> u8 {
    if is_relayed(endpoint) {
        4
    } else if is_webrtc(endpoint) {
        3
    } else if is_quic(endpoint) {
        2
    } else {
        1
    }
}

fn route_kind_from_multiaddr(addr: &Multiaddr, enable_turn: bool) -> RouteKind {
    if is_relayed(addr) {
        RouteKind::Libp2pRelay
    } else if is_webrtc(addr) {
        if enable_turn {
            RouteKind::WebRtcTurn
        } else {
            RouteKind::WebRtcDirect
        }
    } else if is_quic(addr) {
        RouteKind::Libp2pQuic
    } else {
        RouteKind::Libp2pDcutr
    }
}

fn route_kind_from_direct_endpoint(endpoint: &SocketAddr) -> RouteKind {
    match endpoint.ip() {
        IpAddr::V4(ip) if ip.is_private() || ip.is_loopback() => RouteKind::LanDirect,
        IpAddr::V6(ip) if ip.is_unique_local() || ip.is_loopback() => RouteKind::LanDirect,
        _ => RouteKind::PublicDirect,
    }
}

fn is_relayed(addr: &Multiaddr) -> bool {
    addr.iter()
        .any(|protocol| protocol == libp2p::multiaddr::Protocol::P2pCircuit)
}

fn is_webrtc(addr: &Multiaddr) -> bool {
    addr.iter()
        .any(|protocol| matches!(protocol, libp2p::multiaddr::Protocol::WebRTCDirect))
}

fn is_quic(addr: &Multiaddr) -> bool {
    addr.iter()
        .any(|protocol| matches!(protocol, libp2p::multiaddr::Protocol::QuicV1))
}

fn is_dialable_multiaddr(addr: &Multiaddr) -> bool {
    !addr.iter().any(|protocol| match protocol {
        libp2p::multiaddr::Protocol::Ip4(ip) => ip.is_unspecified(),
        libp2p::multiaddr::Protocol::Ip6(ip) => ip.is_unspecified(),
        libp2p::multiaddr::Protocol::Tcp(port) | libp2p::multiaddr::Protocol::Udp(port) => {
            port == 0
        }
        _ => false,
    })
}

pub fn rank_candidates(candidates: impl IntoIterator<Item = Candidate>) -> Vec<Candidate> {
    let mut candidates = candidates.into_iter().collect::<Vec<_>>();
    candidates.sort_by_key(|candidate| match candidate.route {
        RouteKind::LanDirect => 0,
        RouteKind::PublicDirect => 1,
        RouteKind::PublicTunnel => 2,
        RouteKind::Libp2pQuic => 3,
        RouteKind::Libp2pDcutr => 4,
        RouteKind::WebRtcDirect => 5,
        RouteKind::WebRtcTurn => 6,
        RouteKind::I2p => 7,
        RouteKind::TorOnion => 8,
        RouteKind::Libp2pRelay => 9,
    });
    candidates.dedup();
    candidates
}
