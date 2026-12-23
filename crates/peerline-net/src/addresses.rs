use peerline_rendezvous_model::PeerDescriptor;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub(crate) fn discovered_direct_endpoint_candidates(
    descriptor: &PeerDescriptor,
    local_networks: Option<&LocalDirectNetworks>,
    allow_unverified_lan: bool,
) -> Vec<SocketAddr> {
    let mut endpoints = descriptor
        .direct_endpoints
        .iter()
        .filter_map(|endpoint| endpoint.parse().ok())
        .filter(|endpoint: &SocketAddr| is_usable_endpoint_ip(&endpoint.ip(), true))
        .filter(|endpoint| {
            let reachable = discovered_direct_endpoint_is_reachable(
                endpoint,
                local_networks,
                allow_unverified_lan,
            );
            if !reachable {
                tracing::debug!(
                    %endpoint,
                    "skipping discovered LAN endpoint outside local network"
                );
            }
            reachable
        })
        .collect::<Vec<_>>();
    endpoints.sort_by_key(direct_endpoint_priority);
    endpoints.dedup();
    endpoints
}

pub fn direct_endpoints(bind: SocketAddr, allow_loopback: bool) -> Vec<SocketAddr> {
    if bind.ip().is_unspecified() {
        direct_endpoints_from_ips(
            bind.port(),
            local_ip_address::list_afinet_netifas()
                .map(|interfaces| interfaces.into_iter().map(|(_, ip)| ip).collect::<Vec<_>>())
                .unwrap_or_default(),
            allow_loopback,
        )
    } else if is_usable_endpoint_ip(&bind.ip(), allow_loopback) {
        vec![bind]
    } else {
        Vec::new()
    }
}

#[cfg(feature = "desktop")]
pub(crate) fn direct_endpoints_with_extra(
    bind: SocketAddr,
    allow_loopback: bool,
    extra_endpoints: &[SocketAddr],
) -> Vec<SocketAddr> {
    let mut endpoints = direct_endpoints(bind, allow_loopback);
    endpoints.extend(
        extra_endpoints
            .iter()
            .copied()
            .filter(|endpoint| is_usable_endpoint_ip(&endpoint.ip(), allow_loopback)),
    );
    endpoints.sort_by_key(direct_endpoint_priority);
    endpoints.dedup();
    endpoints
}

pub(crate) fn direct_endpoints_from_ips(
    port: u16,
    ips: impl IntoIterator<Item = IpAddr>,
    allow_loopback: bool,
) -> Vec<SocketAddr> {
    let mut endpoints = ips
        .into_iter()
        .filter(|ip| is_usable_endpoint_ip(ip, allow_loopback))
        .map(|ip| SocketAddr::new(ip, port))
        .collect::<Vec<_>>();
    endpoints.sort_by_key(direct_endpoint_priority);
    endpoints.dedup();
    endpoints
}

fn is_usable_endpoint_ip(ip: &IpAddr, allow_loopback: bool) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !ip.is_unspecified()
                && (allow_loopback || !ip.is_loopback())
                && !ip.is_link_local()
                && !ip.is_multicast()
                && !ip.is_broadcast()
        }
        IpAddr::V6(ip) => {
            !ip.is_unspecified()
                && (allow_loopback || !ip.is_loopback())
                && !ip.is_unicast_link_local()
                && !ip.is_multicast()
        }
    }
}

pub(crate) fn direct_endpoint_priority(endpoint: &SocketAddr) -> u8 {
    match endpoint.ip() {
        IpAddr::V4(ip) if ip.is_private() => 0,
        IpAddr::V6(ip) if ip.is_unique_local() => 0,
        IpAddr::V4(ip) if !ip.is_loopback() => 1,
        IpAddr::V6(ip) if !ip.is_loopback() => 1,
        _ => 2,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LocalDirectNetworks {
    ipv4: Vec<Ipv4Network>,
    ipv6: Vec<Ipv6Network>,
}

impl LocalDirectNetworks {
    pub(crate) fn current() -> Option<Self> {
        let mut networks = Self {
            ipv4: Vec::new(),
            ipv6: Vec::new(),
        };

        for interface in if_addrs::get_if_addrs().ok()? {
            if !interface.is_oper_up() {
                continue;
            }
            match interface.addr {
                if_addrs::IfAddr::V4(addr) => {
                    let ip = IpAddr::V4(addr.ip);
                    if is_private_lan_ip(&ip) && is_usable_endpoint_ip(&ip, false) {
                        networks
                            .ipv4
                            .push(Ipv4Network::new(addr.ip, addr.prefixlen));
                    }
                }
                if_addrs::IfAddr::V6(addr) => {
                    let ip = IpAddr::V6(addr.ip);
                    if is_private_lan_ip(&ip) && is_usable_endpoint_ip(&ip, false) {
                        networks
                            .ipv6
                            .push(Ipv6Network::new(addr.ip, addr.prefixlen));
                    }
                }
            }
        }

        networks.ipv4.sort();
        networks.ipv4.dedup();
        networks.ipv6.sort();
        networks.ipv6.dedup();

        Some(networks)
    }

    pub(crate) fn contains(&self, ip: &IpAddr) -> bool {
        match ip {
            IpAddr::V4(ip) => self.ipv4.iter().any(|network| network.contains(ip)),
            IpAddr::V6(ip) => self.ipv6.iter().any(|network| network.contains(ip)),
        }
    }

    #[cfg(all(test, feature = "desktop"))]
    pub(crate) fn from_prefixes(
        ipv4: impl IntoIterator<Item = (Ipv4Addr, u8)>,
        ipv6: impl IntoIterator<Item = (Ipv6Addr, u8)>,
    ) -> Self {
        Self {
            ipv4: ipv4
                .into_iter()
                .map(|(ip, prefix_len)| Ipv4Network::new(ip, prefix_len))
                .collect(),
            ipv6: ipv6
                .into_iter()
                .map(|(ip, prefix_len)| Ipv6Network::new(ip, prefix_len))
                .collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Ipv4Network {
    network: u32,
    mask: u32,
}

impl Ipv4Network {
    fn new(ip: Ipv4Addr, prefix_len: u8) -> Self {
        let prefix_len = prefix_len.min(32);
        let mask = if prefix_len == 0 {
            0
        } else {
            u32::MAX << (32 - prefix_len)
        };
        Self {
            network: u32::from(ip) & mask,
            mask,
        }
    }

    fn contains(&self, ip: &Ipv4Addr) -> bool {
        u32::from(*ip) & self.mask == self.network
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Ipv6Network {
    network: u128,
    mask: u128,
}

impl Ipv6Network {
    fn new(ip: Ipv6Addr, prefix_len: u8) -> Self {
        let prefix_len = prefix_len.min(128);
        let mask = if prefix_len == 0 {
            0
        } else {
            u128::MAX << (128 - prefix_len)
        };
        Self {
            network: u128::from(ip) & mask,
            mask,
        }
    }

    fn contains(&self, ip: &Ipv6Addr) -> bool {
        u128::from(*ip) & self.mask == self.network
    }
}

fn discovered_direct_endpoint_is_reachable(
    endpoint: &SocketAddr,
    local_networks: Option<&LocalDirectNetworks>,
    allow_unverified_lan: bool,
) -> bool {
    if allow_unverified_lan || !is_private_lan_ip(&endpoint.ip()) {
        return true;
    }

    if endpoint.ip().is_loopback() {
        return false;
    }

    local_networks
        .map(|networks| networks.contains(&endpoint.ip()))
        .unwrap_or(true)
}

fn is_private_lan_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_unique_local() || ip.is_loopback(),
    }
}

/// Direct candidates from a rendezvous lookup, using the same network checks as the CLI.
pub fn rendezvous_candidates(descriptors: &[PeerDescriptor]) -> Vec<SocketAddr> {
    let networks = LocalDirectNetworks::current();
    let mut candidates: Vec<_> = descriptors
        .iter()
        .flat_map(|descriptor| {
            discovered_direct_endpoint_candidates(descriptor, networks.as_ref(), false)
        })
        .filter(|address| address.port() != 0)
        .collect();
    candidates.sort_by_key(|address| (direct_endpoint_priority(address), *address));
    candidates.dedup();
    candidates
}
