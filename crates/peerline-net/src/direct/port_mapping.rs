use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle, time};

const DIRECT_PORT_MAPPING_LEASE_SECONDS: u32 = 3600;
const DIRECT_PORT_MAPPING_RENEW_AFTER: Duration =
    Duration::from_secs(DIRECT_PORT_MAPPING_LEASE_SECONDS as u64 / 2);
const DIRECT_PORT_MAPPING_RETRY_AFTER: Duration = Duration::from_secs(60);
const DIRECT_PORT_MAPPING_DESCRIPTION: &str = "peerline direct tcp";

#[derive(Clone, Copy, Debug)]
pub(crate) struct DirectPortMappingConfig {
    pub enable_upnp: bool,
    pub enable_natpmp_pcp: bool,
}

pub(crate) struct DirectPortMapping {
    receiver: watch::Receiver<Vec<SocketAddr>>,
    _join: JoinHandle<()>,
}

impl DirectPortMapping {
    pub(crate) fn subscribe(&self) -> watch::Receiver<Vec<SocketAddr>> {
        self.receiver.clone()
    }

    pub(crate) fn endpoints(&self) -> Vec<SocketAddr> {
        self.receiver.borrow().clone()
    }
}

pub(crate) fn spawn_direct_port_mapping(
    bind: SocketAddr,
    config: DirectPortMappingConfig,
) -> DirectPortMapping {
    let (sender, receiver) = watch::channel(Vec::new());
    let join = tokio::spawn(async move {
        run_direct_port_mapping(bind, config, sender).await;
    });
    DirectPortMapping {
        receiver,
        _join: join,
    }
}

async fn run_direct_port_mapping(
    bind: SocketAddr,
    config: DirectPortMappingConfig,
    sender: watch::Sender<Vec<SocketAddr>>,
) {
    if bind.port() == 0 {
        tracing::debug!("skipping direct port mapping for ephemeral port");
        return;
    }

    loop {
        if sender.is_closed() {
            return;
        }

        match try_direct_port_mapping(bind, config).await {
            Ok(Some(mapping)) => {
                let external_endpoint = mapping.external_endpoint();
                tracing::debug!(
                    local_endpoint = %mapping.local_endpoint(),
                    %external_endpoint,
                    protocol = mapping.label(),
                    "direct port mapping established"
                );
                let _ = sender.send(vec![external_endpoint]);
                maintain_direct_port_mapping(mapping, &sender).await;
            }
            Ok(None) => {
                let _ = sender.send(Vec::new());
                tracing::debug!("direct port mapping unavailable");
            }
            Err(error) => {
                let _ = sender.send(Vec::new());
                tracing::debug!(%error, "direct port mapping failed");
            }
        }

        tokio::select! {
            _ = sender.closed() => return,
            _ = time::sleep(DIRECT_PORT_MAPPING_RETRY_AFTER) => {}
        }
    }
}

type TokioGateway = igd_next::aio::Gateway<igd_next::aio::tokio::Tokio>;

#[derive(Debug)]
enum DirectPortMappingLease {
    Upnp {
        gateway: TokioGateway,
        local_endpoint: SocketAddr,
        external_endpoint: SocketAddr,
    },
    CrabNat {
        mapping: crab_nat::PortMapping,
        local_endpoint: SocketAddr,
        external_endpoint: SocketAddr,
    },
}

impl DirectPortMappingLease {
    fn local_endpoint(&self) -> SocketAddr {
        match self {
            Self::Upnp { local_endpoint, .. } | Self::CrabNat { local_endpoint, .. } => {
                *local_endpoint
            }
        }
    }

    fn external_endpoint(&self) -> SocketAddr {
        match self {
            Self::Upnp {
                external_endpoint, ..
            }
            | Self::CrabNat {
                external_endpoint, ..
            } => *external_endpoint,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Upnp { .. } => "upnp",
            Self::CrabNat { mapping, .. } => match mapping.mapping_type() {
                crab_nat::PortMappingType::NatPmp => "nat-pmp",
                crab_nat::PortMappingType::Pcp { .. } => "pcp",
            },
        }
    }

    async fn renew(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Upnp {
                gateway,
                local_endpoint,
                external_endpoint,
            } => {
                gateway
                    .add_port(
                        igd_next::PortMappingProtocol::TCP,
                        external_endpoint.port(),
                        *local_endpoint,
                        DIRECT_PORT_MAPPING_LEASE_SECONDS,
                        DIRECT_PORT_MAPPING_DESCRIPTION,
                    )
                    .await?;
            }
            Self::CrabNat {
                mapping,
                external_endpoint,
                ..
            } => {
                mapping.renew().await?;
                let external_ip =
                    direct_natpmp_pcp_external_ip(mapping.gateway().into(), mapping).await?;
                *external_endpoint = SocketAddr::new(external_ip, mapping.external_port().get());
            }
        }
        Ok(())
    }

    async fn remove(self) {
        match self {
            Self::Upnp {
                gateway,
                external_endpoint,
                ..
            } => {
                if let Err(error) = gateway
                    .remove_port(igd_next::PortMappingProtocol::TCP, external_endpoint.port())
                    .await
                {
                    tracing::debug!(
                        external_endpoint = %external_endpoint,
                        %error,
                        "could not remove direct UPnP port mapping"
                    );
                }
            }
            Self::CrabNat { mapping, .. } => {
                if let Err((error, mapping)) = mapping.try_drop().await {
                    tracing::debug!(
                        gateway = ?mapping.gateway(),
                        external_port = %mapping.external_port(),
                        %error,
                        "could not remove direct NAT-PMP/PCP port mapping"
                    );
                }
            }
        }
    }
}

async fn try_direct_port_mapping(
    bind: SocketAddr,
    config: DirectPortMappingConfig,
) -> anyhow::Result<Option<DirectPortMappingLease>> {
    let mut last_error = None;
    match (config.enable_upnp, config.enable_natpmp_pcp) {
        (true, true) => {
            let upnp = try_direct_upnp_port_mapping(bind);
            let natpmp = try_direct_natpmp_pcp_port_mapping(bind);
            tokio::pin!(upnp);
            tokio::pin!(natpmp);
            let mut upnp_done = false;
            let mut natpmp_done = false;
            while !upnp_done || !natpmp_done {
                tokio::select! {
                    res = &mut upnp, if !upnp_done => {
                        upnp_done = true;
                        match res {
                            Ok(Some(mapping)) => return Ok(Some(mapping)),
                            Ok(None) => {}
                            Err(err) => last_error = Some(err),
                        }
                    }
                    res = &mut natpmp, if !natpmp_done => {
                        natpmp_done = true;
                        match res {
                            Ok(Some(mapping)) => return Ok(Some(mapping)),
                            Ok(None) => {}
                            Err(err) => last_error = Some(err),
                        }
                    }
                }
            }
        }
        (true, false) => match try_direct_upnp_port_mapping(bind).await {
            Ok(Some(mapping)) => return Ok(Some(mapping)),
            Ok(None) => {}
            Err(err) => last_error = Some(err),
        },
        (false, true) => match try_direct_natpmp_pcp_port_mapping(bind).await {
            Ok(Some(mapping)) => return Ok(Some(mapping)),
            Ok(None) => {}
            Err(err) => last_error = Some(err),
        },
        (false, false) => {}
    }
    if let Some(error) = last_error {
        Err(error)
    } else {
        Ok(None)
    }
}

async fn try_direct_upnp_port_mapping(
    bind: SocketAddr,
) -> anyhow::Result<Option<DirectPortMappingLease>> {
    let local_endpoints = direct_port_mapping_local_endpoints(bind);
    if local_endpoints.is_empty() {
        tracing::debug!(%bind, "no local IPv4 address available for direct UPnP mapping");
        return Ok(None);
    }

    let mut search_options = igd_next::SearchOptions::default();
    search_options.timeout = Some(Duration::from_secs(5));
    search_options.single_search_timeout = Some(Duration::from_secs(2));
    let gateway = igd_next::aio::tokio::search_gateway(search_options).await?;
    let external_ip = gateway.get_external_ip().await?;
    if !is_public_endpoint_ip(&external_ip) {
        tracing::debug!(%external_ip, "direct UPnP gateway external address is not public");
        return Ok(None);
    }

    for local_endpoint in local_endpoints {
        match gateway
            .add_port(
                igd_next::PortMappingProtocol::TCP,
                bind.port(),
                local_endpoint,
                DIRECT_PORT_MAPPING_LEASE_SECONDS,
                DIRECT_PORT_MAPPING_DESCRIPTION,
            )
            .await
        {
            Ok(()) => {
                return Ok(Some(DirectPortMappingLease::Upnp {
                    gateway,
                    local_endpoint,
                    external_endpoint: SocketAddr::new(external_ip, bind.port()),
                }));
            }
            Err(error) => {
                tracing::debug!(
                    %local_endpoint,
                    %error,
                    "could not map direct UPnP port with matching external port"
                );
            }
        }

        match gateway
            .add_any_port(
                igd_next::PortMappingProtocol::TCP,
                local_endpoint,
                DIRECT_PORT_MAPPING_LEASE_SECONDS,
                DIRECT_PORT_MAPPING_DESCRIPTION,
            )
            .await
        {
            Ok(external_port) => {
                return Ok(Some(DirectPortMappingLease::Upnp {
                    gateway,
                    local_endpoint,
                    external_endpoint: SocketAddr::new(external_ip, external_port),
                }));
            }
            Err(error) => {
                tracing::debug!(
                    %local_endpoint,
                    %error,
                    "could not map direct UPnP port with router-selected external port"
                );
            }
        }
    }

    Ok(None)
}

async fn try_direct_natpmp_pcp_port_mapping(
    bind: SocketAddr,
) -> anyhow::Result<Option<DirectPortMappingLease>> {
    let Some((gateway, local_endpoint)) = direct_natpmp_pcp_gateway_and_local_endpoint(bind)?
    else {
        return Ok(None);
    };

    let internal_port = match std::num::NonZeroU16::new(bind.port()) {
        Some(port) => port,
        None => return Ok(None),
    };
    let mapping = match crab_nat::PortMapping::new(
        gateway.into(),
        local_endpoint.ip(),
        crab_nat::InternetProtocol::Tcp,
        internal_port,
        crab_nat::PortMappingOptions {
            external_port: Some(internal_port),
            lifetime_seconds: Some(DIRECT_PORT_MAPPING_LEASE_SECONDS),
            ..Default::default()
        },
    )
    .await
    {
        Ok(mapping) => mapping,
        Err(error) => {
            tracing::debug!(%error, %bind, "direct NAT-PMP/PCP port mapping failed");
            return Ok(None);
        }
    };

    let external_ip = direct_natpmp_pcp_external_ip(gateway, &mapping).await?;
    if !is_public_endpoint_ip(&external_ip) {
        tracing::debug!(%external_ip, "direct NAT-PMP/PCP gateway external address is not public");
        let _ = mapping.try_drop().await;
        return Ok(None);
    }

    let external_endpoint = SocketAddr::new(external_ip, mapping.external_port().get());
    Ok(Some(DirectPortMappingLease::CrabNat {
        mapping,
        local_endpoint,
        external_endpoint,
    }))
}

fn direct_natpmp_pcp_gateway_and_local_endpoint(
    bind: SocketAddr,
) -> anyhow::Result<Option<(IpAddr, SocketAddr)>> {
    let interface = match default_net::get_default_interface() {
        Ok(interface) => interface,
        Err(error) => {
            tracing::debug!(%error, "could not determine default interface for NAT-PMP/PCP");
            return Ok(None);
        }
    };
    let gateway = match interface
        .gateway
        .map(|gateway| gateway.ip_addr)
        .or_else(|| {
            default_net::get_default_gateway()
                .ok()
                .map(|gateway| gateway.ip_addr)
        }) {
        Some(gateway) => gateway,
        None => {
            tracing::debug!("could not determine default gateway for NAT-PMP/PCP");
            return Ok(None);
        }
    };

    let local_ip = match gateway {
        IpAddr::V4(_) => interface
            .ipv4
            .iter()
            .map(|net| IpAddr::V4(net.addr))
            .find(is_usable_mapping_ip),
        IpAddr::V6(_) => interface
            .ipv6
            .iter()
            .map(|net| IpAddr::V6(net.addr))
            .find(is_usable_mapping_ip),
    };

    let Some(local_ip) = local_ip else {
        tracing::debug!(%gateway, "could not determine local address for NAT-PMP/PCP");
        return Ok(None);
    };

    let local_endpoint = if bind.ip().is_unspecified() {
        SocketAddr::new(local_ip, bind.port())
    } else if bind.ip().is_ipv4() == local_ip.is_ipv4() && is_usable_mapping_ip(&bind.ip()) {
        bind
    } else {
        tracing::debug!(%bind, %gateway, "bind address does not match default gateway family for NAT-PMP/PCP");
        return Ok(None);
    };

    Ok(Some((gateway, local_endpoint)))
}

async fn direct_natpmp_pcp_external_ip(
    gateway: IpAddr,
    mapping: &crab_nat::PortMapping,
) -> anyhow::Result<IpAddr> {
    match mapping.mapping_type() {
        crab_nat::PortMappingType::Pcp { external_ip, .. } => Ok(external_ip),
        crab_nat::PortMappingType::NatPmp => match gateway {
            IpAddr::V4(gateway) => Ok(IpAddr::V4(
                crab_nat::natpmp::external_address(IpAddr::V4(gateway).into(), None).await?,
            )),
            IpAddr::V6(_) => anyhow::bail!("NAT-PMP requires an IPv4 gateway"),
        },
    }
}

async fn maintain_direct_port_mapping(
    mut mapping: DirectPortMappingLease,
    sender: &watch::Sender<Vec<SocketAddr>>,
) {
    loop {
        tokio::select! {
            _ = sender.closed() => {
                mapping.remove().await;
                return;
            }
            _ = time::sleep(DIRECT_PORT_MAPPING_RENEW_AFTER) => {}
        }

        if let Err(error) = mapping.renew().await {
            tracing::debug!(
                local_endpoint = %mapping.local_endpoint(),
                external_endpoint = %mapping.external_endpoint(),
                %error,
                "direct port mapping renewal failed"
            );
            let _ = sender.send(Vec::new());
            return;
        }
        tracing::debug!(
            local_endpoint = %mapping.local_endpoint(),
            external_endpoint = %mapping.external_endpoint(),
            protocol = mapping.label(),
            "direct port mapping renewed"
        );
    }
}

fn direct_port_mapping_local_endpoints(bind: SocketAddr) -> Vec<SocketAddr> {
    match bind.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => {
            let mut endpoints = local_ip_address::list_afinet_netifas()
                .map(|interfaces| {
                    interfaces
                        .into_iter()
                        .filter_map(|(_, ip)| match ip {
                            IpAddr::V4(ip) if is_usable_mapping_ipv4(&ip) => {
                                Some(SocketAddr::new(IpAddr::V4(ip), bind.port()))
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            endpoints.sort();
            endpoints.dedup();
            endpoints
        }
        IpAddr::V4(ip) if is_usable_mapping_ipv4(&ip) => vec![bind],
        _ => Vec::new(),
    }
}

fn is_usable_mapping_ipv4(ip: &Ipv4Addr) -> bool {
    !ip.is_unspecified()
        && !ip.is_loopback()
        && !ip.is_link_local()
        && !ip.is_multicast()
        && !ip.is_broadcast()
}

fn is_usable_mapping_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_usable_mapping_ipv4(ip),
        IpAddr::V6(ip) => {
            !ip.is_unspecified()
                && !ip.is_loopback()
                && !ip.is_unicast_link_local()
                && !ip.is_multicast()
        }
    }
}

fn is_public_endpoint_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !(ip.octets()[0] == 0
                || ip.is_private()
                || (ip.octets()[0] == 100 && (ip.octets()[1] & 0b1100_0000 == 0b0100_0000))
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || ip.is_multicast()
                || ip.is_broadcast()
                || (ip.octets()[0] & 240 == 240 && !ip.is_broadcast()))
        }
        IpAddr::V6(ip) => {
            !(ip.is_unspecified()
                || ip.is_loopback()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.is_multicast())
        }
    }
}
