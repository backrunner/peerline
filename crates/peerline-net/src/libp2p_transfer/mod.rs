mod behaviour;
mod codec;
mod descriptor;
mod receiver;
mod sender;
mod stream_behaviour;

#[cfg(test)]
mod tests;

use crate::{
    direct::RecvAuth,
    discovery::{DiscoveryConfig, WebRtcIceServer},
};
use peerline_core::{Compression, ConnectionRoute, HumanCode, HumanName, NodeId, PeerlineEvent};
use peerline_rendezvous_model::{I2pEndpoint, PublicTunnelEndpoint, TorOnionEndpoint};
use peerline_transfer::TransferPlan;
use std::{net::SocketAddr, path::PathBuf};

pub use receiver::Libp2pReceiver;
pub use sender::connect_authenticated_libp2p;
pub use stream_behaviour::Libp2pStreamIo;

pub(crate) const LIBP2P_STREAM_ROUTE_LABEL: &str = "libp2p-stream";

#[derive(Clone, Debug, Default)]
pub struct DynamicRecvEndpoints {
    pub public_tunnel_endpoints: Vec<PublicTunnelEndpoint>,
    pub tor_onion_endpoints: Vec<TorOnionEndpoint>,
    pub i2p_endpoints: Vec<I2pEndpoint>,
}

#[derive(Clone, Debug)]
pub struct Libp2pSendOptions {
    pub peer_id: libp2p::PeerId,
    pub addresses: Vec<libp2p::Multiaddr>,
    pub name: HumanName,
    pub code: HumanCode,
    pub source_id: NodeId,
    pub paths: Vec<PathBuf>,
    pub compression: Compression,
    pub route: ConnectionRoute,
    pub enable_upnp: bool,
    pub webrtc_ice_servers: Vec<WebRtcIceServer>,
    pub events: Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
}

#[derive(Clone, Debug)]
pub struct Libp2pRecvOptions {
    pub name: HumanName,
    pub code: HumanCode,
    pub direct_bind: SocketAddr,
    pub destination: PathBuf,
    pub overwrite: bool,
    pub discovery: DiscoveryConfig,
    pub public_tunnel_endpoints: Vec<PublicTunnelEndpoint>,
    pub tor_onion_endpoints: Vec<TorOnionEndpoint>,
    pub i2p_endpoints: Vec<I2pEndpoint>,
    pub events: Option<tokio::sync::mpsc::UnboundedSender<PeerlineEvent>>,
    pub auth: Option<RecvAuth>,
}

pub async fn send_libp2p(
    options: Libp2pSendOptions,
) -> anyhow::Result<crate::direct::SentTransfer> {
    sender::send_libp2p(options).await
}

pub async fn send_plan_libp2p(
    options: Libp2pSendOptions,
    plan: &TransferPlan,
    transfer_id: peerline_core::TransferId,
) -> anyhow::Result<crate::direct::SentTransfer> {
    sender::send_plan_libp2p(options, plan, transfer_id).await
}

pub async fn send_prebuilt_libp2p(
    options: Libp2pSendOptions,
    archive: impl std::borrow::Borrow<peerline_transfer::Archive>,
    transfer_id: peerline_core::TransferId,
) -> anyhow::Result<crate::direct::SentTransfer> {
    let archive = archive.borrow();
    sender::send_prebuilt_libp2p(options, archive, transfer_id).await
}

pub async fn recv_libp2p(
    options: Libp2pRecvOptions,
) -> anyhow::Result<crate::direct::ReceivedTransfer> {
    receiver::recv_libp2p(options).await
}
