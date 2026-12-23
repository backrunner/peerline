pub mod addresses;
#[cfg(feature = "desktop")]
pub mod airdrop;
mod archive_io;
#[cfg(feature = "desktop")]
pub mod ble;
pub mod direct;
#[cfg(feature = "desktop")]
pub mod discovery;
#[cfg(feature = "desktop")]
pub mod libp2p_transfer;
#[cfg(feature = "desktop")]
pub(crate) mod pkarr;
mod progress;
pub(crate) mod protocol;
pub mod rendezvous;
pub(crate) mod resume;
#[cfg(feature = "desktop")]
pub mod tunnel;

pub use direct::{
    AuthenticatedStreamSession, ReceivedTransfer, RecvAuth, RecvOptions, SendOptions, SentTransfer,
    bind_direct_listener, bind_direct_listener_with_window, connect_authenticated_direct,
    connect_authenticated_direct_probe, descriptor_for_archive, descriptor_for_plan, recv_once,
    recv_once_bound, send_direct, send_direct_probe, send_plan_direct, send_plan_direct_probe,
    send_prebuilt_direct, send_prebuilt_direct_probe,
};
#[cfg(feature = "desktop")]
pub use discovery::{
    Candidate, CandidateStream, DiscoveryConfig, Libp2pRendezvousPeer, RouteKind, WebRtcIceServer,
    discover_peer_candidates_stream, without_turn_ice_servers,
};
#[cfg(feature = "desktop")]
pub use libp2p_transfer::{
    DynamicRecvEndpoints, Libp2pReceiver, Libp2pRecvOptions, Libp2pSendOptions, Libp2pStreamIo,
    connect_authenticated_libp2p, recv_libp2p, send_libp2p, send_plan_libp2p, send_prebuilt_libp2p,
};
pub use peerline_rendezvous_model::{I2pEndpoint, PublicTunnelEndpoint, TorOnionEndpoint};
pub use rendezvous::RendezvousConfig;
#[cfg(feature = "desktop")]
pub use tunnel::{
    AuthenticatedTunnelSession, I2pForward, I2pSession, PublicTunnelProvider, bind_i2p_listener,
    bind_public_tunnel_listener, bind_tor_onion_listener, connect_authenticated_i2p,
    connect_authenticated_public_tunnel, connect_authenticated_tor_onion,
    create_i2p_stream_session, forward_i2p_to_listener, i2p_sam_available, normalize_i2p_url,
    normalize_public_tunnel_url, normalize_tor_onion_url, recv_i2p_bound, recv_public_tunnel_bound,
    recv_tor_onion_bound, send_plan_i2p, send_plan_public_tunnel, send_plan_tor_onion,
    send_prebuilt_i2p, send_prebuilt_public_tunnel, send_prebuilt_tor_onion, send_public_tunnel,
};
