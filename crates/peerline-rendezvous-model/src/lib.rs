use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};

pub const HEADER_TIMESTAMP: &str = "x-peerline-timestamp";
pub const HEADER_SIGNATURE: &str = "x-peerline-signature";
pub const HEADER_VERSION: &str = "x-peerline-version";
pub const RENDEZVOUS_DEFAULT_REGISTRATION_TTL_SECS: u32 = 120;
pub const RENDEZVOUS_DEFAULT_KEEPALIVE_SECS: u32 = 60;
pub const RENDEZVOUS_REGISTRATION_TOLERANCE_SECS: u32 =
    RENDEZVOUS_DEFAULT_REGISTRATION_TTL_SECS - RENDEZVOUS_DEFAULT_KEEPALIVE_SECS;
pub const RENDEZVOUS_DEFAULT_MAX_TTL_SECS: u32 =
    RENDEZVOUS_DEFAULT_REGISTRATION_TTL_SECS + RENDEZVOUS_REGISTRATION_TOLERANCE_SECS;
/// Schema version for rendezvous `PeerDescriptor` records.
///
/// This is independent from the transfer protocol version used by direct and
/// libp2p sessions.
pub const RENDEZVOUS_DESCRIPTOR_PROTOCOL_VERSION: u16 = 1;
pub const MAX_DIRECT_ENDPOINTS: usize = 8;
pub const MAX_LIBP2P_ENDPOINTS: usize = 24;
pub const MAX_PUBLIC_ENDPOINTS: usize = 8;
pub const MAX_TOR_ENDPOINTS: usize = 8;
pub const MAX_I2P_ENDPOINTS: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerDescriptor {
    pub protocol_version: u16,
    pub peer_id: String,
    pub direct_endpoints: Vec<String>,
    pub libp2p_endpoints: Vec<String>,
    #[serde(default)]
    pub public_endpoints: Vec<PublicTunnelEndpoint>,
    #[serde(default)]
    pub tor_endpoints: Vec<TorOnionEndpoint>,
    #[serde(default)]
    pub i2p_endpoints: Vec<I2pEndpoint>,
    pub published_unix_ms: u64,
}

impl PeerDescriptor {
    /// Preserve the sender's route order while fitting the HTTP service's limits.
    pub fn limit_http_endpoints(&mut self) {
        self.direct_endpoints.truncate(MAX_DIRECT_ENDPOINTS);
        self.libp2p_endpoints.truncate(MAX_LIBP2P_ENDPOINTS);
        self.public_endpoints.truncate(MAX_PUBLIC_ENDPOINTS);
        self.tor_endpoints.truncate(MAX_TOR_ENDPOINTS);
        self.i2p_endpoints.truncate(MAX_I2P_ENDPOINTS);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicTunnelEndpoint {
    pub provider: String,
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorOnionEndpoint {
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct I2pEndpoint {
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousRecord {
    pub sequence: u64,
    pub expires_unix_ms: u64,
    pub descriptor: PeerDescriptor,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousRegisterRequest {
    pub ttl_seconds: u32,
    pub descriptor: PeerDescriptor,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousRegisterResponse {
    pub cookie: u64,
    pub record: RendezvousRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousUnregisterResponse {
    pub removed: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousDiscoverRequest {
    pub after_cookie: Option<u64>,
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RendezvousDiscoverResponse {
    pub cookie: u64,
    pub records: Vec<RendezvousRecord>,
}

pub fn request_path_and_query(path: &str, query: Option<&str>) -> String {
    match query {
        Some(query) if !query.is_empty() => format!("{path}?{query}"),
        _ => path.to_string(),
    }
}

pub fn sign_peerline_request(
    token: &str,
    timestamp_ms: i64,
    method: &str,
    path_and_query: &str,
    body: &[u8],
) -> String {
    let key = blake3::hash(token.as_bytes());
    let mut hasher = blake3::Hasher::new_keyed(key.as_bytes());
    hasher.update(timestamp_ms.to_string().as_bytes());
    hasher.update(b"\n");
    hasher.update(method.as_bytes());
    hasher.update(b"\n");
    hasher.update(path_and_query.as_bytes());
    hasher.update(b"\n");
    hasher.update(body);
    URL_SAFE_NO_PAD.encode(hasher.finalize().as_bytes())
}

pub fn verify_peerline_request_signature(
    token: &str,
    timestamp_ms: i64,
    method: &str,
    path_and_query: &str,
    body: &[u8],
    signature: &str,
) -> bool {
    let expected = sign_peerline_request(token, timestamp_ms, method, path_and_query, body);
    constant_time_eq(expected.as_bytes(), signature.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }

    left.iter()
        .zip(right)
        .fold(0u8, |diff, (left, right)| diff | (left ^ right))
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peerline_request_signatures_roundtrip() {
        let signature = sign_peerline_request(
            "secret",
            1_778_342_400_000,
            "POST",
            "/v1/namespaces/abc/registrations?limit=10",
            br#"{"ok":true}"#,
        );

        assert!(verify_peerline_request_signature(
            "secret",
            1_778_342_400_000,
            "POST",
            "/v1/namespaces/abc/registrations?limit=10",
            br#"{"ok":true}"#,
            &signature,
        ));
        assert!(!verify_peerline_request_signature(
            "secret",
            1_778_342_400_000,
            "POST",
            "/v1/namespaces/abc/registrations?limit=10",
            br#"{"ok":false}"#,
            &signature,
        ));
    }
}
