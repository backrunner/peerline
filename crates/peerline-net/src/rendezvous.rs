use base64::{Engine as _, engine::general_purpose::STANDARD};
use peerline_core::{HumanCode, HumanName, NameCode};
use peerline_rendezvous_model::{
    HEADER_SIGNATURE, HEADER_TIMESTAMP, HEADER_VERSION, PeerDescriptor,
    RENDEZVOUS_DEFAULT_KEEPALIVE_SECS, RENDEZVOUS_DEFAULT_MAX_TTL_SECS,
    RENDEZVOUS_DEFAULT_REGISTRATION_TTL_SECS, RENDEZVOUS_REGISTRATION_TOLERANCE_SECS,
    RendezvousDiscoverResponse, RendezvousRegisterRequest, RendezvousUnregisterResponse,
    request_path_and_query, sign_peerline_request,
};
use reqwest::Url;
use std::{
    fmt, fs,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

const DEFAULT_RENDEZVOUS_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RENDEZVOUS_TTL: Duration =
    Duration::from_secs(RENDEZVOUS_DEFAULT_REGISTRATION_TTL_SECS as u64);
const DEFAULT_RENDEZVOUS_KEEPALIVE: Duration =
    Duration::from_secs(RENDEZVOUS_DEFAULT_KEEPALIVE_SECS as u64);
const PEERLINE_RENDEZVOUS_HOST_ROOT: &str = "rendezvous.peerline.pwp.sh";
const PEERLINE_RENDEZVOUS_HOST_ALPHA: &str = "alpha.rendezvous.peerline.pwp.sh";
const PEERLINE_RENDEZVOUS_HOST_BETA: &str = "beta.rendezvous.peerline.pwp.sh";
const BUILD_CLIENT_IDENTITY_PEM: Option<&str> =
    option_env!("PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM");
const BUILD_CLIENT_IDENTITY_PEM_B64: Option<&str> =
    option_env!("PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM_B64");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReleaseChannel {
    Alpha,
    Beta,
    Stable,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RendezvousConfig {
    pub endpoints: Vec<Url>,
    pub auth_token: Option<String>,
    pub client_identity: Option<RendezvousClientIdentity>,
    pub request_timeout: Duration,
    pub registration_ttl: Duration,
    pub registration_keepalive: Duration,
}

#[derive(Clone, PartialEq, Eq)]
pub enum RendezvousClientIdentity {
    PemBundle(Vec<u8>),
    PemPath(PathBuf),
}

impl fmt::Debug for RendezvousClientIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PemBundle(_) => f.write_str("PemBundle(<redacted>)"),
            Self::PemPath(path) => f.debug_tuple("PemPath").field(path).finish(),
        }
    }
}

impl RendezvousConfig {
    pub fn is_available(&self) -> bool {
        !usable_endpoints(self).is_empty()
    }

    pub fn disabled() -> Self {
        Self {
            endpoints: Vec::new(),
            auth_token: None,
            client_identity: None,
            request_timeout: DEFAULT_RENDEZVOUS_TIMEOUT,
            registration_ttl: DEFAULT_RENDEZVOUS_TTL,
            registration_keepalive: DEFAULT_RENDEZVOUS_KEEPALIVE,
        }
    }
}

impl Default for RendezvousConfig {
    fn default() -> Self {
        let endpoints = rendezvous_endpoints_from_env().unwrap_or_else(|| {
            vec![
                Url::parse(default_rendezvous_endpoint()).expect("default rendezvous URL is valid"),
            ]
        });
        let client_identity = client_identity_from_env();
        if endpoints.iter().any(is_default_private_endpoint) && client_identity.is_none() {
            tracing::warn!(
                "default rendezvous endpoint requires a runtime or build-time rendezvous client identity"
            );
        }

        let registration_ttl =
            env_duration_secs("PEERLINE_RENDEZVOUS_TTL_SECS").unwrap_or(DEFAULT_RENDEZVOUS_TTL);
        let registration_keepalive = normalize_registration_keepalive(
            registration_ttl,
            env_duration_secs("PEERLINE_RENDEZVOUS_KEEPALIVE_SECS")
                .unwrap_or(DEFAULT_RENDEZVOUS_KEEPALIVE),
        );

        Self {
            endpoints,
            auth_token: auth_token_from_env(),
            client_identity,
            request_timeout: env_duration_ms("PEERLINE_RENDEZVOUS_TIMEOUT_MS")
                .unwrap_or(DEFAULT_RENDEZVOUS_TIMEOUT),
            registration_ttl,
            registration_keepalive,
        }
    }
}

impl fmt::Debug for RendezvousConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RendezvousConfig")
            .field("endpoints", &self.endpoints)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "client_identity",
                &self.client_identity.as_ref().map(|_| "<redacted>"),
            )
            .field("request_timeout", &self.request_timeout)
            .field("registration_ttl", &self.registration_ttl)
            .field("registration_keepalive", &self.registration_keepalive)
            .finish()
    }
}

pub fn rendezvous_namespace(name: &HumanName, code: &HumanCode) -> String {
    NameCode::new(name.clone(), code.clone()).lookup_key().hex()
}

pub async fn publish_peer_descriptor(
    name: &HumanName,
    code: &HumanCode,
    descriptor: &PeerDescriptor,
    config: &RendezvousConfig,
) -> anyhow::Result<()> {
    register_descriptor(name, code, descriptor, config)
        .await
        .map(|_| ())
}

async fn register_descriptor(
    name: &HumanName,
    code: &HumanCode,
    descriptor: &PeerDescriptor,
    config: &RendezvousConfig,
) -> anyhow::Result<bool> {
    let usable_endpoints = usable_endpoints(config);
    if usable_endpoints.is_empty() {
        if config.endpoints.iter().any(is_default_private_endpoint)
            && config.client_identity.is_none()
        {
            tracing::debug!(
                "skipping private rendezvous endpoint because no client identity is configured"
            );
        }
        return Ok(false);
    }

    let namespace = rendezvous_namespace(name, code);
    let mut descriptor = descriptor.clone();
    descriptor.limit_http_endpoints();
    let request = RendezvousRegisterRequest {
        ttl_seconds: config
            .registration_ttl
            .as_secs()
            .clamp(1, u64::from(u32::MAX)) as u32,
        descriptor,
    };
    let body = serde_json::to_vec(&request)?;
    let http_client = client(config)?;
    register_descriptor_with_client(
        &http_client,
        &usable_endpoints,
        &namespace,
        &request,
        &body,
        config,
    )
    .await
}

async fn register_descriptor_with_client(
    http_client: &reqwest::Client,
    usable_endpoints: &[&Url],
    namespace: &str,
    request: &RendezvousRegisterRequest,
    body: &[u8],
    config: &RendezvousConfig,
) -> anyhow::Result<bool> {
    let mut tasks = tokio::task::JoinSet::new();
    for &endpoint in usable_endpoints {
        let endpoint = endpoint.clone();
        let url = namespace_url(&endpoint, namespace)?;
        let req = signed_request(http_client, config, "POST", url, body);
        let peer_id = request.descriptor.peer_id.clone();
        let ns = namespace.to_string();
        tasks.spawn(async move {
            match req.send().await {
                Ok(response) if response.status().is_success() => {
                    if response.status() == reqwest::StatusCode::CREATED {
                        tracing::info!(
                            endpoint = %endpoint,
                            namespace = %ns,
                            peer_id = %peer_id,
                            "rendezvous registration accepted"
                        );
                    } else {
                        tracing::info!(
                            endpoint = %endpoint,
                            namespace = %ns,
                            peer_id = %peer_id,
                            status = %response.status(),
                            "rendezvous registration refreshed"
                        );
                    }
                    true
                }
                Ok(response) => {
                    tracing::debug!(
                        status = %response.status(),
                        endpoint = %endpoint,
                        "rendezvous publish rejected"
                    );
                    false
                }
                Err(error) => {
                    tracing::debug!(%error, endpoint = %endpoint, "rendezvous publish failed");
                    false
                }
            }
        });
    }

    let mut published = 0usize;
    while let Some(joined) = tasks.join_next().await {
        if matches!(joined, Ok(true)) {
            published += 1;
        }
    }

    if published == 0 {
        tracing::warn!(namespace = %namespace, "no rendezvous endpoint accepted the registration");
    }

    Ok(published > 0)
}

pub fn publish_peer_descriptor_background(
    name: HumanName,
    code: HumanCode,
    descriptor: PeerDescriptor,
    config: RendezvousConfig,
) {
    std::mem::drop(tokio::spawn(async move {
        if let Err(error) = publish_peer_descriptor(&name, &code, &descriptor, &config).await {
            tracing::warn!(%error, "rendezvous registration failed");
        }
    }));
}

pub async fn unpublish_peer_descriptor(
    name: &HumanName,
    code: &HumanCode,
    peer_id: &str,
    config: &RendezvousConfig,
) -> anyhow::Result<()> {
    let usable_endpoints = usable_endpoints(config);
    if usable_endpoints.is_empty() {
        return Ok(());
    }

    let namespace = rendezvous_namespace(name, code);
    let client = client(config)?;
    let mut accepted = 0usize;
    let mut removed = 0u32;

    for endpoint in usable_endpoints {
        let mut url = namespace_url(endpoint, &namespace)?;
        url.query_pairs_mut().append_pair("peer_id", peer_id);
        match signed_request(&client, config, "DELETE", url, &[])
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                accepted += 1;
                match response.json::<RendezvousUnregisterResponse>().await {
                    Ok(payload) => {
                        removed = removed.saturating_add(payload.removed);
                    }
                    Err(error) => {
                        tracing::debug!(
                            %error,
                            endpoint = %endpoint,
                            "invalid rendezvous unregister payload"
                        );
                    }
                }
            }
            Ok(response) => {
                tracing::debug!(
                    status = %response.status(),
                    endpoint = %endpoint,
                    "rendezvous unregister rejected"
                );
            }
            Err(error) => {
                tracing::debug!(%error, endpoint = %endpoint, "rendezvous unregister failed");
            }
        }
    }

    if accepted > 0 {
        tracing::info!(
            namespace = %namespace,
            peer_id = %peer_id,
            removed = removed,
            "rendezvous registration removed"
        );
    }

    Ok(())
}

#[derive(Debug)]
pub struct RendezvousRegistrationGuard {
    name: HumanName,
    code: HumanCode,
    peer_id: String,
    config: RendezvousConfig,
    active: bool,
    descriptor_tx: Option<watch::Sender<PeerDescriptor>>,
    keepalive: Option<JoinHandle<()>>,
    registration: watch::Receiver<Option<bool>>,
}

impl RendezvousRegistrationGuard {
    pub fn new(
        name: HumanName,
        code: HumanCode,
        descriptor: PeerDescriptor,
        config: RendezvousConfig,
    ) -> Self {
        let peer_id = descriptor.peer_id.clone();
        let (descriptor_tx, descriptor_rx) = watch::channel(descriptor);
        let available = config.is_available();
        let (registration_tx, registration) =
            watch::channel(if available { None } else { Some(false) });
        let keepalive = available.then(|| {
            tokio::spawn(run_registration_keepalive(
                name.clone(),
                code.clone(),
                config.clone(),
                descriptor_rx,
                registration_tx,
            ))
        });

        Self {
            name,
            code,
            peer_id,
            config,
            active: true,
            descriptor_tx: Some(descriptor_tx),
            keepalive,
            registration,
        }
    }

    /// None while the first registration is pending, then whether any service accepted it.
    pub fn registration(&self) -> watch::Receiver<Option<bool>> {
        self.registration.clone()
    }

    pub fn update_descriptor(&self, descriptor: PeerDescriptor) {
        if descriptor.peer_id != self.peer_id {
            tracing::warn!(
                current_peer_id = %self.peer_id,
                update_peer_id = %descriptor.peer_id,
                "ignoring rendezvous descriptor update for different peer"
            );
            return;
        }
        if let Some(sender) = &self.descriptor_tx {
            let _ = sender.send(descriptor);
        }
    }

    pub async fn unregister(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        if let Some(handle) = self.abort_keepalive() {
            let _ = handle.await;
        }
        if let Err(error) =
            unpublish_peer_descriptor(&self.name, &self.code, &self.peer_id, &self.config).await
        {
            tracing::debug!(%error, peer_id = %self.peer_id, "rendezvous unregister failed");
        }
    }

    fn abort_keepalive(&mut self) -> Option<JoinHandle<()>> {
        self.descriptor_tx.take();
        let handle = self.keepalive.take()?;
        handle.abort();
        Some(handle)
    }
}

impl Drop for RendezvousRegistrationGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let _ = self.abort_keepalive();
        let name = self.name.clone();
        let code = self.code.clone();
        let peer_id = self.peer_id.clone();
        let config = self.config.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            std::mem::drop(handle.spawn(async move {
                if let Err(error) =
                    unpublish_peer_descriptor(&name, &code, &peer_id, &config).await
                {
                    tracing::debug!(%error, peer_id = %peer_id, "rendezvous drop unregister failed");
                }
            }));
        }
    }
}

async fn run_registration_keepalive(
    name: HumanName,
    code: HumanCode,
    config: RendezvousConfig,
    mut descriptor_rx: watch::Receiver<PeerDescriptor>,
    registration: watch::Sender<Option<bool>>,
) {
    let shared_client = match client(&config) {
        Ok(c) => Some(c),
        Err(error) => {
            tracing::warn!(%error, "could not build rendezvous HTTP client");
            None
        }
    };
    let namespace = rendezvous_namespace(&name, &code);
    let mut interval = time::interval(registration_keepalive_interval(&config));
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            changed = descriptor_rx.changed() => {
                if changed.is_err() { break; }
            }
        }
        let mut descriptor = descriptor_rx.borrow_and_update().clone();
        let registered = if let Some(http_client) = shared_client.as_ref() {
            let endpoints = usable_endpoints(&config);
            if endpoints.is_empty() {
                false
            } else {
                descriptor.limit_http_endpoints();
                let request = RendezvousRegisterRequest {
                    ttl_seconds: config
                        .registration_ttl
                        .as_secs()
                        .clamp(1, u64::from(u32::MAX)) as u32,
                    descriptor,
                };
                match serde_json::to_vec(&request) {
                    Ok(body) => match register_descriptor_with_client(
                        http_client,
                        &endpoints,
                        &namespace,
                        &request,
                        &body,
                        &config,
                    )
                    .await
                    {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            tracing::warn!(%error, "rendezvous registration refresh failed");
                            false
                        }
                    },
                    Err(error) => {
                        tracing::warn!(%error, "rendezvous registration serialization failed");
                        false
                    }
                }
            }
        } else {
            false
        };
        registration.send_replace(Some(registered));
    }
}

pub async fn discover_peer_descriptors(
    name: &HumanName,
    code: &HumanCode,
    config: &RendezvousConfig,
) -> anyhow::Result<Vec<PeerDescriptor>> {
    let usable_endpoints = usable_endpoints(config);
    if usable_endpoints.is_empty() {
        if config.endpoints.iter().any(is_default_private_endpoint)
            && config.client_identity.is_none()
        {
            tracing::debug!(
                "skipping private rendezvous endpoint because no client identity is configured"
            );
        }
        return Ok(Vec::new());
    }

    let namespace = rendezvous_namespace(name, code);
    let client = client(config)?;
    let mut descriptors = Vec::new();
    let mut tasks = tokio::task::JoinSet::new();

    for endpoint in usable_endpoints {
        let endpoint = endpoint.clone();
        let url = namespace_url(&endpoint, &namespace)?;
        let req = signed_request(&client, config, "GET", url, &[]);
        tasks.spawn(async move {
            let response = match req.send().await {
                Ok(response) if response.status().is_success() => response,
                Ok(response) => {
                    tracing::debug!(
                        status = %response.status(),
                        endpoint = %endpoint,
                        "rendezvous discovery rejected"
                    );
                    return Vec::new();
                }
                Err(error) => {
                    tracing::debug!(%error, endpoint = %endpoint, "rendezvous discovery failed");
                    return Vec::new();
                }
            };
            match response.json::<RendezvousDiscoverResponse>().await {
                Ok(payload) => payload
                    .records
                    .into_iter()
                    .map(|record| record.descriptor)
                    .collect(),
                Err(error) => {
                    tracing::debug!(%error, endpoint = %endpoint, "invalid rendezvous discovery payload");
                    Vec::new()
                }
            }
        });
    }

    while let Some(joined) = tasks.join_next().await {
        if let Ok(found) = joined {
            descriptors.extend(found);
        }
    }

    descriptors.sort_by_key(|descriptor| {
        (
            descriptor.published_unix_ms,
            descriptor.libp2p_endpoints.len(),
            descriptor.peer_id.clone(),
        )
    });
    descriptors.reverse();
    descriptors.dedup_by(|left, right| left.peer_id == right.peer_id);
    Ok(descriptors)
}

fn client(config: &RendezvousConfig) -> anyhow::Result<reqwest::Client> {
    static DEFAULT_CLIENT_CACHE: std::sync::OnceLock<
        std::sync::Mutex<Option<(RendezvousConfig, reqwest::Client)>>,
    > = std::sync::OnceLock::new();

    if !matches!(
        config.client_identity,
        Some(RendezvousClientIdentity::PemPath(_))
    ) {
        let cache = DEFAULT_CLIENT_CACHE.get_or_init(|| std::sync::Mutex::new(None));
        if let Ok(guard) = cache.lock()
            && let Some((cached_cfg, cached_client)) = guard.as_ref()
            && cached_cfg == config
        {
            return Ok(cached_client.clone());
        }
    }

    let mut builder = reqwest::Client::builder()
        .user_agent(format!("peerline/{}", env!("CARGO_PKG_VERSION")))
        .tcp_nodelay(true)
        .timeout(config.request_timeout);
    if let Some(identity) = &config.client_identity {
        builder = builder.identity(identity.load()?);
    }
    let built = builder.build()?;
    if !matches!(
        config.client_identity,
        Some(RendezvousClientIdentity::PemPath(_))
    ) {
        let cache = DEFAULT_CLIENT_CACHE.get_or_init(|| std::sync::Mutex::new(None));
        if let Ok(mut guard) = cache.lock() {
            *guard = Some((config.clone(), built.clone()));
        }
    }
    Ok(built)
}

fn namespace_url(base: &Url, namespace: &str) -> anyhow::Result<Url> {
    base.join(&format!("/v1/namespaces/{namespace}/registrations"))
        .map_err(Into::into)
}

fn signed_request(
    client: &reqwest::Client,
    config: &RendezvousConfig,
    method: &str,
    url: Url,
    body: &[u8],
) -> reqwest::RequestBuilder {
    let mut builder = match method {
        "POST" => client
            .post(url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .body(body.to_vec()),
        "GET" => client
            .get(url.clone())
            .header(reqwest::header::ACCEPT, "application/json"),
        "DELETE" => client.delete(url.clone()),
        _ => client.request(method.parse().expect("valid method"), url.clone()),
    };

    builder = builder.header(HEADER_VERSION, env!("CARGO_PKG_VERSION"));

    if let Some(token) = auth_token_for_request(config, &url) {
        let timestamp = now_unix_ms();
        let signature = sign_peerline_request(token, timestamp, method, &request_path(&url), body);
        builder = builder
            .header(HEADER_TIMESTAMP, timestamp.to_string())
            .header(HEADER_SIGNATURE, signature);
    }

    builder
}

fn request_path(url: &Url) -> String {
    request_path_and_query(url.path(), url.query())
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn rendezvous_endpoints_from_env() -> Option<Vec<Url>> {
    let raw = std::env::var("PEERLINE_RENDEZVOUS_URLS")
        .ok()
        .or_else(|| std::env::var("PEERLINE_RENDEZVOUS_URL").ok())?;
    let endpoints = raw
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .filter_map(|value| match Url::parse(value) {
            Ok(url) => Some(url),
            Err(error) => {
                tracing::warn!(%error, value, "ignoring invalid rendezvous URL");
                None
            }
        })
        .collect::<Vec<_>>();
    if endpoints.is_empty() {
        tracing::warn!(value = %raw, "rendezvous URL configuration produced no valid endpoints");
        None
    } else {
        tracing::debug!(
            count = endpoints.len(),
            "using configured rendezvous endpoints"
        );
        Some(endpoints)
    }
}

fn auth_token_from_env() -> Option<String> {
    std::env::var("PEERLINE_RENDEZVOUS_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty())
}

fn auth_token_for_request<'a>(config: &'a RendezvousConfig, _url: &Url) -> Option<&'a str> {
    config.auth_token.as_deref()
}

fn default_rendezvous_endpoint() -> &'static str {
    match release_channel_from_version(env!("CARGO_PKG_VERSION")) {
        ReleaseChannel::Alpha => "https://alpha.rendezvous.peerline.pwp.sh",
        ReleaseChannel::Beta => "https://beta.rendezvous.peerline.pwp.sh",
        ReleaseChannel::Stable => "https://rendezvous.peerline.pwp.sh",
    }
}

fn release_channel_from_version(version: &str) -> ReleaseChannel {
    let prerelease = version.split_once('-').map(|(_, suffix)| suffix);
    match prerelease.and_then(|suffix| suffix.split('.').next()) {
        Some("alpha") => ReleaseChannel::Alpha,
        Some("beta") => ReleaseChannel::Beta,
        _ => ReleaseChannel::Stable,
    }
}

fn client_identity_from_env() -> Option<RendezvousClientIdentity> {
    if let Ok(raw) = std::env::var("PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PEM")
        && let Some(pem) = pem_bundle_from_raw(&raw)
    {
        return Some(RendezvousClientIdentity::PemBundle(pem));
    }
    if let Ok(raw) = std::env::var("PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PATH") {
        let path = PathBuf::from(raw.trim());
        if !path.as_os_str().is_empty() {
            return Some(RendezvousClientIdentity::PemPath(path));
        }
    }
    if let Some(raw) = BUILD_CLIENT_IDENTITY_PEM
        && let Some(pem) = pem_bundle_from_raw(raw)
    {
        tracing::debug!("using build-time embedded rendezvous client identity");
        return Some(RendezvousClientIdentity::PemBundle(pem));
    }
    if let Some(raw) = BUILD_CLIENT_IDENTITY_PEM_B64
        && let Some(pem) = pem_bundle_from_base64(raw)
    {
        tracing::debug!("using build-time embedded base64 rendezvous client identity");
        return Some(RendezvousClientIdentity::PemBundle(pem));
    }
    None
}

fn pem_bundle_from_raw(raw: &str) -> Option<Vec<u8>> {
    let pem = raw.trim();
    if pem.is_empty() {
        None
    } else {
        Some(pem.as_bytes().to_vec())
    }
}

fn pem_bundle_from_base64(raw: &str) -> Option<Vec<u8>> {
    let encoded = raw.split_whitespace().collect::<String>();
    if encoded.is_empty() {
        return None;
    }
    match STANDARD.decode(encoded) {
        Ok(bytes) if !bytes.is_empty() => Some(bytes),
        Ok(_) => None,
        Err(error) => {
            tracing::warn!(%error, "ignoring invalid build-time rendezvous identity base64");
            None
        }
    }
}

fn is_default_private_endpoint(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some_and(is_peerline_private_host)
        && url.port_or_known_default() == Some(443)
}

fn is_peerline_private_host(host: &str) -> bool {
    matches!(
        host,
        PEERLINE_RENDEZVOUS_HOST_ROOT
            | PEERLINE_RENDEZVOUS_HOST_ALPHA
            | PEERLINE_RENDEZVOUS_HOST_BETA
    )
}

fn usable_endpoints(config: &RendezvousConfig) -> Vec<&Url> {
    config
        .endpoints
        .iter()
        .filter(|endpoint| {
            !is_default_private_endpoint(endpoint) || config.client_identity.is_some()
        })
        .collect()
}

impl RendezvousClientIdentity {
    fn load(&self) -> anyhow::Result<reqwest::Identity> {
        let pem = match self {
            Self::PemBundle(bytes) => bytes.clone(),
            Self::PemPath(path) => fs::read(path).map_err(|error| {
                anyhow::anyhow!("could not read rendezvous client identity: {error}")
            })?,
        };
        reqwest::Identity::from_pem(&pem)
            .map_err(|error| anyhow::anyhow!("invalid rendezvous client identity PEM: {error}"))
    }
}

fn env_duration_ms(name: &str) -> Option<Duration> {
    let raw = std::env::var(name).ok()?;
    let millis = raw.parse::<u64>().ok()?;
    Some(Duration::from_millis(millis))
}

fn env_duration_secs(name: &str) -> Option<Duration> {
    let raw = std::env::var(name).ok()?;
    let seconds = raw.parse::<u64>().ok()?;
    Some(Duration::from_secs(seconds))
}

fn registration_keepalive_interval(config: &RendezvousConfig) -> Duration {
    normalize_registration_keepalive(config.registration_ttl, config.registration_keepalive)
}

fn normalize_registration_keepalive(ttl: Duration, requested: Duration) -> Duration {
    let ttl_secs = ttl
        .min(Duration::from_secs(u64::from(
            RENDEZVOUS_DEFAULT_MAX_TTL_SECS,
        )))
        .as_secs()
        .max(1);
    let requested_secs = requested.as_secs().max(1);
    let tolerance_secs = if ttl_secs <= 1 {
        0
    } else {
        (ttl_secs / 2)
            .max(1)
            .min(u64::from(RENDEZVOUS_REGISTRATION_TOLERANCE_SECS))
    };
    let latest_refresh_secs = ttl_secs.saturating_sub(tolerance_secs).max(1);
    Duration::from_secs(requested_secs.min(latest_refresh_secs))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::mpsc,
    };

    #[test]
    fn default_rendezvous_endpoint_matches_release_channel() {
        let url = Url::parse(default_rendezvous_endpoint()).expect("valid rendezvous URL");

        match release_channel_from_version(env!("CARGO_PKG_VERSION")) {
            ReleaseChannel::Alpha => {
                assert_eq!(url.host_str(), Some(PEERLINE_RENDEZVOUS_HOST_ALPHA))
            }
            ReleaseChannel::Beta => assert_eq!(url.host_str(), Some(PEERLINE_RENDEZVOUS_HOST_BETA)),
            ReleaseChannel::Stable => {
                assert_eq!(url.host_str(), Some(PEERLINE_RENDEZVOUS_HOST_ROOT))
            }
        }

        assert!(is_default_private_endpoint(&url));
    }

    #[test]
    fn peerline_private_endpoints_are_identified_by_origin() {
        for host in [
            PEERLINE_RENDEZVOUS_HOST_ROOT,
            PEERLINE_RENDEZVOUS_HOST_ALPHA,
            PEERLINE_RENDEZVOUS_HOST_BETA,
        ] {
            let url = Url::parse(&format!("https://{host}/v1/namespaces/abc/registrations"))
                .expect("valid rendezvous URL");

            assert!(is_default_private_endpoint(&url));
        }

        assert!(!is_default_private_endpoint(
            &Url::parse("https://example.com/v1/namespaces/abc/registrations")
                .expect("valid rendezvous URL")
        ));
    }

    #[test]
    fn default_private_endpoint_is_skipped_without_client_identity() {
        let private = Url::parse(default_rendezvous_endpoint()).expect("valid rendezvous URL");
        let public = Url::parse("https://example.com").expect("valid rendezvous URL");
        let config = RendezvousConfig {
            endpoints: vec![private, public.clone()],
            auth_token: None,
            client_identity: None,
            request_timeout: DEFAULT_RENDEZVOUS_TIMEOUT,
            registration_ttl: DEFAULT_RENDEZVOUS_TTL,
            registration_keepalive: DEFAULT_RENDEZVOUS_KEEPALIVE,
        };

        assert_eq!(usable_endpoints(&config), vec![&public]);
    }

    #[test]
    fn default_keepalive_leaves_registration_tolerance() {
        let config = RendezvousConfig::disabled();

        assert_eq!(config.registration_ttl, Duration::from_secs(120));
        assert_eq!(
            registration_keepalive_interval(&config),
            Duration::from_secs(60)
        );
        assert_eq!(
            config
                .registration_ttl
                .saturating_sub(registration_keepalive_interval(&config)),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn oversized_keepalive_is_clamped_inside_ttl_tolerance() {
        assert_eq!(
            normalize_registration_keepalive(Duration::from_secs(120), Duration::from_secs(119)),
            Duration::from_secs(60)
        );
        assert_eq!(
            normalize_registration_keepalive(Duration::from_secs(30), Duration::from_secs(30)),
            Duration::from_secs(15)
        );
        assert_eq!(
            normalize_registration_keepalive(Duration::from_secs(2), Duration::from_secs(10)),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn keepalive_uses_server_default_ttl_cap_for_tolerance() {
        assert_eq!(
            normalize_registration_keepalive(Duration::from_secs(600), Duration::from_secs(500)),
            Duration::from_secs(120)
        );
    }

    #[test]
    fn build_time_identity_helpers_ignore_empty_values() {
        assert_eq!(pem_bundle_from_raw(" \n "), None);
        assert_eq!(pem_bundle_from_base64(" \n "), None);
    }

    #[test]
    fn build_time_identity_helper_decodes_base64_pem() {
        let pem = b"-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----";
        let encoded = STANDARD.encode(pem);

        assert_eq!(pem_bundle_from_base64(&encoded), Some(pem.to_vec()));
    }

    fn header_value<'a>(headers: &'a str, expected_name: &str) -> Option<&'a str> {
        headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find_map(|(name, value)| {
                name.eq_ignore_ascii_case(expected_name)
                    .then(|| value.trim())
            })
    }

    fn decode_chunked_body(bytes: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        let mut index = 0usize;
        while let Some(line_end) = bytes[index..]
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|position| index + position)
        {
            let line = String::from_utf8_lossy(&bytes[index..line_end]);
            let size = usize::from_str_radix(line.trim(), 16).unwrap_or_default();
            index = line_end + 2;
            if size == 0 || index + size > bytes.len() {
                break;
            }
            body.extend_from_slice(&bytes[index..index + size]);
            index = index + size + 2;
        }
        body
    }

    #[tokio::test]
    async fn registration_guard_publishes_descriptor_updates_immediately() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (request_tx, mut request_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let request_tx = request_tx.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buffer = [0u8; 1024];
                    loop {
                        let Ok(read) = socket.read(&mut buffer).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        let Some(header_end) = request
                            .windows(4)
                            .position(|window| window == b"\r\n\r\n")
                            .map(|position| position + 4)
                        else {
                            continue;
                        };
                        let headers = String::from_utf8_lossy(&request[..header_end]);
                        let body = if let Some(content_length) =
                            header_value(&headers, "content-length")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        {
                            let needed = header_end + content_length;
                            while request.len() < needed {
                                let Ok(read) = socket.read(&mut buffer).await else {
                                    return;
                                };
                                if read == 0 {
                                    return;
                                }
                                request.extend_from_slice(&buffer[..read]);
                            }
                            request[header_end..needed].to_vec()
                        } else if header_value(&headers, "transfer-encoding")
                            .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
                        {
                            while !request[header_end..]
                                .windows(5)
                                .any(|window| window == b"0\r\n\r\n")
                            {
                                let Ok(read) = socket.read(&mut buffer).await else {
                                    return;
                                };
                                if read == 0 {
                                    return;
                                }
                                request.extend_from_slice(&buffer[..read]);
                            }
                            decode_chunked_body(&request[header_end..])
                        } else {
                            Vec::new()
                        };
                        let _ = request_tx.send(body);
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 201 Created\r\ncontent-length: 2\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n{}",
                            )
                            .await;
                        return;
                    }
                });
            }
        });

        let name = HumanName::parse("river-mango-42").unwrap();
        let code = HumanCode::parse("rose-lime-iris-jade-1234").unwrap();
        let config = RendezvousConfig {
            endpoints: vec![endpoint],
            auth_token: None,
            client_identity: None,
            request_timeout: Duration::from_secs(2),
            registration_ttl: Duration::from_secs(120),
            registration_keepalive: Duration::from_secs(60),
        };
        let initial = PeerDescriptor {
            protocol_version: peerline_rendezvous_model::RENDEZVOUS_DESCRIPTOR_PROTOCOL_VERSION,
            peer_id: "12D3KooWJ6cigH96Q8ngveZkSjcVcs4ehcrgK9tSbMgCtwuvmn7T".into(),
            direct_endpoints: vec!["192.168.1.20:43117".into()],
            libp2p_endpoints: Vec::new(),
            public_endpoints: Vec::new(),
            tor_endpoints: Vec::new(),
            i2p_endpoints: Vec::new(),
            published_unix_ms: 1,
        };
        let updated = PeerDescriptor {
            direct_endpoints: (1..=12).map(|n| format!("192.168.1.{n}:43117")).collect(),
            public_endpoints: vec![peerline_rendezvous_model::PublicTunnelEndpoint {
                provider: "cloudflared".into(),
                url: "https://example.com/transfer".into(),
            }],
            published_unix_ms: 2,
            ..initial.clone()
        };

        let guard = RendezvousRegistrationGuard::new(name, code, initial.clone(), config);
        let request = time::timeout(Duration::from_secs(2), request_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let published = serde_json::from_slice::<RendezvousRegisterRequest>(&request)
            .unwrap()
            .descriptor;
        assert_eq!(published.direct_endpoints, initial.direct_endpoints);

        guard.update_descriptor(updated.clone());
        let request = time::timeout(Duration::from_secs(2), request_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let published = serde_json::from_slice::<RendezvousRegisterRequest>(&request)
            .unwrap()
            .descriptor;
        assert_eq!(published.public_endpoints, updated.public_endpoints);
        assert_eq!(
            published.direct_endpoints,
            updated.direct_endpoints[..peerline_rendezvous_model::MAX_DIRECT_ENDPOINTS]
        );

        drop(guard);
        server.abort();
    }
}
