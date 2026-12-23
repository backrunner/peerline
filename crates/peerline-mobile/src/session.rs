use anyhow::{Context, Result, ensure};
use peerline_core::{
    Compression, ConfigStore, DEFAULT_DIRECT_PORT, DEFAULT_DIRECT_PORT_WINDOW, HumanCode,
    HumanName, NodeId, PeerlineEvent, TransferId, TransferStage, direct_port_candidates,
    parse_ip_endpoint,
};
use peerline_net::{
    AuthenticatedStreamSession, RecvAuth, RecvOptions, RendezvousConfig, SendOptions, addresses,
    connect_authenticated_direct, connect_authenticated_direct_probe, descriptor_for_plan,
    direct::{TransferError, TransferErrorKind, recv_once_bound_with_storage},
    rendezvous::{RendezvousRegistrationGuard, discover_peer_descriptors},
};
use peerline_rendezvous_model::{PeerDescriptor, RENDEZVOUS_DESCRIPTOR_PROTOCOL_VERSION};
use peerline_transfer::TransferPlan;
use serde::{Deserialize, Serialize};
use std::{
    future::Future,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::JoinSet,
    time,
};

const MOBILE_ENDPOINT_STAGGER: Duration = Duration::from_millis(120);

#[derive(Deserialize)]
#[serde(tag = "role", rename_all = "lowercase")]
pub enum Request {
    Send {
        target: String,
        code: String,
        paths: Vec<PathBuf>,
        identity: PathBuf,
    },
    Receive {
        destination: PathBuf,
        storage: PathBuf,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Event {
    Stage { stage: &'static str },
    Pairing { name: HumanName, code: HumanCode },
    Addresses { addresses: Vec<SocketAddr> },
    Registration { available: bool },
    Progress { done: u64, total: u64 },
    Batch { files: usize, bytes: u64 },
    AttemptFailed { message: String },
    Failure { message: String },
    Stopped,
}

type Emit<'a> = &'a dyn Fn(Event);
type Events = mpsc::UnboundedSender<PeerlineEvent>;

pub async fn run(
    request: Request,
    mut cancel: watch::Receiver<bool>,
    emit: Emit<'_>,
) -> Result<()> {
    if *cancel.borrow() {
        return Ok(());
    }
    match request {
        Request::Send {
            target,
            code,
            paths,
            identity,
        } => {
            let preparation = cancel.clone();
            tokio::select! {
                biased;
                _ = cancel.wait_for(|value| *value) => Ok(()),
                result = send(target, code, paths, identity, preparation, emit) => result,
            }
        }
        Request::Receive {
            destination,
            storage,
        } => receive(destination, storage, cancel, emit).await,
    }
}

async fn observe<T>(
    work: impl Future<Output = Result<T>>,
    mut events: mpsc::UnboundedReceiver<PeerlineEvent>,
    emit: Emit<'_>,
) -> Result<T> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            Some(event) = events.recv() => forward(event, emit),
            result = &mut work => {
                while let Ok(event) = events.try_recv() { forward(event, emit); }
                return result;
            }
        }
    }
}

fn forward(event: PeerlineEvent, emit: Emit<'_>) {
    match event {
        PeerlineEvent::TransferStarted {
            resume_offset,
            bytes,
            ..
        } => emit(Event::Progress {
            done: resume_offset,
            total: bytes,
        }),
        PeerlineEvent::Progress {
            bytes_done,
            bytes_total,
            ..
        } => emit(Event::Progress {
            done: bytes_done,
            total: bytes_total,
        }),
        PeerlineEvent::StageChanged(stage) => {
            let label = match stage {
                TransferStage::Connecting(_) => "connecting",
                TransferStage::Authenticating => "authenticating",
                TransferStage::ReceivingManifest | TransferStage::Transferring => "transferring",
                TransferStage::Verifying => "verifying",
                TransferStage::Failed(message) => {
                    emit(Event::AttemptFailed { message });
                    return;
                }
                _ => return,
            };
            emit(Event::Stage { stage: label });
        }
        _ => {}
    }
}

async fn send(
    target: String,
    code: String,
    paths: Vec<PathBuf>,
    identity: PathBuf,
    cancel: watch::Receiver<bool>,
    emit: Emit<'_>,
) -> Result<()> {
    ensure!(!paths.is_empty(), "Choose at least one file or folder");
    let code = HumanCode::parse(code.trim()).context("Invalid pairing code")?;
    let target = target.trim().to_string();
    let exact = target.parse::<SocketAddr>().is_ok();
    let compression = Compression::Auto;

    // Prepare the lightweight cut-through `TransferPlan` in parallel with discovery.
    let plan_task = tokio::task::spawn_blocking(move || {
        TransferPlan::prepare_checked(&paths, compression, || {
            ensure!(!*cancel.borrow(), "Transfer cancelled");
            Ok(())
        })
    });

    let lookup_future = async {
        if let Some(endpoint) = parse_ip_endpoint(&target) {
            ensure!(
                endpoint.port() != 0 && !endpoint.ip().is_unspecified(),
                "Enter the receiver's network address and port"
            );
            Ok::<_, anyhow::Error>((None, vec![endpoint]))
        } else {
            emit(Event::Stage {
                stage: "discovering",
            });
            let name = HumanName::parse(&target).context("Enter a Peerline name or IP address")?;
            let config = RendezvousConfig::default();
            ensure!(
                config.is_available(),
                "Name lookup is unavailable in this build. Enter the receiver's IP address."
            );
            let records = discover_peer_descriptors(&name, &code, &config).await?;
            let endpoints = addresses::rendezvous_candidates(&records);
            ensure!(
                !endpoints.is_empty(),
                "No reachable address for this name and code. Check the pairing details or enter the receiver's IP address."
            );
            Ok((Some(name), endpoints))
        }
    };

    let (lookup_res, plan_res) = tokio::join!(lookup_future, plan_task);
    let (name, endpoints) = lookup_res?;
    let plan = plan_res??;

    let source_id = ConfigStore::new(identity).node_id()?;
    let transfer_id = TransferId::random();
    let probe_ports = name.is_none() && !exact;

    emit(Event::Stage {
        stage: "connecting",
    });
    let session = race_mobile_direct_endpoints(
        &endpoints,
        probe_ports,
        name.as_ref(),
        &code,
        source_id,
        &plan,
    )
    .await?;

    let (tx, rx) = mpsc::unbounded_channel();
    let descriptor = descriptor_for_plan(
        &SendOptions {
            endpoint: endpoints[0],
            name,
            code,
            source_id,
            paths: Vec::new(),
            compression,
            events: None,
        },
        &plan,
    );
    let events_opt = Some(tx);
    let sent = observe(
        session.transfer_plan(&plan, &events_opt, transfer_id, descriptor),
        rx,
        emit,
    )
    .await?;
    emit(Event::Batch {
        files: sent.files,
        bytes: sent.bytes,
    });
    Ok(())
}

async fn race_mobile_direct_endpoints(
    endpoints: &[SocketAddr],
    probe_ports: bool,
    name: Option<&HumanName>,
    code: &HumanCode,
    source_id: NodeId,
    plan: &TransferPlan,
) -> Result<AuthenticatedStreamSession<TcpStream>> {
    let base_descriptor = descriptor_for_plan(
        &SendOptions {
            endpoint: endpoints[0],
            name: name.cloned(),
            code: code.clone(),
            source_id,
            paths: Vec::new(),
            compression: plan.compression,
            events: None,
        },
        plan,
    );

    if endpoints.len() == 1 {
        return if probe_ports {
            connect_authenticated_direct_probe(endpoints[0], name, code, base_descriptor).await
        } else {
            connect_authenticated_direct(
                endpoints[0],
                name,
                code,
                base_descriptor,
                Some(plan.clone()),
            )
            .await
        }
        .context("No direct route available");
    }

    let mut join_set = JoinSet::new();
    let mut next_idx = 0usize;
    let mut in_flight = 0usize;
    let mut last_error: Option<anyhow::Error> = None;
    let mut fatal_error: Option<anyhow::Error> = None;

    let spawn_dial =
        |join_set: &mut JoinSet<anyhow::Result<AuthenticatedStreamSession<TcpStream>>>,
         endpoint: SocketAddr,
         is_first: bool| {
            let n = name.cloned();
            let c = code.clone();
            let d = base_descriptor.clone();
            let spec = is_first.then(|| plan.clone());
            join_set.spawn(async move {
                if probe_ports {
                    connect_authenticated_direct_probe(endpoint, n.as_ref(), &c, d).await
                } else {
                    connect_authenticated_direct(endpoint, n.as_ref(), &c, d, spec).await
                }
            });
        };

    spawn_dial(&mut join_set, endpoints[0], true);
    next_idx += 1;
    in_flight += 1;

    loop {
        if next_idx >= endpoints.len() && in_flight == 0 {
            break;
        }
        let stagger = time::sleep(MOBILE_ENDPOINT_STAGGER);
        tokio::pin!(stagger);

        tokio::select! {
            _ = &mut stagger, if next_idx < endpoints.len() => {
                let ep = endpoints[next_idx];
                next_idx += 1;
                in_flight += 1;
                spawn_dial(&mut join_set, ep, false);
            }
            Some(joined) = join_set.join_next(), if in_flight > 0 => {
                in_flight -= 1;
                match joined {
                    Ok(Ok(session)) => {
                        join_set.abort_all();
                        return Ok(session);
                    }
                    Ok(Err(error))
                        if error
                            .downcast_ref::<TransferError>()
                            .is_some_and(|e| e.kind() == TransferErrorKind::Fatal) =>
                    {
                        fatal_error.get_or_insert(error);
                        if in_flight == 0 && next_idx < endpoints.len() {
                            let ep = endpoints[next_idx];
                            next_idx += 1;
                            in_flight += 1;
                            spawn_dial(&mut join_set, ep, false);
                        }
                    }
                    Ok(Err(error)) => {
                        last_error = Some(error);
                        if in_flight == 0 && next_idx < endpoints.len() {
                            let ep = endpoints[next_idx];
                            next_idx += 1;
                            in_flight += 1;
                            spawn_dial(&mut join_set, ep, false);
                        }
                    }
                    Err(join_err) => {
                        last_error = Some(join_err.into());
                    }
                }
            }
        }
    }

    Err(fatal_error
        .or(last_error)
        .context("No direct route available")?)
}

async fn listener() -> Result<(TcpListener, bool)> {
    // A dual-stack socket can advertise both families on the same port.
    for port in direct_port_candidates(DEFAULT_DIRECT_PORT, DEFAULT_DIRECT_PORT_WINDOW) {
        let bound = (|| -> std::io::Result<_> {
            use socket2::{Domain, Protocol, Socket, Type};
            let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
            socket.set_only_v6(false)?;
            socket.set_tcp_nodelay(true)?;
            socket.set_nonblocking(true)?;
            socket.bind(&SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), port).into())?;
            socket.listen(32)?;
            TcpListener::from_std(socket.into())
        })();
        if let Ok(listener) = bound {
            return Ok((listener, true));
        }
    }
    let (listener, _) =
        peerline_net::bind_direct_listener(([0, 0, 0, 0], DEFAULT_DIRECT_PORT).into()).await?;
    Ok((listener, false))
}

fn advertised_addresses(bind: SocketAddr, dual_stack: bool) -> Vec<SocketAddr> {
    addresses::direct_endpoints(bind, false)
        .into_iter()
        .filter(|address| dual_stack || matches!(address.ip(), IpAddr::V4(_)))
        .collect()
}

async fn receive(
    destination: PathBuf,
    storage: PathBuf,
    mut cancel: watch::Receiver<bool>,
    emit: Emit<'_>,
) -> Result<()> {
    std::fs::create_dir_all(&destination)?;
    let (listener, dual_stack) = listener().await.context("Unable to open a receive port")?;
    let bind = listener.local_addr()?;
    let name = HumanName::generate();
    let code = HumanCode::generate();
    let auth = RecvAuth::prewarm(name.clone(), code.clone());
    let config = RendezvousConfig::default();
    let peer_id = libp2p_identity::PeerId::random().to_string();
    let mut addresses = advertised_addresses(bind, dual_stack);
    let descriptor = |addresses: &[SocketAddr]| PeerDescriptor {
        protocol_version: RENDEZVOUS_DESCRIPTOR_PROTOCOL_VERSION,
        peer_id: peer_id.clone(),
        direct_endpoints: addresses.iter().map(ToString::to_string).collect(),
        libp2p_endpoints: vec![],
        public_endpoints: vec![],
        tor_endpoints: vec![],
        i2p_endpoints: vec![],
        published_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
    };
    let mut guard = RendezvousRegistrationGuard::new(
        name.clone(),
        code.clone(),
        descriptor(&addresses),
        config,
    );
    let mut registration = guard.registration();
    emit(Event::Pairing {
        name: name.clone(),
        code: code.clone(),
    });
    emit(Event::Addresses {
        addresses: addresses.clone(),
    });
    if let Some(available) = *registration.borrow_and_update() {
        emit(Event::Registration { available });
    }
    let mut changes = time::interval(Duration::from_secs(5));
    let result = 'session: loop {
        let (tx, rx): (Events, _) = mpsc::unbounded_channel();
        let options = RecvOptions {
            name: name.clone(),
            code: code.clone(),
            bind,
            destination: destination.clone(),
            overwrite: false,
            events: Some(tx),
            auth: Some(auth.clone()),
        };
        let transfer = observe(
            recv_once_bound_with_storage(&listener, &options, &storage),
            rx,
            emit,
        );
        tokio::pin!(transfer);
        loop {
            tokio::select! {
                biased;
                _ = cancel.wait_for(|value| *value) => break 'session Ok(()),
                result = &mut transfer => match result {
                    Ok(batch) => { emit(Event::Batch { files: batch.files, bytes: batch.bytes }); break; }
                    Err(error) => break 'session Err(error),
                },
                Ok(()) = registration.changed() => {
                    if let Some(available) = *registration.borrow_and_update() { emit(Event::Registration { available }); }
                }
                _ = changes.tick() => {
                    let updated = advertised_addresses(bind, dual_stack);
                    if updated != addresses {
                        addresses = updated;
                        guard.update_descriptor(descriptor(&addresses));
                        emit(Event::Addresses { addresses: addresses.clone() });
                    }
                }
            }
        }
    };
    drop(listener);
    guard.unregister().await;
    result
}
