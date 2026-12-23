use crate::protocol::LIBP2P_TRANSFER_STREAM_PROTOCOL;
use futures::task::AtomicWaker;
use libp2p::{
    Multiaddr, PeerId, Stream, StreamProtocol,
    core::{Endpoint, transport::PortUse, upgrade::ReadyUpgrade},
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, NotifyHandler, SubstreamProtocol, THandler, THandlerInEvent,
        THandlerOutEvent, ToSwarm,
        dial_opts::DialOpts,
        handler::{
            ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
        },
    },
};
use std::{
    collections::{HashMap, VecDeque},
    fmt, io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
    task::JoinHandle,
};

#[derive(Default)]
pub(crate) struct StreamKeepAlive {
    active_streams: AtomicUsize,
    waker: AtomicWaker,
}

impl StreamKeepAlive {
    fn acquire(self: &Arc<Self>) -> StreamLease {
        self.active_streams.fetch_add(1, Ordering::Relaxed);
        StreamLease(Arc::clone(self))
    }

    fn has_active_streams(&self) -> bool {
        self.active_streams.load(Ordering::Acquire) > 0
    }
}

pub(crate) struct StreamLease(Arc<StreamKeepAlive>);

impl fmt::Debug for StreamLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StreamLease")
    }
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        if self.0.active_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.waker.wake();
        }
    }
}

pub(crate) type OpenStreamResponse = Result<(Stream, StreamLease), String>;

#[derive(Default)]
pub(crate) struct StreamBehaviour {
    connected: HashMap<PeerId, Vec<ConnectionId>>,
    pending_dials: HashMap<PeerId, Vec<oneshot::Sender<OpenStreamResponse>>>,
    actions: VecDeque<ToSwarm<StreamBehaviourEvent, HandlerIn>>,
    waker: Option<Waker>,
}

#[derive(Debug)]
pub(crate) enum StreamBehaviourEvent {
    InboundStream {
        peer: PeerId,
        stream: Stream,
        lease: StreamLease,
    },
}

pub(crate) struct HandlerIn {
    tx: oneshot::Sender<OpenStreamResponse>,
}

impl fmt::Debug for HandlerIn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HandlerIn::OpenStream")
    }
}

#[derive(Debug)]
pub(crate) enum HandlerOut {
    InboundStream(Stream, StreamLease),
}

impl StreamBehaviour {
    pub(crate) fn open_stream(
        &mut self,
        peer: PeerId,
        addresses: Vec<Multiaddr>,
    ) -> oneshot::Receiver<OpenStreamResponse> {
        let (tx, rx) = oneshot::channel();
        if let Some(conn_id) = self
            .connected
            .get(&peer)
            .and_then(|conns| conns.first())
            .copied()
        {
            self.actions.push_back(ToSwarm::NotifyHandler {
                peer_id: peer,
                handler: NotifyHandler::One(conn_id),
                event: HandlerIn { tx },
            });
        } else {
            let entry = self.pending_dials.entry(peer).or_default();
            let first_waiter = entry.is_empty();
            entry.push(tx);
            if first_waiter {
                let opts = if addresses.is_empty() {
                    DialOpts::peer_id(peer).build()
                } else {
                    DialOpts::peer_id(peer)
                        .addresses(addresses)
                        .extend_addresses_through_behaviour()
                        .build()
                };
                self.actions.push_back(ToSwarm::Dial { opts });
            }
        }
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        rx
    }
}

impl NetworkBehaviour for StreamBehaviour {
    type ConnectionHandler = StreamHandler;
    type ToSwarm = StreamBehaviourEvent;

    fn handle_established_inbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        _peer: PeerId,
        _local_addr: &Multiaddr,
        _remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(StreamHandler::new(false))
    }

    fn handle_established_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        peer: PeerId,
        _addr: &Multiaddr,
        _role_override: Endpoint,
        _port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        let keep_alive = self.pending_dials.contains_key(&peer);
        Ok(StreamHandler::new(keep_alive))
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionEstablished(conn) => {
                self.connected
                    .entry(conn.peer_id)
                    .or_default()
                    .push(conn.connection_id);
                if let Some(waiters) = self.pending_dials.remove(&conn.peer_id) {
                    for tx in waiters {
                        self.actions.push_back(ToSwarm::NotifyHandler {
                            peer_id: conn.peer_id,
                            handler: NotifyHandler::One(conn.connection_id),
                            event: HandlerIn { tx },
                        });
                    }
                    if let Some(waker) = self.waker.take() {
                        waker.wake();
                    }
                }
            }
            FromSwarm::ConnectionClosed(closed) => {
                if let Some(conns) = self.connected.get_mut(&closed.peer_id) {
                    conns.retain(|&id| id != closed.connection_id);
                    if conns.is_empty() {
                        self.connected.remove(&closed.peer_id);
                    }
                }
            }
            FromSwarm::DialFailure(failed) => {
                if let Some(peer) = failed.peer_id
                    && !self.connected.contains_key(&peer)
                    && let Some(waiters) = self.pending_dials.remove(&peer)
                {
                    let msg = failed.error.to_string();
                    for tx in waiters {
                        let _ = tx.send(Err(msg.clone()));
                    }
                }
            }
            _ => {}
        }
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        _connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {
            HandlerOut::InboundStream(stream, lease) => {
                self.actions.push_back(ToSwarm::GenerateEvent(
                    StreamBehaviourEvent::InboundStream {
                        peer: peer_id,
                        stream,
                        lease,
                    },
                ));
                if let Some(waker) = self.waker.take() {
                    waker.wake();
                }
            }
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(action) = self.actions.pop_front() {
            return Poll::Ready(action);
        }
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

pub(crate) struct OutboundOpenToken {
    tx: oneshot::Sender<OpenStreamResponse>,
    lease: StreamLease,
}

impl fmt::Debug for OutboundOpenToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OutboundOpenToken")
    }
}

pub(crate) struct StreamHandler {
    pending_outbound: VecDeque<(oneshot::Sender<OpenStreamResponse>, StreamLease)>,
    pending_inbound: VecDeque<(Stream, StreamLease)>,
    keep_alive_until_opened: bool,
    keep_alive: Arc<StreamKeepAlive>,
    waker: Option<Waker>,
}

impl StreamHandler {
    fn new(keep_alive_until_opened: bool) -> Self {
        Self {
            pending_outbound: VecDeque::new(),
            pending_inbound: VecDeque::new(),
            keep_alive_until_opened,
            keep_alive: Arc::new(StreamKeepAlive::default()),
            waker: None,
        }
    }
}

impl ConnectionHandler for StreamHandler {
    type FromBehaviour = HandlerIn;
    type ToBehaviour = HandlerOut;
    type InboundProtocol = ReadyUpgrade<StreamProtocol>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = OutboundOpenToken;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol, Self::InboundOpenInfo> {
        SubstreamProtocol::new(
            ReadyUpgrade::new(StreamProtocol::new(LIBP2P_TRANSFER_STREAM_PROTOCOL)),
            (),
        )
    }

    fn connection_keep_alive(&self) -> bool {
        self.keep_alive_until_opened
            || !self.pending_outbound.is_empty()
            || !self.pending_inbound.is_empty()
            || self.keep_alive.has_active_streams()
    }

    fn on_behaviour_event(&mut self, event: Self::FromBehaviour) {
        let lease = self.keep_alive.acquire();
        self.pending_outbound.push_back((event.tx, lease));
        self.keep_alive_until_opened = false;
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<
            Self::InboundProtocol,
            Self::OutboundProtocol,
            Self::InboundOpenInfo,
            Self::OutboundOpenInfo,
        >,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol: stream,
                ..
            }) => {
                let lease = self.keep_alive.acquire();
                self.pending_inbound.push_back((stream, lease));
                if let Some(waker) = self.waker.take() {
                    waker.wake();
                }
            }
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: stream,
                info: OutboundOpenToken { tx, lease },
            }) => {
                let _ = tx.send(Ok((stream, lease)));
            }
            ConnectionEvent::DialUpgradeError(DialUpgradeError {
                info: OutboundOpenToken { tx, .. },
                error,
            }) => {
                let _ = tx.send(Err(error.to_string()));
            }
            _ => {}
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<
        ConnectionHandlerEvent<Self::OutboundProtocol, Self::OutboundOpenInfo, Self::ToBehaviour>,
    > {
        if let Some((stream, lease)) = self.pending_inbound.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(
                HandlerOut::InboundStream(stream, lease),
            ));
        }
        if let Some((tx, lease)) = self.pending_outbound.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(
                    ReadyUpgrade::new(StreamProtocol::new(LIBP2P_TRANSFER_STREAM_PROTOCOL)),
                    OutboundOpenToken { tx, lease },
                ),
            });
        }
        self.keep_alive.waker.register(cx.waker());
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Bridges `libp2p::Stream` (`futures::AsyncRead + AsyncWrite`) to `tokio::io::AsyncRead + AsyncWrite`,
/// holding the connection keep-alive lease and optional sender Swarm driver task.
pub struct Libp2pStreamIo {
    stream: Stream,
    _lease: StreamLease,
    driver: Option<JoinHandle<()>>,
}

impl Libp2pStreamIo {
    pub(crate) fn new(stream: Stream, lease: StreamLease, driver: Option<JoinHandle<()>>) -> Self {
        Self {
            stream,
            _lease: lease,
            driver,
        }
    }
}

impl Drop for Libp2pStreamIo {
    fn drop(&mut self) {
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
    }
}

impl AsyncRead for Libp2pStreamIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let unfilled = buf.initialize_unfilled();
        match futures::AsyncRead::poll_read(Pin::new(&mut self.stream), cx, unfilled) {
            Poll::Ready(Ok(n)) => {
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncWrite for Libp2pStreamIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures::AsyncWrite::poll_write(Pin::new(&mut self.stream), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures::AsyncWrite::poll_flush(Pin::new(&mut self.stream), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures::AsyncWrite::poll_close(Pin::new(&mut self.stream), cx)
    }
}
