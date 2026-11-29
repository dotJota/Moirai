//! Persistent bidirectional TCP. The smaller ID dials and pulls repair gaps.
mod diagnostics;
mod outbound;
use crate::{
    Config, PeerConfig,
    transport::{MAX_FRAME_BYTES, Packet, Transport},
};
pub use diagnostics::ConnectionDiagnostics;
use diagnostics::{TrafficClass, WriterCounters, tcp_state};
use outbound::{Command, Limits, Link, Outbound};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    io::{self, Read},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    sync::Arc,
    time::{Duration, Instant},
};

const MAGIC: &[u8; 4] = b"MRN1";

type Frame = Arc<[u8]>;

fn validate_frame(bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_FRAME_BYTES {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}

struct Connection {
    socket: TcpStream,
    link: Arc<Link>,
    token: u64,
    expected: Option<u16>,
    peer: Option<u16>,
    started: Instant,
    input: Vec<u8>,
}

impl Connection {
    fn new(
        socket: TcpStream,
        hello: Frame,
        expected: Option<u16>,
        token: u64,
        outbound: &Outbound,
    ) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
        socket2::SockRef::from(&socket).set_tcp_keepalive(
            &socket2::TcpKeepalive::new()
                .with_time(Duration::from_secs(2))
                .with_interval(Duration::from_secs(1))
                .with_retries(3),
        )?;
        let link = outbound.attach(token, &socket, hello)?;
        Ok(Self {
            socket,
            link,
            token,
            expected,
            peer: None,
            started: Instant::now(),
            input: Vec::new(),
        })
    }

    fn usable(&self) -> bool {
        !self.link.status.lock().unwrap().failed
    }

    fn close(self, outbound: &Outbound) -> (bool, WriterCounters) {
        let mut status = self.link.status.lock().unwrap();
        status.retired = true;
        let counters = status.metrics.snapshot(Instant::now()).0;
        let failed = status.failed;
        drop(status);
        outbound.detach(self.token);
        let _ = self.socket.shutdown(Shutdown::Both);
        (failed, counters)
    }

    fn poll(&mut self, local: u16, membership: &[u8], packets: &mut Vec<Packet>) -> io::Result<()> {
        if self.peer.is_none() && self.started.elapsed() > Duration::from_secs(2) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if let Some(error) = self.socket.take_error()? {
            return Err(error);
        }
        let mut buffer = [0; 8192];
        for _ in 0..16 {
            match self.socket.read(&mut buffer) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => self.input.extend_from_slice(&buffer[..n]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
            let mut consumed = 0;
            while self.input.len() - consumed >= 4 {
                let size =
                    u32::from_be_bytes(self.input[consumed..consumed + 4].try_into().unwrap())
                        as usize;
                if size == 0 || size > MAX_FRAME_BYTES {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                if self.input.len() - consumed < size + 4 {
                    break;
                }
                let bytes = &self.input[consumed + 4..consumed + 4 + size];
                if let Some(peer) = self.peer {
                    packets.push(Packet {
                        peer,
                        bytes: bytes.to_vec(),
                    });
                } else {
                    if bytes.len() != membership.len() + 6
                        || &bytes[..4] != MAGIC
                        || &bytes[6..] != membership
                    {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    let peer = u16::from_be_bytes(bytes[4..6].try_into().unwrap());
                    if peer == local
                        || !membership
                            .as_chunks::<2>()
                            .0
                            .iter()
                            .any(|id| *id == peer.to_be_bytes())
                        || self.expected.is_some_and(|expected| expected != peer)
                        || (self.expected.is_none() && peer >= local)
                    {
                        return Err(io::ErrorKind::PermissionDenied.into());
                    }
                    self.peer = Some(peer);
                }
                consumed += size + 4;
            }
            self.input.drain(..consumed);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PeerDiagnostics {
    pub broadcast_skipped_pushes: u64,
    pub recovery_enqueue_failures: u64,
    pub connection_failures: u64,
    pub worker_failures: u64,
}

struct Peer {
    id: u16,
    address: SocketAddr,
    retry_at: Instant,
    connection: Option<Connection>,

    generation: u64,
    retired: WriterCounters,
    diagnostics: PeerDiagnostics,
}

impl Peer {
    fn retire(&mut self, outbound: &Outbound, failure: bool) {
        if let Some(connection) = self.connection.take() {
            let (failed, counters) = connection.close(outbound);
            self.retired = self.retired.add(counters);
            self.diagnostics.connection_failures += u64::from(failure);
            self.diagnostics.worker_failures += u64::from(failed);
        }
    }
}

pub struct TcpTransport {
    listener: TcpListener,
    local: u16,
    peers: Vec<Peer>,
    membership: Vec<u8>,
    hello: Frame,
    handshakes: Vec<Connection>,
    dial_cursor: usize,
    outbound: Outbound,
    next_token: u64,
    deferred: Option<Command>,
    stopped: bool,
}

impl TcpTransport {
    pub fn bind(local: u16, address: impl ToSocketAddrs, peers: &[PeerConfig]) -> io::Result<Self> {
        Self::bind_with_limits(local, address, peers, Limits::default())
    }

    pub(crate) fn from_config(config: &Config) -> io::Result<Self> {
        Self::bind_with_limits(
            config.replica_id,
            ("0.0.0.0", config.listen_port),
            &config.peers,
            Limits {
                queue: config.outbound_broadcast_bytes.get(),
                high: config.outbound_high_bytes.get(),
                low: config.outbound_resume_bytes.get(),
                quantum: config.outbound_quantum_bytes.get(),
            },
        )
    }

    fn bind_with_limits(
        local: u16,
        address: impl ToSocketAddrs,
        peers: &[PeerConfig],
        limits: Limits,
    ) -> io::Result<Self> {
        let mut ids = BTreeSet::from([local]);
        let mut resolved = Vec::new();
        for peer in peers {
            if !ids.insert(peer.replica_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "duplicate peer ID",
                ));
            }
            let address = peer
                .address
                .to_socket_addrs()?
                .next()
                .ok_or(io::ErrorKind::AddrNotAvailable)?;
            resolved.push(Peer {
                id: peer.replica_id,
                address,
                retry_at: Instant::now(),
                connection: None,

                generation: 0,
                retired: WriterCounters::default(),
                diagnostics: PeerDiagnostics::default(),
            });
        }
        resolved.sort_unstable_by_key(|peer| peer.id);
        let membership: Vec<_> = ids.into_iter().flat_map(u16::to_be_bytes).collect();
        let mut hello = Vec::with_capacity(membership.len() + 6);
        hello.extend_from_slice(MAGIC);
        hello.extend_from_slice(&local.to_be_bytes());
        hello.extend_from_slice(&membership);
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            local,
            peers: resolved,
            membership,
            hello: hello.into(),
            handshakes: Vec::new(),
            dial_cursor: 0,
            outbound: Outbound::start(limits)?,
            next_token: 0,
            deferred: None,
            stopped: false,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn peer_index(&self, peer: u16) -> Option<usize> {
        self.peers.binary_search_by_key(&peer, |peer| peer.id).ok()
    }

    fn peer_mut(&mut self, peer: u16) -> io::Result<&mut Peer> {
        let index = self.peer_index(peer).ok_or(io::ErrorKind::NotConnected)?;
        Ok(&mut self.peers[index])
    }

    pub fn is_connected(&self, peer: u16) -> bool {
        !self.outbound.failed()
            && self.peer_index(peer).is_some_and(|index| {
                self.peers[index]
                    .connection
                    .as_ref()
                    .is_some_and(Connection::usable)
            })
    }

    pub fn peer_diagnostics(&self, peer: u16) -> Option<PeerDiagnostics> {
        Some(self.peers[self.peer_index(peer)?].diagnostics)
    }

    pub fn ingress_congested(&self) -> bool {
        self.deferred.is_some() || self.outbound.full()
    }

    pub fn outbound_worker_failed(&self) -> bool {
        self.outbound.failed()
    }

    pub fn connection_diagnostics(&self) -> Vec<ConnectionDiagnostics> {
        self.peers
            .iter()
            .map(|peer| {
                let mut sample = ConnectionDiagnostics {
                    peer_id: peer.id,
                    traffic_plane: "causal",
                    connected: false,
                    connection_generation: peer.generation,
                    outgoing: peer.diagnostics,
                    writer: peer.retired,
                    outstanding: Default::default(),
                    tcp: None,
                    broadcast_queued_bytes: 0,
                    recovery_queued_bytes: 0,
                    accounted_outstanding_bytes: 0,
                    congested: false,
                    congestion_transitions: 0,
                    tcp_accounting_available: false,
                };
                if let Some(connection) = &peer.connection {
                    let status = connection.link.status.lock().unwrap();
                    let (counters, outstanding) = status.metrics.snapshot(Instant::now());
                    sample.writer = sample.writer.add(counters);
                    sample.connected = !status.failed && !self.outbound.failed();
                    if sample.connected {
                        sample.outstanding = outstanding;
                        sample.broadcast_queued_bytes = status.broadcast_bytes;
                        sample.recovery_queued_bytes = status.recovery_bytes;
                        sample.accounted_outstanding_bytes = status.outstanding();
                        sample.congested = status.congested;
                        sample.congestion_transitions = status.congestion_transitions;
                        sample.tcp_accounting_available = status.tcp.is_some();
                        drop(status);
                        sample.tcp = tcp_state(&connection.socket);
                    }
                }
                sample
            })
            .collect()
    }

    pub fn diagnostics(&self) -> PeerDiagnostics {
        let mut total = PeerDiagnostics::default();
        for peer in &self.peers {
            total.broadcast_skipped_pushes += peer.diagnostics.broadcast_skipped_pushes;
            total.recovery_enqueue_failures += peer.diagnostics.recovery_enqueue_failures;
            total.connection_failures += peer.diagnostics.connection_failures;
            total.worker_failures += peer.diagnostics.worker_failures;
        }
        total
    }

    fn dial_one(&mut self) {
        for _ in 0..self.peers.len() {
            let slot = self.dial_cursor;
            self.dial_cursor = (self.dial_cursor + 1) % self.peers.len();
            let peer = &mut self.peers[slot];
            if peer.id <= self.local
                || Instant::now() < peer.retry_at
                || peer.connection.is_some()
                || self.handshakes.iter().any(|c| c.expected == Some(peer.id))
            {
                continue;
            }
            peer.retry_at = Instant::now() + Duration::from_millis(500);
            // Only one dial per poll, with a strict bound even for unreachable peers.
            let connection = TcpStream::connect_timeout(&peer.address, Duration::from_millis(10))
                .and_then(|socket| {
                    self.next_token += 1;
                    Connection::new(
                        socket,
                        self.hello.clone(),
                        Some(peer.id),
                        self.next_token,
                        &self.outbound,
                    )
                });
            match connection {
                Ok(connection) => self.handshakes.push(connection),
                Err(_) => peer.diagnostics.connection_failures += 1,
            }
            break;
        }
    }
}

impl Transport for TcpTransport {
    fn poll(&mut self) -> io::Result<Vec<Packet>> {
        let mut packets = Vec::new();
        if self.stopped {
            return Ok(packets);
        }
        self.retry_deferred();
        let worker_failed = self.outbound.failed();
        for peer in &mut self.peers {
            if let Some(connection) = &mut peer.connection
                && (connection
                    .poll(self.local, &self.membership, &mut packets)
                    .is_err()
                    || !connection.usable()
                    || worker_failed)
            {
                peer.retire(&self.outbound, true);
            }
        }
        for _ in 0..16 {
            match self.listener.accept() {
                Ok((socket, _)) => {
                    if self.handshakes.len() < self.peers.len().saturating_mul(2) {
                        self.next_token += 1;
                        if let Ok(connection) = Connection::new(
                            socket,
                            self.hello.clone(),
                            None,
                            self.next_token,
                            &self.outbound,
                        ) {
                            self.handshakes.push(connection);
                        }
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        // A duplicate or failed handshake cannot submit packets or replace an
        // established connection. Every new handshake gets a new writer.
        let mut slot = 0;
        let mut received = Vec::new();
        while slot < self.handshakes.len() {
            let connection = &mut self.handshakes[slot];
            let usable = connection
                .poll(self.local, &self.membership, &mut received)
                .is_ok()
                && connection.usable()
                && !worker_failed;
            let peer = connection.peer;
            let expected = connection.expected;
            if usable && peer.is_none() {
                slot += 1;
                continue;
            }
            let connection = self.handshakes.swap_remove(slot);
            if usable {
                if let Ok(peer) = self.peer_mut(peer.unwrap())
                    && peer.connection.is_none()
                {
                    peer.generation += 1;
                    peer.connection = Some(connection);
                    packets.append(&mut received);
                } else {
                    connection.close(&self.outbound);
                }
            } else {
                let (worker_failed, _) = connection.close(&self.outbound);
                if let Some(id) = peer.or(expected)
                    && let Ok(peer) = self.peer_mut(id)
                {
                    peer.diagnostics.connection_failures += 1;
                    peer.diagnostics.worker_failures += u64::from(worker_failed);
                }
            }
            received.clear();
        }
        self.dial_one();
        Ok(packets)
    }

    fn send(&mut self, peer: u16, bytes: Frame) -> io::Result<()> {
        self.send_broadcast(peer, bytes)
    }

    fn send_broadcast(&mut self, peer: u16, bytes: Frame) -> io::Result<()> {
        validate_frame(&bytes)?;
        self.enqueue_broadcast(bytes, [peer])
    }

    fn broadcast_to(&mut self, bytes: Frame, peers: impl Iterator<Item = u16>) {
        if validate_frame(&bytes).is_ok() {
            let _ = self.enqueue_broadcast(bytes, peers);
        }
    }

    fn send_recovery(&mut self, peer: u16, bytes: Frame, request: bool) -> io::Result<()> {
        validate_frame(&bytes)?;
        let index = self.peer_index(peer).ok_or(io::ErrorKind::NotConnected)?;
        let result = (|| {
            let link = self.peers[index]
                .connection
                .as_ref()
                .ok_or(io::ErrorKind::NotConnected)?;
            // Only the owner adds commands. After this check the worker can
            // only free space, so a successful reservation cannot be stranded.
            if self.outbound.full() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if self.outbound.reserve(
                &link.link,
                TrafficClass::Recovery,
                bytes.len() + 4,
                request,
            )? {
                let command = Command {
                    bytes,
                    destinations: vec![link.token],
                    class: TrafficClass::Recovery,
                    request,
                };
                assert!(self.outbound.submit(command).is_ok());
            }
            Ok(())
        })();
        if result.is_err() {
            self.peers[index].diagnostics.recovery_enqueue_failures += 1;
        }
        result
    }

    fn blocks_admission(&self, peer: u16) -> bool {
        self.peer_index(peer).is_none_or(|index| {
            self.peers[index]
                .connection
                .as_ref()
                .is_none_or(|connection| {
                    let status = connection.link.status.lock().unwrap();
                    status.failed || status.congested
                })
        })
    }

    fn ingress_blocks_admission(&self) -> bool {
        self.ingress_congested() || self.outbound.failed()
    }

    fn shutdown(&mut self) {
        self.stopped = true;
        self.deferred = None;
        for connection in self.handshakes.drain(..) {
            connection.close(&self.outbound);
        }
        for peer in &mut self.peers {
            peer.retire(&self.outbound, false);
        }
        self.outbound.shutdown();
    }
}

impl TcpTransport {
    fn retry_deferred(&mut self) {
        if let Some(command) = self.deferred.take() {
            self.deferred = self.outbound.submit(command).err();
        }
    }

    fn enqueue_broadcast(
        &mut self,
        bytes: Frame,
        peers: impl IntoIterator<Item = u16>,
    ) -> io::Result<()> {
        self.retry_deferred();
        let mut destinations = Vec::new();
        let mut result = Ok(());
        for id in peers {
            let Some(index) = self.peer_index(id) else {
                result = Err(io::ErrorKind::NotConnected.into());
                continue;
            };
            let peer = &mut self.peers[index];
            let reservation = if self.deferred.is_some() {
                Err(io::ErrorKind::WouldBlock.into())
            } else if let Some(connection) = &peer.connection {
                self.outbound
                    .reserve(
                        &connection.link,
                        TrafficClass::Broadcast,
                        bytes.len() + 4,
                        false,
                    )
                    .map(|_| connection.token)
            } else {
                Err(io::ErrorKind::NotConnected.into())
            };
            match reservation {
                Ok(token) => destinations.push(token),
                Err(error) => {
                    peer.diagnostics.broadcast_skipped_pushes += 1;
                    result = Err(error);
                }
            }
        }
        if !destinations.is_empty() {
            let command = Command {
                bytes,
                destinations,
                class: TrafficClass::Broadcast,
                request: false,
            };
            self.deferred = self.outbound.submit(command).err();
        }
        result
    }
}

impl Drop for TcpTransport {
    fn drop(&mut self) {
        self.shutdown();
    }
}
