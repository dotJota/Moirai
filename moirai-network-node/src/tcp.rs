//! Persistent bidirectional TCP. The smaller ID dials and pulls repair gaps.
mod diagnostics;
use crate::{
    Config, PeerConfig,
    config::{broadcast_capacity, recovery_capacity},
    transport::{MAX_FRAME_BYTES, Packet, Transport},
};
pub use diagnostics::ConnectionDiagnostics;
use diagnostics::{Active, TrafficClass, WriterCounters, WriterState, tcp_state};
use serde::Serialize;
use std::{
    collections::{BTreeSet, VecDeque},
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const MAGIC: &[u8; 4] = b"MRN1";
const PENDING_PER_PEER_PER_POLL: usize = 16;

type Frame = Arc<[u8]>;

struct RecoveryFrame {
    bytes: Frame,
    request: bool,
}

struct WriterQueues {
    broadcast: Receiver<Frame>,
    recovery: Receiver<RecoveryFrame>,
    request_queued: Arc<AtomicBool>,
    recovery_first: bool,
    metrics: Arc<Mutex<WriterState>>,
}

impl WriterQueues {
    fn next(&mut self) -> Option<Frame> {
        let mut metrics = self.metrics.lock().unwrap();
        let recovery = || {
            self.recovery.try_recv().ok().map(|frame| {
                if frame.request {
                    self.request_queued.store(false, Ordering::Release);
                }
                frame.bytes
            })
        };
        let (bytes, was_recovery) = if self.recovery_first {
            recovery()
                .map(|bytes| (bytes, true))
                .or_else(|| self.broadcast.try_recv().ok().map(|bytes| (bytes, false)))
        } else {
            self.broadcast
                .try_recv()
                .ok()
                .map(|bytes| (bytes, false))
                .or_else(|| recovery().map(|bytes| (bytes, true)))
        }?;
        let (class, submitted) = if was_recovery {
            (
                TrafficClass::Recovery,
                metrics.recovery.pop_front().unwrap(),
            )
        } else {
            (
                TrafficClass::Broadcast,
                metrics.broadcast.pop_front().unwrap(),
            )
        };
        metrics.active = Some(Active {
            class,
            submitted,
            remaining: bytes.len() + 4,
        });
        self.recovery_first = !was_recovery;
        Some(bytes)
    }
}

// Socket clones share nonblocking mode. The writer waits for readiness on its
// own thread; reads on the owner thread always remain nonblocking.
#[cfg(unix)]
fn wait_writable(socket: &TcpStream) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let mut ready = libc::pollfd {
        fd: socket.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // The socket keeps the fd alive and poll borrows one initialized entry.
    if unsafe { libc::poll(&mut ready, 1, -1) } < 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn wait_writable(_socket: &TcpStream) -> io::Result<()> {
    thread::park_timeout(Duration::from_millis(2));
    Ok(())
}

fn write_frame<W: Write>(
    socket: &mut W,
    bytes: &[u8],
    stop: &AtomicBool,
    mut wait_writable: impl FnMut(&W) -> io::Result<()>,
    metrics: &Mutex<WriterState>,
) -> io::Result<()> {
    let length = (bytes.len() as u32).to_be_bytes();
    for (part, mut remaining) in [&length[..], bytes].into_iter().enumerate() {
        while !remaining.is_empty() {
            if stop.load(Ordering::Acquire) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            match socket.write(remaining) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    metrics.lock().unwrap().accepted(n, part == 1);
                    remaining = &remaining[n..];
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    metrics.lock().unwrap().start_wait(Instant::now());
                    let result = wait_writable(socket);
                    metrics.lock().unwrap().finish_wait(Instant::now());
                    result?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

struct Writer {
    broadcast: SyncSender<Frame>,
    recovery: SyncSender<RecoveryFrame>,
    request_queued: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    worker: JoinHandle<io::Result<()>>,
    metrics: Arc<Mutex<WriterState>>,
}

impl Writer {
    fn start(socket: &TcpStream, hello: Frame, limits: QueueLimits) -> io::Result<Self> {
        let mut socket = socket.try_clone()?;
        let (broadcast, broadcast_rx) = mpsc::sync_channel(limits.broadcast);
        let (recovery, recovery_rx) = mpsc::sync_channel(limits.recovery);
        let request_queued = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(Mutex::new(WriterState {
            broadcast: VecDeque::with_capacity(limits.broadcast),
            recovery: VecDeque::with_capacity(limits.recovery),
            ..WriterState::default()
        }));
        let hello_submitted = Instant::now();
        let mut queues = WriterQueues {
            broadcast: broadcast_rx,
            recovery: recovery_rx,
            request_queued: request_queued.clone(),
            recovery_first: false,
            metrics: metrics.clone(),
        };
        let worker_stop = stop.clone();
        let worker = thread::Builder::new()
            .name("moirai-peer-writer".into())
            .spawn(move || {
                let result = (|| {
                    queues.metrics.lock().unwrap().active = Some(Active {
                        class: TrafficClass::Handshake,
                        submitted: hello_submitted,
                        remaining: hello.len() + 4,
                    });
                    write_frame(
                        &mut socket,
                        &hello,
                        &worker_stop,
                        wait_writable,
                        &queues.metrics,
                    )?;
                    while !worker_stop.load(Ordering::Acquire) {
                        if let Some(frame) = queues.next() {
                            write_frame(
                                &mut socket,
                                &frame,
                                &worker_stop,
                                wait_writable,
                                &queues.metrics,
                            )?;
                        } else {
                            // Enqueue and cancellation both unpark, including before park.
                            thread::park();
                        }
                    }
                    Ok(())
                })();
                queues.metrics.lock().unwrap().active = None;
                if worker_stop.load(Ordering::Acquire) {
                    Ok(())
                } else {
                    let _ = socket.shutdown(Shutdown::Both);
                    result
                }
            })?;
        Ok(Self {
            broadcast,
            recovery,
            request_queued,
            stop,
            worker,
            metrics,
        })
    }

    fn try_broadcast(&self, bytes: Frame, submitted: Instant) -> Result<(), TrySendError<Frame>> {
        {
            let mut metrics = self.metrics.lock().unwrap();
            self.broadcast.try_send(bytes)?;
            metrics.broadcast.push_back(submitted);
        }
        self.worker.thread().unpark();
        Ok(())
    }

    fn try_recovery(&self, bytes: Frame, request: bool) -> io::Result<()> {
        let submitted = Instant::now();
        let mut metrics = self.metrics.lock().unwrap();
        if request && self.request_queued.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        match self.recovery.try_send(RecoveryFrame { bytes, request }) {
            Ok(()) => {
                metrics.recovery.push_back(submitted);
                drop(metrics);
                self.worker.thread().unpark();
                Ok(())
            }
            Err(error) => {
                if request {
                    self.request_queued.store(false, Ordering::Release);
                }
                Err(send_error(error))
            }
        }
    }

    fn close(self, socket: &TcpStream) -> bool {
        self.stop.store(true, Ordering::Release);
        // Wake a writer waiting for socket readiness or for queue input.
        let _ = socket.shutdown(Shutdown::Both);
        self.worker.thread().unpark();
        !matches!(self.worker.join(), Ok(Ok(())))
    }
}

fn send_error<T>(error: TrySendError<T>) -> io::Error {
    match error {
        TrySendError::Full(_) => io::ErrorKind::WouldBlock.into(),
        TrySendError::Disconnected(_) => io::ErrorKind::NotConnected.into(),
    }
}

fn validate_frame(bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_FRAME_BYTES {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}

struct Connection {
    socket: TcpStream,
    writer: Option<Writer>,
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
        limits: QueueLimits,
    ) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
        socket2::SockRef::from(&socket).set_tcp_keepalive(
            &socket2::TcpKeepalive::new()
                .with_time(Duration::from_secs(2))
                .with_interval(Duration::from_secs(1))
                .with_retries(3),
        )?;
        let writer = Some(Writer::start(&socket, hello, limits)?);
        Ok(Self {
            socket,
            writer,
            expected,
            peer: None,
            started: Instant::now(),
            input: Vec::new(),
        })
    }

    fn writer(&self) -> Option<&Writer> {
        self.writer
            .as_ref()
            .filter(|writer| !writer.worker.is_finished())
    }

    fn close(&mut self) -> bool {
        self.writer
            .take()
            .is_some_and(|writer| writer.close(&self.socket))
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

impl Drop for Connection {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone, Copy)]
struct QueueLimits {
    broadcast: usize,
    pending: usize,
    recovery: usize,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            broadcast: broadcast_capacity().get(),
            pending: broadcast_capacity().get(),
            recovery: recovery_capacity().get(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PeerDiagnostics {
    pub broadcast_pending_depth: usize,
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
    pending: VecDeque<(Frame, Instant)>,
    generation: u64,
    retired: WriterCounters,
    diagnostics: PeerDiagnostics,
}

impl Peer {
    fn writer(&self) -> Option<&Writer> {
        self.connection.as_ref()?.writer()
    }

    fn queue_broadcast(&mut self, bytes: Frame, capacity: usize) -> io::Result<()> {
        let Some(writer) = self.writer() else {
            return Err(io::ErrorKind::NotConnected.into());
        };
        let submitted = Instant::now();
        let bytes = if self.pending.is_empty() {
            match writer.try_broadcast(bytes, submitted) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(bytes)) => bytes,
                Err(TrySendError::Disconnected(_)) => {
                    return Err(io::ErrorKind::NotConnected.into());
                }
            }
        } else {
            bytes
        };
        if self.pending.len() == capacity {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.pending.push_back((bytes, submitted));
        Ok(())
    }

    fn service_pending(&mut self) -> io::Result<()> {
        for _ in 0..PENDING_PER_PEER_PER_POLL {
            let Some((bytes, submitted)) = self.pending.pop_front() else {
                break;
            };
            let Some(writer) = self.writer() else {
                return Err(io::ErrorKind::NotConnected.into());
            };
            match writer.try_broadcast(bytes, submitted) {
                Ok(()) => {}
                Err(TrySendError::Full(bytes)) => {
                    self.pending.push_front((bytes, submitted));
                    break;
                }
                Err(TrySendError::Disconnected(_)) => {
                    return Err(io::ErrorKind::NotConnected.into());
                }
            }
        }
        Ok(())
    }

    fn retire(&mut self, mut connection: Connection) -> bool {
        let metrics = connection
            .writer
            .as_ref()
            .map(|writer| writer.metrics.clone());
        let failed = connection.close();
        if let Some(metrics) = metrics {
            self.retired = self.retired.add(metrics.lock().unwrap().totals);
        }
        failed
    }

    fn disconnect(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.diagnostics.connection_failures += 1;
            if self.retire(connection) {
                self.diagnostics.worker_failures += 1;
            }
        }
        // The new stream starts with a fresh hello and fresh queues. TCSB
        // history, including skipped and partly written events, repairs gaps.
        self.pending.clear();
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
    limits: QueueLimits,
    stopped: bool,
}

impl TcpTransport {
    pub fn bind(local: u16, address: impl ToSocketAddrs, peers: &[PeerConfig]) -> io::Result<Self> {
        Self::bind_with_limits(local, address, peers, QueueLimits::default())
    }

    pub(crate) fn from_config(config: &Config) -> io::Result<Self> {
        Self::bind_with_limits(
            config.replica_id,
            ("0.0.0.0", config.listen_port),
            &config.peers,
            QueueLimits {
                broadcast: config.broadcast_channel_capacity.get(),
                pending: config.broadcast_pending_capacity.get(),
                recovery: config.recovery_queue_capacity.get(),
            },
        )
    }

    fn bind_with_limits(
        local: u16,
        address: impl ToSocketAddrs,
        peers: &[PeerConfig],
        limits: QueueLimits,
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
                pending: VecDeque::new(),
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
            limits,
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
        self.peer_index(peer)
            .is_some_and(|index| self.peers[index].writer().is_some())
    }

    pub fn peer_diagnostics(&self, peer: u16) -> Option<PeerDiagnostics> {
        let peer = &self.peers[self.peer_index(peer)?];
        Some(PeerDiagnostics {
            broadcast_pending_depth: peer.pending.len(),
            ..peer.diagnostics
        })
    }

    /// Sample causal transport connections in peer-ID order.
    pub fn connection_diagnostics(&self) -> Vec<ConnectionDiagnostics> {
        self.peers
            .iter()
            .map(|peer| {
                let connection = peer.connection.as_ref();
                let connected = peer.writer().is_some();
                let (counters, outstanding) = connection
                    .and_then(|connection| connection.writer.as_ref())
                    .map(|writer| {
                        writer.metrics.lock().unwrap().snapshot(
                            peer.pending.front().map(|(_, submitted)| *submitted),
                            Instant::now(),
                        )
                    })
                    .unwrap_or_default();
                ConnectionDiagnostics {
                    peer_id: peer.id,
                    traffic_plane: "causal",
                    connected,
                    connection_generation: peer.generation,
                    outgoing: self.peer_diagnostics(peer.id).unwrap(),
                    writer: peer.retired.add(counters),
                    outstanding: if connected {
                        outstanding
                    } else {
                        Default::default()
                    },
                    tcp: if connected {
                        connection.and_then(|link| tcp_state(&link.socket))
                    } else {
                        None
                    },
                }
            })
            .collect()
    }

    pub fn diagnostics(&self) -> PeerDiagnostics {
        let mut total = PeerDiagnostics::default();
        for peer in &self.peers {
            total.broadcast_pending_depth += peer.pending.len();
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
                    Connection::new(socket, self.hello.clone(), Some(peer.id), self.limits)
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
        for peer in &mut self.peers {
            if let Some(connection) = &mut peer.connection
                && (connection
                    .poll(self.local, &self.membership, &mut packets)
                    .is_err()
                    || connection.writer().is_none()
                    || peer.service_pending().is_err())
            {
                peer.disconnect();
            }
        }
        for _ in 0..16 {
            match self.listener.accept() {
                Ok((socket, _)) => {
                    if self.handshakes.len() < self.peers.len().saturating_mul(2)
                        && let Ok(connection) =
                            Connection::new(socket, self.hello.clone(), None, self.limits)
                    {
                        self.handshakes.push(connection);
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
                && connection.writer().is_some();
            let peer = connection.peer;
            let expected = connection.expected;
            if usable && peer.is_none() {
                slot += 1;
                continue;
            }
            let mut connection = self.handshakes.swap_remove(slot);
            if usable {
                if let Ok(peer) = self.peer_mut(peer.unwrap())
                    && peer.connection.is_none()
                {
                    peer.generation += 1;
                    peer.connection = Some(connection);
                    packets.append(&mut received);
                }
            } else {
                let worker_failed = connection.close();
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
        validate_frame(&bytes)?;
        let peer = self.peer_mut(peer)?;
        if !peer.pending.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        peer.writer()
            .ok_or(io::ErrorKind::NotConnected)?
            .try_broadcast(bytes, Instant::now())
            .map_err(send_error)
    }

    fn send_broadcast(&mut self, peer: u16, bytes: Frame) -> io::Result<()> {
        validate_frame(&bytes)?;
        let capacity = self.limits.pending;
        let peer = self.peer_mut(peer)?;
        let result = peer.queue_broadcast(bytes, capacity);
        if result.is_err() {
            peer.diagnostics.broadcast_skipped_pushes += 1;
        }
        result
    }

    fn send_recovery(&mut self, peer: u16, bytes: Frame, request: bool) -> io::Result<()> {
        validate_frame(&bytes)?;
        let peer = self.peer_mut(peer)?;
        let result = peer
            .writer()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))
            .and_then(|writer| writer.try_recovery(bytes, request));
        if result.is_err() {
            peer.diagnostics.recovery_enqueue_failures += 1;
        }
        result
    }

    fn blocks_admission(&self, peer: u16) -> bool {
        self.peer_index(peer).is_none_or(|index| {
            let peer = &self.peers[index];
            !peer.pending.is_empty() || peer.writer().is_none()
        })
    }

    fn shutdown(&mut self) {
        self.stopped = true;
        self.handshakes.clear();
        for peer in &mut self.peers {
            if let Some(connection) = peer.connection.take() {
                peer.retire(connection);
            }
            peer.pending.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_metrics(class: TrafficClass, remaining: usize) -> Mutex<WriterState> {
        Mutex::new(WriterState {
            active: Some(Active {
                class,
                submitted: Instant::now(),
                remaining,
            }),
            ..Default::default()
        })
    }

    fn frame(bytes: &'static [u8]) -> Frame {
        Arc::from(bytes)
    }

    fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let remote = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        socket.set_nonblocking(true).unwrap();
        (socket, remote)
    }

    // The test owns the receivers. It decides exactly when the writer can take
    // a frame, independent of thread scheduling or kernel socket capacity.
    fn controlled_peer(id: u16) -> (Peer, TcpStream, WriterQueues) {
        let (socket, remote) = socket_pair();
        let (broadcast, broadcast_rx) = mpsc::sync_channel(1);
        let (recovery, recovery_rx) = mpsc::sync_channel(1);
        let request_queued = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let worker = thread::spawn(move || {
            while !worker_stop.load(Ordering::Acquire) {
                thread::park();
            }
            Ok(())
        });
        let metrics = Arc::new(Mutex::new(WriterState::default()));
        let peer = Peer {
            id,
            address: remote.local_addr().unwrap(),
            retry_at: Instant::now(),
            connection: Some(Connection {
                socket,
                writer: Some(Writer {
                    broadcast,
                    recovery,
                    request_queued: request_queued.clone(),
                    stop,
                    worker,
                    metrics: metrics.clone(),
                }),
                expected: Some(id),
                peer: Some(id),
                started: Instant::now(),
                input: Vec::new(),
            }),
            pending: VecDeque::new(),
            generation: 1,
            retired: WriterCounters::default(),
            diagnostics: PeerDiagnostics::default(),
        };
        let queues = WriterQueues {
            broadcast: broadcast_rx,
            recovery: recovery_rx,
            request_queued,
            recovery_first: false,
            metrics,
        };
        (peer, remote, queues)
    }

    impl WriterQueues {
        fn take_broadcast(&self) -> Result<Frame, mpsc::TryRecvError> {
            let mut metrics = self.metrics.lock().unwrap();
            let frame = self.broadcast.try_recv()?;
            metrics.broadcast.pop_front().unwrap();
            Ok(frame)
        }
    }

    fn controlled_transport(ids: &[u16]) -> TcpTransport {
        let configs: Vec<_> = ids
            .iter()
            .map(|id| PeerConfig {
                replica_id: *id,
                replica_name: String::new(),
                address: "127.0.0.1:1".into(),
            })
            .collect();
        TcpTransport::bind_with_limits(
            10,
            "127.0.0.1:0",
            &configs,
            QueueLimits {
                broadcast: 1,
                pending: 2,
                recovery: 1,
            },
        )
        .unwrap()
    }

    #[test]
    fn pending_broadcasts_retain_failed_submissions_drain_in_fifo_and_isolate_peers() {
        let (slow, mut remote, slow_queue) = controlled_peer(1);
        let (fast, _remote, fast_queue) = controlled_peer(2);
        let mut transport = controlled_transport(&[1, 2]);
        transport.peers = vec![slow, fast];

        let first = frame(b"first");
        let second = frame(b"second");
        transport.send_broadcast(1, first.clone()).unwrap();
        transport.send_broadcast(1, second.clone()).unwrap();
        assert!(transport.blocks_admission(1));
        assert!(Arc::ptr_eq(&transport.peers[0].pending[0].0, &second));
        transport.poll().unwrap(); // Channel is still full. Pending head stays put.
        assert!(Arc::ptr_eq(&transport.peers[0].pending[0].0, &second));
        assert!(Arc::ptr_eq(&slow_queue.take_broadcast().unwrap(), &first));

        // A now-available slot cannot be used to overtake the pending head.
        transport.send_broadcast(1, frame(b"third")).unwrap();
        assert!(slow_queue.take_broadcast().is_err());
        assert_eq!(
            transport
                .send_broadcast(1, frame(b"fourth"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        transport.send_broadcast(2, frame(b"fourth")).unwrap();
        assert_eq!(&*fast_queue.take_broadcast().unwrap(), b"fourth");
        assert_eq!(
            transport
                .peer_diagnostics(1)
                .unwrap()
                .broadcast_skipped_pushes,
            1
        );
        assert_eq!(
            transport
                .peer_diagnostics(1)
                .unwrap()
                .broadcast_pending_depth,
            2
        );
        assert_eq!(
            transport
                .peer_diagnostics(2)
                .unwrap()
                .broadcast_skipped_pushes,
            0
        );

        // Both directions remain usable while this writer has a full queue.
        let submitted = transport.peers[0].pending[0].1;
        transport.poll().unwrap(); // Moves the second frame into the channel.
        assert_eq!(
            slow_queue.metrics.lock().unwrap().broadcast.front(),
            Some(&submitted)
        );
        let peers = transport.connection_diagnostics();
        assert_eq!(
            peers.iter().map(|peer| peer.peer_id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(peers[0].outgoing.broadcast_skipped_pushes, 1);
        assert_eq!(peers[1].outgoing.broadcast_skipped_pushes, 0);
        assert_eq!(transport.diagnostics().broadcast_skipped_pushes, 1);
        remote.write_all(b"\0\0\0\x01r").unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if transport
                .poll()
                .unwrap()
                .iter()
                .any(|packet| packet.bytes == b"r")
            {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(Arc::ptr_eq(&slow_queue.take_broadcast().unwrap(), &second));
        assert!(transport.blocks_admission(1));
        transport.poll().unwrap();
        assert_eq!(&*slow_queue.take_broadcast().unwrap(), b"third");
        assert!(!transport.blocks_admission(1));
        assert_eq!(transport.diagnostics().broadcast_pending_depth, 0);

        // Disconnection is reported separately from capacity exhaustion.
        drop(slow_queue);
        assert_eq!(
            transport
                .send_broadcast(1, frame(b"disconnected"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotConnected
        );
    }

    #[test]
    fn writer_alternates_busy_queues_and_recovery_saturation_does_not_block_admission() {
        let (peer, _remote, mut queues) = controlled_peer(1);
        let mut transport = controlled_transport(&[1]);
        transport.peers[0] = peer;
        transport.send_broadcast(1, frame(b"broadcast")).unwrap();
        transport
            .send_recovery(1, frame(b"recovery"), false)
            .unwrap();
        for _ in 0..8 {
            assert_eq!(&*queues.next().unwrap(), b"broadcast");
            transport.send_broadcast(1, frame(b"broadcast")).unwrap();
            assert_eq!(&*queues.next().unwrap(), b"recovery");
            transport
                .send_recovery(1, frame(b"recovery"), false)
                .unwrap();
        }
        assert_eq!(
            transport
                .send_recovery(1, frame(b"full"), true)
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(transport.diagnostics().recovery_enqueue_failures, 1);
        assert!(!transport.blocks_admission(1));

        assert_eq!(&*queues.next().unwrap(), b"broadcast");
        assert_eq!(&*queues.next().unwrap(), b"recovery");
        transport.send_recovery(1, frame(b"pull"), true).unwrap();
        transport
            .send_recovery(1, frame(b"coalesced"), true)
            .unwrap();
        assert_eq!(&*queues.next().unwrap(), b"pull");
        // Once the writer takes the frame, it can no longer be coalesced.
        transport
            .send_recovery(1, frame(b"next pull"), true)
            .unwrap();
        assert_eq!(&*queues.next().unwrap(), b"next pull");
        assert!(queues.next().is_none());
    }

    #[test]
    fn an_owner_tick_services_pending_broadcasts_during_client_admission_pause() {
        use crate::{Application, Node};
        use moirai_protocol::{
            commitment::examples::commit_set::{CommitSet, SetUpdate},
            state::po_log::VecLog,
        };
        use serde_json::json;

        let (peer, _remote, queues) = controlled_peer(1);
        let mut transport = controlled_transport(&[1]);
        transport.peers[0] = peer;
        transport.send_broadcast(1, frame(b"in channel")).unwrap();
        transport.send_broadcast(1, frame(b"pending")).unwrap();
        let config = serde_json::from_value(json!({
            "replica_id": 10, "listen_port": 0,
            "peers": [{"replica_id": 1, "address": "127.0.0.1:1"}],
            "noop_interval_ms": null,
        }))
        .unwrap();
        let mut node = Node::with_transport(
            config,
            VecLog::<CommitSet<String>>::default(),
            Application {
                query: |_| json!(null),
                query_stable: |_| json!(null),
                committed: |_, _| false,
                no_op: || SetUpdate::NoOp,
            },
            transport,
        )
        .unwrap();
        let response = node
            .handle()
            .update(SetUpdate::Add("wait".into()), false)
            .unwrap();

        node.tick().unwrap();
        assert_eq!(node.client_admission_pauses(), 1);
        assert!(response.try_recv().is_err());
        assert_eq!(&*queues.take_broadcast().unwrap(), b"in channel");
        node.tick().unwrap();
        assert!(response.try_recv().unwrap().success);
        assert_eq!(&*queues.take_broadcast().unwrap(), b"pending");
    }

    #[test]
    fn disconnect_discards_old_queues_and_replaces_the_writer() {
        let (peer, remote, old_queue) = controlled_peer(1);
        let mut transport = controlled_transport(&[1]);
        transport.peers[0] = peer;
        transport.send_broadcast(1, frame(b"old channel")).unwrap();
        transport.send_broadcast(1, frame(b"old pending")).unwrap();
        transport
            .send_recovery(1, frame(b"old pull"), true)
            .unwrap();
        let old_writer = transport.peers[0].writer().unwrap().stop.clone();
        remote.shutdown(Shutdown::Both).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while transport.is_connected(1) {
            transport.poll().unwrap();
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(old_writer.load(Ordering::Acquire));
        assert_eq!(transport.diagnostics().connection_failures, 1);
        assert_eq!(transport.diagnostics().broadcast_pending_depth, 0);
        drop(old_queue);
        let (replacement, _remote, replacement_queue) = controlled_peer(1);
        transport.peers[0].connection = replacement.connection;
        transport
            .send_broadcast(1, frame(b"new connection"))
            .unwrap();
        assert_eq!(
            &*replacement_queue.take_broadcast().unwrap(),
            b"new connection"
        );
        assert!(replacement_queue.recovery.try_recv().is_err());
        transport.shutdown();
        assert!(!transport.is_connected(1));
    }

    #[test]
    fn short_writes_preserve_the_length_prefix_and_payload_offsets() {
        #[derive(Default)]
        struct ShortWriter {
            bytes: Vec<u8>,
            blocked: bool,
        }
        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.blocked = !self.blocked;
                if self.blocked {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                let n = bytes.len().min(2);
                self.bytes.extend_from_slice(&bytes[..n]);
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer = ShortWriter::default();
        let mut waits = 0;
        let metrics = test_metrics(TrafficClass::Broadcast, 9);
        write_frame(
            &mut writer,
            b"abcde",
            &AtomicBool::new(false),
            |_| {
                waits += 1;
                Ok(())
            },
            &metrics,
        )
        .unwrap();
        assert_eq!(waits, 5);
        assert_eq!(writer.bytes, b"\0\0\0\x05abcde");
        let state = metrics.lock().unwrap();
        assert_eq!(state.totals.socket_bytes_accepted, 9);
        assert_eq!(state.totals.broadcast_payload_bytes_accepted, 5);
        assert_eq!(state.totals.broadcast_frames_accepted, 1);
        assert_eq!(state.totals.write_would_block, 5);
        assert!(state.active.is_none());
        assert!(state.wait.is_none());
    }

    #[test]
    fn shutdown_wakes_a_writer_waiting_for_socket_readiness() {
        let (mut socket, remote) = socket_pair();
        socket2::SockRef::from(&socket)
            .set_send_buffer_size(4096)
            .unwrap();
        socket2::SockRef::from(&remote)
            .set_recv_buffer_size(4096)
            .unwrap();
        let (blocked, observed) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let mut worker_socket = socket.try_clone().unwrap();
        let (finished, joined) = mpsc::sync_channel(1);
        let worker = thread::spawn(move || {
            let bytes = vec![0; MAX_FRAME_BYTES];
            let mut blocked = Some(blocked);
            let metrics = test_metrics(TrafficClass::Recovery, bytes.len() + 4);
            let result = write_frame(
                &mut worker_socket,
                &bytes,
                &worker_stop,
                |socket| {
                    if let Some(blocked) = blocked.take() {
                        blocked.send(()).unwrap();
                    }
                    wait_writable(socket)
                },
                &metrics,
            );
            finished.send(result).unwrap();
        });
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        // A cloned socket stays nonblocking for the owner.
        assert_eq!(
            socket.read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        stop.store(true, Ordering::Release);
        socket.shutdown(Shutdown::Both).unwrap();
        worker.thread().unpark();
        assert!(
            joined
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .is_err()
        );
        worker.join().unwrap();
    }
}
