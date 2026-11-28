use crate::{
    Config, TcpTransport, Transport, http_api,
    transport::MAX_FRAME_BYTES,
    wire::{Codec, Incoming},
};
use deepsize::DeepSizeOf;
use moirai_protocol::{
    broadcast::tcsb::Tcsb,
    event::{Event, id::EventId, lamport::Lamport},
    replica::{IsReplica, Replica},
    state::log::IsLog,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const MAX_REQUESTS: usize = 256;
const REQUESTS_PER_TICK: usize = 64;
const RECOVERY_RESPONSES_PER_TICK: usize = 4;

pub type CoreReplica<L> = Replica<L, Tcsb<<L as IsLog>::Update>>;

/// Application-specific behavior, independent of the transport and HTTP server.
/// The commitment predicate must use the protocol's frontier, not local delivery.
pub struct Application<L: IsLog> {
    pub query: fn(&CoreReplica<L>) -> Value,
    /// Query the current stable state without folding in tentative updates.
    pub query_stable: fn(&CoreReplica<L>) -> Value,
    pub committed: fn(&CoreReplica<L>, &EventId) -> bool,
    pub no_op: fn() -> L::Command,
}

/// Runs once per loop after normal processing. Keep it short and nonblocking.
/// It may capture external protocol state, mutate the replica, and use broadcast.
pub type TickHook<'a, L, T> = dyn FnMut(&mut Node<L, T>) -> io::Result<()> + 'a;

#[derive(Debug, Serialize)]
pub struct UpdateResult {
    pub success: bool,
    /// A timeout does not roll back an update that was already applied.
    pub applied: bool,
    pub message: String,
}

impl UpdateResult {
    fn success() -> Self {
        Self {
            success: true,
            applied: true,
            message: "ok".into(),
        }
    }
    fn failure(applied: bool, message: impl Into<String>) -> Self {
        Self {
            success: false,
            applied,
            message: message.into(),
        }
    }
}

enum ClientRequest<C> {
    Update {
        command: C,
        wait: bool,
        deadline: Instant,
        reply: Sender<UpdateResult>,
    },
    Query {
        health: bool,
        reply: Sender<Value>,
    },
    CommitQuery {
        deadline: Instant,
        reply: Sender<io::Result<Value>>,
    },
}

impl<C> ClientRequest<C> {
    fn is_update(&self) -> bool {
        matches!(self, Self::Update { .. })
    }
}

struct Requests<C> {
    queue: VecDeque<ClientRequest<C>>,
    updates: usize,
}

impl<C> Requests<C> {
    fn pop(&mut self, admit_updates: bool) -> Option<ClientRequest<C>> {
        if admit_updates {
            let request = self.queue.pop_front()?;
            self.updates -= usize::from(request.is_update());
            Some(request)
        } else {
            let index = self.queue.iter().position(|request| !request.is_update())?;
            self.queue.remove(index)
        }
    }
}

/// Thread-safe client channel. The core replica itself stays on its owner thread.
pub struct NodeHandle<C> {
    requests: Arc<Mutex<Requests<C>>>,
    stopped: Arc<AtomicBool>,
    timeout: Duration,
}

impl<C> Clone for NodeHandle<C> {
    fn clone(&self) -> Self {
        Self {
            requests: self.requests.clone(),
            stopped: self.stopped.clone(),
            timeout: self.timeout,
        }
    }
}

impl<C> NodeHandle<C> {
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
    pub fn request_timeout(&self) -> Duration {
        self.timeout
    }

    fn enqueue(&self, request: ClientRequest<C>) -> io::Result<()> {
        let mut requests = self.requests.lock().unwrap();
        if self.is_stopped() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let update = request.is_update();
        let queued = if update {
            requests.updates
        } else {
            requests.queue.len() - requests.updates
        };
        if queued >= MAX_REQUESTS {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        requests.queue.push_back(request);
        requests.updates += usize::from(update);
        Ok(())
    }

    /// Weak: acknowledge local application. Strong: wait for the application
    /// commitment predicate. These are update acknowledgments, not read barriers.
    pub fn update(&self, command: C, wait_for_commit: bool) -> io::Result<Receiver<UpdateResult>> {
        let (reply, response) = mpsc::channel();
        self.enqueue(ClientRequest::Update {
            command,
            wait: wait_for_commit,
            deadline: Instant::now() + self.timeout,
            reply,
        })?;
        Ok(response)
    }

    pub fn state(&self) -> io::Result<Receiver<Value>> {
        self.query(false)
    }

    /// Broadcast a no-op, then read the stable state when it commits.
    pub fn state_wait_for_commit(&self) -> io::Result<Receiver<io::Result<Value>>> {
        let (reply, response) = mpsc::channel();
        self.enqueue(ClientRequest::CommitQuery {
            deadline: Instant::now() + self.timeout,
            reply,
        })?;
        Ok(response)
    }

    pub fn health(&self) -> io::Result<Receiver<Value>> {
        self.query(true)
    }

    fn query(&self, health: bool) -> io::Result<Receiver<Value>> {
        let (reply, response) = mpsc::channel();
        self.enqueue(ClientRequest::Query { health, reply })?;
        Ok(response)
    }
}

struct Pending {
    event: EventId,
    deadline: Instant,
    reply: CommitReply,
}

enum CommitReply {
    Update {
        wait: bool,
        reply: Sender<UpdateResult>,
    },
    Query(Sender<io::Result<Value>>),
}

impl CommitReply {
    fn success(&self, stable_state: impl FnOnce() -> Value) {
        match self {
            Self::Update { reply, .. } => {
                let _ = reply.send(UpdateResult::success());
            }
            Self::Query(reply) => {
                let _ = reply.send(Ok(stable_state()));
            }
        }
    }

    fn failure(&self, applied: bool, kind: io::ErrorKind, message: impl Into<String>) {
        match self {
            Self::Update { reply, .. } => {
                let _ = reply.send(UpdateResult::failure(applied, message));
            }
            Self::Query(reply) => {
                let _ = reply.send(Err(io::Error::new(kind, message.into())));
            }
        }
    }
}

fn state_response(config: &Config, state: Value) -> Value {
    json!({"replica_id":config.replica_id, "replica_name":config.replica_name, "state":state})
}

#[derive(Default)]
struct RecoveryPeer {
    pull: Option<Vec<u8>>,
    first_origin: usize,
}

fn admission_threshold(members: usize) -> usize {
    members - (members / 2 + 1) + 1
}

pub struct Node<L: IsLog, T = TcpTransport> {
    config: Config,
    replica: CoreReplica<L>,
    transport: T,
    codec: Codec,
    application: Application<L>,
    handle: NodeHandle<L::Command>,
    pending: Vec<Pending>,
    next_pull: Instant,
    next_noop: Option<Instant>,
    next_memory: Instant,
    pull_cursor: usize,
    recovery_peers: BTreeMap<u16, RecoveryPeer>,
    pending_pulls: VecDeque<u16>,
    admission_paused: bool,
    admission_pauses: u64,
}

impl<L> Node<L, TcpTransport>
where
    L: IsLog + DeepSizeOf,
    L::Update: Serialize + DeserializeOwned,
    L::Rejection: std::fmt::Display,
{
    pub fn new(config: Config, state: L, application: Application<L>) -> io::Result<Self> {
        config.validate()?;
        let transport = TcpTransport::from_config(&config)?;
        Self::with_transport(config, state, application, transport)
    }
}

impl<L, T> Node<L, T>
where
    L: IsLog + DeepSizeOf,
    L::Update: Serialize + DeserializeOwned,
    L::Rejection: std::fmt::Display,
    T: Transport,
{
    pub fn with_transport(
        config: Config,
        state: L,
        application: Application<L>,
        transport: T,
    ) -> io::Result<Self> {
        config.validate()?;
        let members = config.members();
        let ids: Vec<_> = members.iter().map(|(_, id)| id.clone()).collect();
        let replica =
            Replica::bootstrap_with_state(config.replica_id.to_string().into(), &ids, state);
        let codec = Codec::new(members.iter().map(|(id, _)| id.0));
        let handle = NodeHandle {
            requests: Arc::new(Mutex::new(Requests {
                queue: VecDeque::new(),
                updates: 0,
            })),
            stopped: Arc::new(AtomicBool::new(false)),
            timeout: Duration::from_millis(config.request_timeout_ms.get()),
        };
        let now = Instant::now();
        Ok(Self {
            next_pull: now + Duration::from_millis(config.pull_interval_ms.get()),
            next_noop: config
                .noop_interval_ms
                .map(|ms| now + Duration::from_millis(ms.get())),
            next_memory: now + Duration::from_millis(config.memory_usage_interval_ms.get()),
            recovery_peers: config
                .peers
                .iter()
                .map(|peer| (peer.replica_id, RecoveryPeer::default()))
                .collect(),
            config,
            replica,
            transport,
            codec,
            application,
            handle,
            pending: Vec::new(),
            pull_cursor: 0,
            pending_pulls: VecDeque::new(),
            admission_paused: false,
            admission_pauses: 0,
        })
    }

    pub fn handle(&self) -> NodeHandle<L::Command> {
        self.handle.clone()
    }
    pub fn replica(&self) -> &CoreReplica<L> {
        &self.replica
    }
    pub fn replica_mut(&mut self) -> &mut CoreReplica<L> {
        &mut self.replica
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    pub fn log_memory_usage_bytes(&self) -> usize {
        self.replica.state().deep_size_of()
    }

    /// Check before dequeuing each operation from an embedded client workload.
    pub fn client_admission_open(&mut self) -> bool {
        let threshold = admission_threshold(self.config.peers.len() + 1);
        let blocked = self
            .config
            .peers
            .iter()
            .filter(|peer| self.transport.blocks_admission(peer.replica_id))
            .take(threshold)
            .count();
        let paused = blocked >= threshold;
        self.admission_pauses += u64::from(paused && !self.admission_paused);
        self.admission_paused = paused;
        !paused
    }

    pub fn client_admission_pauses(&self) -> u64 {
        self.admission_pauses
    }

    /// Apply and push a local command, including protocol no-ops from hooks.
    /// Checks for admission belong at the client dequeue site.
    pub fn broadcast(&mut self, command: L::Command) -> io::Result<EventId> {
        self.apply(command).map_err(|(_, error)| error)
    }

    fn apply(&mut self, command: L::Command) -> Result<EventId, (bool, io::Error)> {
        // Preflight the full next event before mutating state, including its clock
        // and commitment metadata. As in the core API, prepare should be pure.
        let mut version = self.replica.delivered_version().clone();
        version.increment();
        let preview = Event::new(
            EventId::from(&version),
            Lamport::from(&version),
            self.replica.prepare(command.clone()),
            version,
        );
        self.codec
            .encode_event(&preview)
            .map_err(|error| (false, error))?;
        let message = self.replica.send(command).map_err(|error| {
            (
                false,
                io::Error::new(io::ErrorKind::InvalidInput, error.to_string()),
            )
        })?;
        let bytes = self
            .codec
            .encode_event(message.event())
            .map_err(|error| (true, error))?;
        for peer in &self.config.peers {
            // Send failures leave the event in TCSB history for later pulls.
            let _ = self
                .transport
                .send_broadcast(peer.replica_id, bytes.clone());
        }
        Ok(message.event().id().clone())
    }

    fn submit(&mut self, command: L::Command, deadline: Instant, reply: CommitReply) {
        let weak = matches!(reply, CommitReply::Update { wait: false, .. });
        if Instant::now() >= deadline {
            reply.failure(
                false,
                io::ErrorKind::TimedOut,
                "request expired before application",
            );
        } else if !weak && self.pending.len() >= self.config.http_consistent_limit.get() {
            reply.failure(
                false,
                io::ErrorKind::WouldBlock,
                "too many pending commitment requests",
            );
        } else {
            match (self.apply(command), reply) {
                (Ok(_), CommitReply::Update { wait: false, reply }) => {
                    let _ = reply.send(UpdateResult::success());
                }
                (Ok(event), reply) => self.pending.push(Pending {
                    event,
                    deadline,
                    reply,
                }),
                (Err((applied, error)), reply) => {
                    reply.failure(applied, io::ErrorKind::InvalidInput, error.to_string());
                }
            }
        }
    }

    /// Execute one bounded iteration. Useful when embedding in another event loop.
    pub fn tick(&mut self) -> io::Result<()> {
        for packet in self.transport.poll()? {
            if Codec::is_pull(&packet.bytes) {
                if packet.bytes.len() <= MAX_FRAME_BYTES
                    && let Some(peer) = self.recovery_peers.get_mut(&packet.peer)
                    && peer.pull.replace(packet.bytes).is_none()
                {
                    self.pending_pulls.push_back(packet.peer);
                }
                continue;
            }
            match self
                .codec
                .decode::<L::Update>(&packet.bytes, packet.peer, self.config.replica_id)
            {
                Ok(Incoming::Event(message)) => self.replica.receive(message),
                Ok(Incoming::Batch(message)) => self.replica.receive_batch(message),
                Ok(Incoming::Pull(_)) => unreachable!("pull classified by its wire tag"),
                Err(error) => eprintln!("discarding invalid message from {}: {error}", packet.peer),
            }
        }
        self.service_pulls()?;
        for _ in 0..REQUESTS_PER_TICK {
            let admit_updates = self.client_admission_open();
            let Some(request) = self
                .handle
                .requests
                .try_lock()
                .ok()
                .and_then(|mut requests| requests.pop(admit_updates))
            else {
                break;
            };
            match request {
                ClientRequest::Query { health, reply } => {
                    let body = if health {
                        json!({"status":"ok", "replica_id":self.config.replica_id, "replica_name":self.config.replica_name})
                    } else {
                        state_response(&self.config, (self.application.query)(&self.replica))
                    };
                    let _ = reply.send(body);
                }
                ClientRequest::CommitQuery { deadline, reply } => {
                    self.submit(
                        (self.application.no_op)(),
                        deadline,
                        CommitReply::Query(reply),
                    );
                }
                ClientRequest::Update {
                    command,
                    wait,
                    deadline,
                    reply,
                } => {
                    let now = Instant::now();
                    self.next_noop = self
                        .config
                        .noop_interval_ms
                        .map(|ms| now + Duration::from_millis(ms.get()));
                    self.submit(command, deadline, CommitReply::Update { wait, reply });
                }
            }
        }
        let now = Instant::now();
        if now >= self.next_pull {
            self.next_pull = now + Duration::from_millis(self.config.pull_interval_ms.get());
            let count = self.config.pull_peer_count.min(self.config.peers.len());
            if count > 0 {
                let bytes = self.codec.encode_pull(self.replica.delivered_version())?;
                for _ in 0..count {
                    let peer = &self.config.peers[self.pull_cursor];
                    self.pull_cursor = (self.pull_cursor + 1) % self.config.peers.len();
                    let _ = self
                        .transport
                        .send_recovery(peer.replica_id, bytes.clone(), true);
                }
            }
        }
        if self.next_noop.is_some_and(|deadline| now >= deadline) {
            self.broadcast((self.application.no_op)())?;
            self.next_noop = self
                .config
                .noop_interval_ms
                .map(|ms| Instant::now() + Duration::from_millis(ms.get()));
        }
        let committed = self.application.committed;
        self.pending.retain(|pending| {
            if committed(&self.replica, &pending.event) {
                pending.reply.success(|| {
                    state_response(&self.config, (self.application.query_stable)(&self.replica))
                });
            } else if now >= pending.deadline {
                let message = match pending.reply {
                    CommitReply::Update { .. } => "commitment timeout; update remains applied",
                    CommitReply::Query(_) => "commitment timeout; query barrier remains applied",
                };
                pending
                    .reply
                    .failure(true, io::ErrorKind::TimedOut, message);
            } else {
                return true;
            }
            false
        });
        if self.config.memory_usage_enabled && now >= self.next_memory {
            self.next_memory =
                now + Duration::from_millis(self.config.memory_usage_interval_ms.get());
            println!(
                "{}",
                json!({"type":"log_memory_usage", "replica_id":self.config.replica_id, "replica_name":self.config.replica_name,
                "timestamp_unix_ms":SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
                "log_memory_bytes":self.log_memory_usage_bytes()})
            );
        }
        Ok(())
    }

    fn service_pulls(&mut self) -> io::Result<()> {
        for _ in 0..RECOVERY_RESPONSES_PER_TICK {
            let Some(id) = self.pending_pulls.pop_front() else {
                break;
            };
            let peer = self.recovery_peers.get_mut(&id).unwrap();
            let request = peer.pull.take().unwrap();
            match self
                .codec
                .decode::<L::Update>(&request, id, self.config.replica_id)
            {
                Ok(Incoming::Pull(since)) => {
                    let recovery = self.replica.recovery(since);
                    let bytes = self.codec.encode_recovery(
                        &recovery,
                        peer.first_origin,
                        self.config.recovery_max_events.get(),
                        self.config.recovery_max_bytes.get(),
                    )?;
                    // Rotate the first origin even after a failed enqueue.
                    // The next request's own delivered clock sets the ranges.
                    peer.first_origin = (peer.first_origin + 1) % (self.config.peers.len() + 1);
                    if let Some(bytes) = bytes {
                        let _ = self.transport.send_recovery(id, bytes, false);
                    }
                }
                Ok(_) => unreachable!("pull classified by its wire tag"),
                Err(error) => eprintln!("discarding invalid message from {id}: {error}"),
            }
        }
        Ok(())
    }

    /// Run until the handle is stopped or an error occurs. Pass `None` for the
    /// built-in protocols, or a callback for external commitment/protocol work.
    pub fn run(&mut self, mut hook: Option<&mut TickHook<'_, L, T>>) -> io::Result<()>
    where
        L::Command: DeserializeOwned + Send + 'static,
    {
        let api = self
            .config
            .http_port
            .map(|port| {
                http_api::start(
                    port,
                    self.handle(),
                    self.config.http_optimistic_limit.get(),
                    self.config.http_consistent_limit.get(),
                )
            })
            .transpose()?;
        let result = (|| {
            while !self.handle.is_stopped() {
                self.tick()?;
                if let Some(hook) = hook.as_mut() {
                    hook(self)?;
                }
                thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        })();
        self.handle.stop();
        self.transport.shutdown();
        self.finish_pending();
        drop(api);
        result
    }
}

impl<L: IsLog, T> Node<L, T> {
    fn finish_pending(&mut self) {
        for pending in self.pending.drain(..) {
            pending.reply.failure(
                true,
                io::ErrorKind::BrokenPipe,
                "node stopped before commitment",
            );
        }
        let queued = {
            let mut requests = self.handle.requests.lock().unwrap();
            requests.updates = 0;
            std::mem::take(&mut requests.queue)
        };
        for request in queued {
            let reply = match request {
                ClientRequest::Update { wait, reply, .. } => CommitReply::Update { wait, reply },
                ClientRequest::CommitQuery { reply, .. } => CommitReply::Query(reply),
                ClientRequest::Query { .. } => continue,
            };
            reply.failure(
                false,
                io::ErrorKind::BrokenPipe,
                "node stopped before application",
            );
        }
    }
}

impl<L: IsLog, T> Drop for Node<L, T> {
    fn drop(&mut self) {
        self.handle.stop();
        self.finish_pending();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Packet;
    use moirai_protocol::{
        commitment::examples::commit_set::{CommitSet, SetUpdate},
        state::po_log::VecLog,
    };
    use std::collections::BTreeSet;

    type Log = VecLog<CommitSet<String>>;
    type Update = SetUpdate<String>;

    #[derive(Default)]
    struct ScriptedTransport {
        incoming: Vec<Packet>,
        recovery: Vec<(u16, Arc<[u8]>, bool)>,
        blocked: BTreeSet<u16>,
        rejected: Vec<u16>,
    }

    impl Transport for ScriptedTransport {
        fn poll(&mut self) -> io::Result<Vec<Packet>> {
            Ok(std::mem::take(&mut self.incoming))
        }

        fn send(&mut self, peer: u16, _bytes: Arc<[u8]>) -> io::Result<()> {
            if self.blocked.contains(&peer) {
                self.rejected.push(peer);
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if peer == 2 {
                self.blocked.insert(peer);
            }
            Ok(())
        }

        fn send_recovery(&mut self, peer: u16, bytes: Arc<[u8]>, request: bool) -> io::Result<()> {
            self.recovery.push((peer, bytes, request));
            Ok(())
        }

        fn blocks_admission(&self, peer: u16) -> bool {
            self.blocked.contains(&peer)
        }
    }

    #[test]
    fn majority_threshold_matches_odd_even_and_solo_memberships() {
        for (n, threshold) in [(1, 1), (3, 2), (4, 2), (5, 3), (6, 3)] {
            assert_eq!(admission_threshold(n), threshold);
            let mut node = node(n as u16);
            node.transport.blocked = (2..=threshold as u16).collect();
            assert!(node.client_admission_open(), "n={n}");
            if n > 1 {
                node.transport.blocked.insert(threshold as u16 + 1);
                assert!(!node.client_admission_open(), "n={n}");
                assert!(!node.client_admission_open(), "n={n}");
                assert_eq!(node.client_admission_pauses(), 1);
                node.transport.blocked.remove(&2);
                assert!(node.client_admission_open(), "n={n}");
            }
        }
    }

    fn node(n: u16) -> Node<Log, ScriptedTransport> {
        let peers: Vec<_> = (2..=n)
            .map(|id| json!({"replica_id":id,"address":"127.0.0.1:1"}))
            .collect();
        let config = serde_json::from_value(json!({
            "replica_id": 1,
            "listen_port": 0,
            "peers": peers,
            "pull_peer_count": 1,
            "noop_interval_ms": 1000,
            "memory_usage_enabled": false,
        }))
        .unwrap();
        Node::with_transport(
            config,
            Log::default(),
            Application {
                query: |_| json!(null),
                query_stable: |_| json!(null),
                committed: |replica, _| {
                    replica.delivered_version().sum() > replica.delivered_version().origin_seq()
                },
                no_op: || SetUpdate::NoOp,
            },
            ScriptedTransport::default(),
        )
        .unwrap()
    }

    #[test]
    fn pauses_between_updates_and_keeps_reception_recovery_commitment_and_noops_running() {
        let mut node = node(3);
        node.transport.blocked.insert(3);
        let handle = node.handle();
        let first = handle.update(Update::Add("retained".into()), true).unwrap();
        let second = handle.update(Update::Add("later".into()), false).unwrap();
        let health = handle.health().unwrap();

        node.tick().unwrap();
        assert_eq!(node.replica.delivered_version().origin_seq(), 1);
        assert!(node.transport.rejected.contains(&3));
        assert!(second.try_recv().is_err());
        assert!(first.try_recv().is_err());
        assert_eq!(health.try_recv().unwrap()["status"], "ok");

        let mut peer = CoreReplica::<Log>::bootstrap("2".into(), &["1", "2", "3"]);
        let requester = CoreReplica::<Log>::bootstrap("3".into(), &["1", "2", "3"]);
        let remote = peer.send(Update::NoOp).unwrap();
        node.transport.incoming.push(Packet {
            peer: 2,
            bytes: node.codec.encode_event(remote.event()).unwrap().to_vec(),
        });
        node.transport.incoming.push(Packet {
            peer: 3,
            bytes: node
                .codec
                .encode_pull(requester.delivered_version())
                .unwrap()
                .to_vec(),
        });
        node.next_noop = Some(Instant::now());
        node.next_pull = Instant::now();
        node.tick().unwrap();

        assert_eq!(node.replica.delivered_version().origin_seq(), 2); // Includes an idle no-op.
        assert_eq!(node.replica.delivered_version().sum(), 3); // Includes the remote no-op.
        assert!(first.try_recv().unwrap().success); // The waiting update committed.
        assert!(second.try_recv().is_err());
        assert_eq!(node.client_admission_pauses(), 1);
        let (_, bytes, _) = node
            .transport
            .recovery
            .iter()
            .find(|(id, _, request)| *id == 3 && !request)
            .unwrap();
        let Incoming::Batch(batch) = node.codec.decode::<Update>(bytes, 1, 3).unwrap() else {
            panic!()
        };
        assert!(
            batch
                .batch()
                .events()
                .iter()
                .any(|event| matches!(event.op(), Update::Add(value) if value == "retained"))
        );
        assert!(
            node.transport
                .recovery
                .iter()
                .any(|(_, _, request)| *request)
        );

        node.transport.blocked.remove(&3);
        node.tick().unwrap();
        assert!(second.try_recv().unwrap().success);
        assert_eq!(node.replica.delivered_version().origin_seq(), 3);
    }

    #[test]
    fn duplicate_pulls_are_coalesced_and_response_work_is_capped_per_tick() {
        let mut node = node(7);
        node.broadcast(Update::NoOp).unwrap();
        for id in 2..=7 {
            let requester = CoreReplica::<Log>::bootstrap(
                id.to_string().into(),
                &["1", "2", "3", "4", "5", "6", "7"],
            );
            let bytes = node
                .codec
                .encode_pull(requester.delivered_version())
                .unwrap()
                .to_vec();
            for _ in 0..10 {
                node.transport.incoming.push(Packet {
                    peer: id,
                    bytes: bytes.clone(),
                });
            }
        }
        node.tick().unwrap();
        assert_eq!(node.transport.recovery.len(), RECOVERY_RESPONSES_PER_TICK);
        node.tick().unwrap();
        let ids: Vec<_> = node
            .transport
            .recovery
            .iter()
            .map(|(id, _, _)| *id)
            .collect();
        assert_eq!(ids, (2..=7).collect::<Vec<_>>());
    }
}
