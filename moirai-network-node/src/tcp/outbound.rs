use super::{
    Frame,
    diagnostics::{Active, TrafficClass, WriterState, send_queue_bytes},
};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, Write},
    net::{Shutdown, TcpStream},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const COMMANDS: usize = 256;
const COMMANDS_PER_ROUND: usize = 32;
const PEERS_PER_ROUND: usize = 32;
const WRITES_PER_VISIT: usize = 32;
const PROBE_INTERVAL: Duration = Duration::from_millis(5);

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub queue: usize,
    pub high: usize,
    pub low: usize,
    pub quantum: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            queue: 2_097_152,
            high: 65_536,
            low: 32_768,
            quantum: 16_384,
        }
    }
}

pub(super) struct Link {
    pub socket: TcpStream,
    pub status: Mutex<Status>,
}

#[derive(Default)]
pub(super) struct Status {
    pub metrics: WriterState,
    pub failed: bool,
    pub retired: bool,
    pub broadcast_bytes: usize,
    pub recovery_bytes: usize,
    pub tcp: Option<usize>,
    pub accepted_since_probe: usize,
    pub congested: bool,
    pub congestion_transitions: u64,
    request_queued: bool,
}

impl Status {
    pub fn outstanding(&self) -> usize {
        self.broadcast_bytes
            + self.recovery_bytes
            + self.metrics.active.map_or(0, |frame| frame.remaining)
            + self.tcp.unwrap_or_default()
            + self.accepted_since_probe
    }

    fn update_pressure(&mut self, limits: Limits) {
        let bytes = self.outstanding();
        let congested = if self.congested {
            bytes > limits.low
        } else {
            bytes >= limits.high
        };
        self.congestion_transitions += u64::from(congested != self.congested);
        self.congested = congested;
    }

    fn probe(&mut self, bytes: Option<usize>, limits: Limits) {
        if let Some(bytes) = bytes {
            self.tcp = Some(bytes);
            self.accepted_since_probe = 0;
        }
        self.update_pressure(limits);
    }
}

pub(super) struct Command {
    pub bytes: Frame,
    pub destinations: Vec<u64>,
    pub class: TrafficClass,
    pub request: bool,
}

struct FrameWrite {
    bytes: Frame,
    offset: usize,
}

impl FrameWrite {
    fn new(bytes: Frame) -> Self {
        Self { bytes, offset: 0 }
    }

    fn len(&self) -> usize {
        self.bytes.len() + 4
    }

    fn write(&mut self, socket: &mut impl Write, limit: usize) -> io::Result<usize> {
        let prefix = (self.bytes.len() as u32).to_be_bytes();
        let rest = if self.offset < 4 {
            &prefix[self.offset..]
        } else {
            &self.bytes[self.offset - 4..]
        };
        let n = socket.write(&rest[..rest.len().min(limit)])?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.offset += n;
        Ok(n)
    }
}

struct QueueFrame {
    bytes: Frame,
    request: bool,
}

#[derive(Default)]
struct Queues {
    broadcast: VecDeque<QueueFrame>,
    recovery: VecDeque<QueueFrame>,
    balance: i64,
}

impl Queues {
    fn next(&mut self) -> Option<(TrafficClass, QueueFrame)> {
        use TrafficClass::{Broadcast, Recovery};
        let class = match (self.broadcast.is_empty(), self.recovery.is_empty()) {
            (true, true) => return None,
            (false, false) if self.balance > 0 => Recovery,
            (false, false) => Broadcast,
            (true, false) => {
                self.balance = 0;
                return self.recovery.pop_front().map(|f| (Recovery, f));
            }
            (false, true) => {
                self.balance = 0;
                return self.broadcast.pop_front().map(|f| (Broadcast, f));
            }
        };
        let frame = match class {
            Broadcast => self.broadcast.pop_front().unwrap(),
            _ => self.recovery.pop_front().unwrap(),
        };
        let cost = (frame.bytes.len() + 4) as i64;
        self.balance += if class == Broadcast { cost } else { -cost };
        Some((class, frame))
    }
}

struct Output {
    link: Arc<Link>,
    queues: Queues,
    active: Option<FrameWrite>,
    waiting: bool,
}

impl Output {
    fn visit(&mut self, limits: Limits) {
        let link = self.link.clone();
        self.visit_with(limits, |frame, allowance| {
            frame.write(&mut &link.socket, allowance)
        });
    }

    fn visit_with(
        &mut self,
        limits: Limits,
        mut write: impl FnMut(&mut FrameWrite, usize) -> io::Result<usize>,
    ) {
        let mut allowance = limits.quantum;
        for _ in 0..WRITES_PER_VISIT {
            if allowance == 0 {
                break;
            }
            if self.active.is_none() {
                let Some((class, frame)) = self.queues.next() else {
                    break;
                };
                let write = FrameWrite::new(frame.bytes);
                let mut status = self.link.status.lock().unwrap();
                if status.retired {
                    return;
                }
                let submitted = if class == TrafficClass::Broadcast {
                    status.broadcast_bytes -= write.len();
                    status.metrics.broadcast.pop_front().unwrap()
                } else {
                    status.recovery_bytes -= write.len();
                    if frame.request {
                        status.request_queued = false;
                    }
                    status.metrics.recovery.pop_front().unwrap()
                };
                status.metrics.active = Some(Active {
                    class,
                    submitted,
                    remaining: write.len(),
                });
                self.active = Some(write);
            }
            let frame = self.active.as_mut().unwrap();
            let payload = frame.offset >= 4;
            let result = write(frame, allowance);
            let mut status = self.link.status.lock().unwrap();
            if status.retired {
                return;
            }
            match result {
                Ok(n) => {
                    allowance -= n;
                    // One writer takes queue samples and performs writes. Accepted
                    // bytes stay accounted until its next successful kernel sample.
                    #[cfg(target_os = "linux")]
                    {
                        status.accepted_since_probe += n;
                    }
                    status.metrics.accepted(n, payload);
                    status.update_pressure(limits);
                    if frame.offset == frame.len() {
                        self.active = None;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    status.metrics.start_wait(Instant::now());
                    self.waiting = true;
                    break;
                }
                Err(_) => {
                    status.failed = true;
                    drop(status);
                    let _ = self.link.socket.shutdown(Shutdown::Both);
                    break;
                }
            }
        }
    }

    fn has_work(&self) -> bool {
        self.active.is_some()
            || !self.queues.broadcast.is_empty()
            || !self.queues.recovery.is_empty()
    }
}

#[derive(Clone)]
struct Registration {
    link: Arc<Link>,
    hello: Frame,
}

#[derive(Default)]
struct Mailbox {
    commands: VecDeque<Command>,
    registrations: BTreeMap<u64, Registration>,
    revision: u64,
    stop: bool,
}

impl Mailbox {
    fn push(&mut self, command: Command) -> Result<(), Command> {
        if self.commands.len() >= COMMANDS {
            return Err(command);
        }
        self.commands.push_back(command);
        Ok(())
    }
}

pub(super) struct Outbound {
    mailbox: Arc<Mutex<Mailbox>>,
    worker: Option<JoinHandle<()>>,
    #[cfg(unix)]
    wake: std::os::unix::net::UnixStream,
    pub limits: Limits,
}

impl Outbound {
    pub fn start(limits: Limits) -> io::Result<Self> {
        let mailbox = Arc::new(Mutex::new(Mailbox::default()));
        let inbox = mailbox.clone();
        #[cfg(unix)]
        let (wake, reader) = std::os::unix::net::UnixStream::pair()?;
        #[cfg(unix)]
        {
            wake.set_nonblocking(true)?;
            reader.set_nonblocking(true)?;
        }
        let worker = thread::Builder::new()
            .name("moirai-outbound".into())
            .spawn(move || {
                run(
                    inbox,
                    limits,
                    #[cfg(unix)]
                    reader,
                );
            })?;
        Ok(Self {
            mailbox,
            worker: Some(worker),
            limits,
            #[cfg(unix)]
            wake,
        })
    }

    fn wake(&self) {
        #[cfg(unix)]
        {
            let _ = (&self.wake).write(&[0]);
        }
        #[cfg(not(unix))]
        if let Some(worker) = &self.worker {
            worker.thread().unpark();
        }
    }

    pub fn failed(&self) -> bool {
        self.worker.as_ref().is_some_and(JoinHandle::is_finished)
    }

    pub fn full(&self) -> bool {
        self.mailbox.lock().unwrap().commands.len() >= COMMANDS
    }

    pub fn attach(&self, token: u64, socket: &TcpStream, hello: Frame) -> io::Result<Arc<Link>> {
        let mut status = Status::default();
        status.metrics.active = Some(Active {
            class: TrafficClass::Handshake,
            submitted: Instant::now(),
            remaining: hello.len() + 4,
        });
        status.update_pressure(self.limits);
        let link = Arc::new(Link {
            socket: socket.try_clone()?,
            status: Mutex::new(status),
        });
        let mut mailbox = self.mailbox.lock().unwrap();
        mailbox.registrations.insert(
            token,
            Registration {
                link: link.clone(),
                hello,
            },
        );
        mailbox.revision += 1;
        drop(mailbox);
        self.wake();
        Ok(link)
    }

    pub fn detach(&self, token: u64) {
        let mut mailbox = self.mailbox.lock().unwrap();
        if mailbox.registrations.remove(&token).is_some() {
            mailbox.revision += 1;
        }
        drop(mailbox);
        self.wake();
    }

    /// Reserve space at submission, so ingress, peer queues and active frames
    /// share one application byte bound. A full mailbox leaves the reservation
    /// with the caller's single deferred command.
    pub fn reserve(
        &self,
        link: &Link,
        class: TrafficClass,
        len: usize,
        request: bool,
    ) -> io::Result<bool> {
        let mut status = link.status.lock().unwrap();
        if status.failed || status.retired || self.failed() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        if request && status.request_queued {
            return Ok(false);
        }
        let bytes = if class == TrafficClass::Broadcast {
            status.broadcast_bytes
        } else {
            status.recovery_bytes
        };
        let cap = if class == TrafficClass::Broadcast {
            self.limits.queue
        } else {
            super::MAX_FRAME_BYTES + 4
        };
        let active = status
            .metrics
            .active
            .filter(|active| active.class == class)
            .map_or(0, |active| active.remaining);
        if bytes + active + len > cap {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let now = Instant::now();
        if class == TrafficClass::Broadcast {
            status.broadcast_bytes += len;
            status.metrics.broadcast.push_back(now);
        } else {
            status.recovery_bytes += len;
            status.metrics.recovery.push_back(now);
            status.request_queued |= request;
        }
        status.update_pressure(self.limits);
        Ok(true)
    }

    pub fn submit(&self, command: Command) -> Result<(), Command> {
        let mut mailbox = self.mailbox.lock().unwrap();
        mailbox.push(command)?;
        drop(mailbox);
        self.wake();
        Ok(())
    }

    pub fn shutdown(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.mailbox.lock().unwrap().stop = true;
            self.wake();
            let _ = worker.join();
        }
    }
}

impl Drop for Outbound {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run(
    mailbox: Arc<Mutex<Mailbox>>,
    limits: Limits,
    #[cfg(unix)] mut wake: std::os::unix::net::UnixStream,
) {
    let mut outputs: BTreeMap<u64, Output> = BTreeMap::new();
    let mut revision = 0;
    let mut cursor = 0;
    let mut next_probe = Instant::now();
    loop {
        let (registrations, commands, more_commands) = {
            let mut inbox = mailbox.lock().unwrap();
            if inbox.stop {
                return;
            }
            let registrations = (inbox.revision != revision).then(|| {
                revision = inbox.revision;
                inbox.registrations.clone()
            });
            let count = COMMANDS_PER_ROUND.min(inbox.commands.len());
            let commands: Vec<_> = inbox.commands.drain(..count).collect();
            (registrations, commands, !inbox.commands.is_empty())
        };
        if let Some(registrations) = registrations {
            outputs.retain(|id, _| registrations.contains_key(id));
            for (id, reg) in registrations {
                outputs.entry(id).or_insert_with(|| Output {
                    link: reg.link,
                    queues: Queues::default(),
                    active: Some(FrameWrite::new(reg.hello)),
                    waiting: false,
                });
            }
        }
        for cmd in commands {
            for id in cmd.destinations {
                if let Some(output) = outputs.get_mut(&id) {
                    let queue = if cmd.class == TrafficClass::Broadcast {
                        &mut output.queues.broadcast
                    } else {
                        &mut output.queues.recovery
                    };
                    queue.push_back(QueueFrame {
                        bytes: cmd.bytes.clone(),
                        request: cmd.request,
                    });
                }
            }
        }
        let ids: Vec<_> = outputs.keys().copied().collect();
        if Instant::now() >= next_probe {
            next_probe = Instant::now() + PROBE_INTERVAL;
            for output in outputs.values() {
                let bytes = send_queue_bytes(&output.link.socket).map(|bytes| bytes as usize);
                let mut status = output.link.status.lock().unwrap();
                status.probe(bytes, limits);
            }
        }
        if !ids.is_empty() {
            let visits = ids.len().min(PEERS_PER_ROUND);
            for offset in 0..visits {
                let output = outputs
                    .get_mut(&ids[(cursor + offset) % ids.len()])
                    .unwrap();
                if !output.waiting && output.has_work() && usable(output) {
                    output.visit(limits);
                }
            }
            cursor = (cursor + if visits == ids.len() { 1 } else { visits }) % ids.len();
        }
        let runnable = more_commands
            || outputs
                .values()
                .any(|o| !o.waiting && o.has_work() && usable(o));
        let timeout = if runnable {
            Duration::ZERO
        } else {
            next_probe.saturating_duration_since(Instant::now())
        };
        #[cfg(unix)]
        {
            use std::{io::Read, os::fd::AsRawFd};
            let mut poll = vec![libc::pollfd {
                fd: wake.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            }];
            let mut waiting = Vec::new();
            for (&id, output) in &outputs {
                if output.waiting && usable(output) {
                    waiting.push(id);
                    poll.push(libc::pollfd {
                        fd: output.link.socket.as_raw_fd(),
                        events: libc::POLLOUT,
                        revents: 0,
                    });
                }
            }
            let millis = if outputs.is_empty() && !runnable {
                -1
            } else {
                timeout.as_nanos().div_ceil(1_000_000) as i32
            };
            // poll borrows the initialized descriptors, whose sockets remain alive.
            if unsafe { libc::poll(poll.as_mut_ptr(), poll.len() as _, millis) } > 0 {
                if poll[0].revents != 0 {
                    let _ = wake.read(&mut [0; 4096]);
                }
                for (id, fd) in waiting.into_iter().zip(&poll[1..]) {
                    if fd.revents != 0 {
                        resume(outputs.get_mut(&id).unwrap());
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            if !runnable {
                thread::park_timeout(timeout);
            }
            for output in outputs.values_mut().filter(|output| output.waiting) {
                resume(output);
            }
        }
    }
}

fn usable(output: &Output) -> bool {
    let status = output.link.status.lock().unwrap();
    !status.failed && !status.retired
}

fn resume(output: &mut Output) {
    output.waiting = false;
    output
        .link
        .status
        .lock()
        .unwrap()
        .metrics
        .finish_wait(Instant::now());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_pressure_survives_failed_probes_and_clears_at_the_resume_watermark() {
        let limits = Limits {
            high: 100,
            low: 50,
            ..Limits::default()
        };
        let mut status = Status::default();
        status.probe(Some(90), limits);
        status.metrics.active = Some(Active {
            class: TrafficClass::Broadcast,
            submitted: Instant::now(),
            remaining: 20,
        });
        status.update_pressure(limits);
        assert!(status.congested);
        assert_eq!(status.outstanding(), 110);
        status.metrics.accepted(20, true);
        status.accepted_since_probe = 20;
        assert_eq!(status.outstanding(), 110);
        status.probe(None, limits);
        assert!(status.congested);
        status.probe(Some(110), limits);
        assert_eq!(status.outstanding(), 110);
        status.probe(Some(75), limits);
        assert!(status.congested);
        status.probe(Some(50), limits);
        assert!(!status.congested);
        assert_eq!(status.congestion_transitions, 2);
        status.probe(Some(101), limits);
        assert!(status.congested); // TCP alone is sufficient.
    }

    #[test]
    fn unequal_frames_balance_bytes_while_both_classes_have_work() {
        let mut queues = Queues::default();
        for _ in 0..100 {
            queues.broadcast.push_back(QueueFrame {
                bytes: vec![0; 6].into(),
                request: false,
            });
            queues.recovery.push_back(QueueFrame {
                bytes: vec![0; 96].into(),
                request: false,
            });
        }
        let mut broadcast = 0_i64;
        let mut recovery = 0_i64;
        for _ in 0..66 {
            let (class, frame) = queues.next().unwrap();
            if class == TrafficClass::Broadcast {
                broadcast += frame.bytes.len() as i64 + 4;
            } else {
                recovery += frame.bytes.len() as i64 + 4;
            }
            assert!((broadcast - recovery).abs() <= 100);
        }
        assert!(broadcast >= 500 && recovery >= 500);
    }

    fn output() -> (Output, TcpStream) {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let remote = TcpStream::connect(server.local_addr().unwrap()).unwrap();
        let (socket, _) = server.accept().unwrap();
        let link = Arc::new(Link {
            socket,
            status: Mutex::new(Status::default()),
        });
        let mut queues = Queues::default();
        for bytes in [&b"abcdef"[..], &b"xy"[..]] {
            let mut status = link.status.lock().unwrap();
            status.broadcast_bytes += bytes.len() + 4;
            status.metrics.broadcast.push_back(Instant::now());
            queues.broadcast.push_back(QueueFrame {
                bytes: bytes.into(),
                request: false,
            });
        }
        (
            Output {
                link,
                queues,
                active: None,
                waiting: false,
            },
            remote,
        )
    }

    #[test]
    fn a_blocked_peer_yields_and_large_frames_resume_without_interleaving() {
        let limits = Limits {
            quantum: 3,
            ..Limits::default()
        };
        let (mut stalled, _remote) = output();
        let (mut fast, _remote2) = output();
        stalled.visit_with(limits, |_, _| Err(io::ErrorKind::WouldBlock.into()));
        assert!(stalled.waiting);
        let mut stream = Vec::new();
        for _ in 0..6 {
            let before = stream.len();
            fast.visit_with(limits, |frame, allowance| {
                frame.write(&mut stream, allowance)
            });
            assert!(stream.len() - before <= 3);
        }
        assert_eq!(stream, b"\0\0\0\x06abcdef\0\0\0\x02xy");
        assert!(!fast.has_work());
        assert_eq!(
            fast.link
                .status
                .lock()
                .unwrap()
                .metrics
                .totals
                .broadcast_frames_accepted,
            2
        );
        resume(&mut stalled);
        let mut first = Vec::new();
        stalled.visit_with(limits, |frame, allowance| {
            frame.write(&mut first, allowance)
        });
        assert_eq!(first, b"\0\0\0");
    }

    #[test]
    fn saturation_does_not_use_control_capacity() {
        let mut mailbox = Mailbox::default();
        let command = || Command {
            bytes: Arc::from(&b"x"[..]),
            destinations: vec![1],
            class: TrafficClass::Broadcast,
            request: false,
        };
        for _ in 0..COMMANDS {
            assert!(mailbox.push(command()).is_ok());
        }
        assert!(mailbox.push(command()).is_err());
        mailbox.stop = true;
        run(
            Arc::new(Mutex::new(mailbox)),
            Limits::default(),
            #[cfg(unix)]
            std::os::unix::net::UnixStream::pair().unwrap().0,
        );
    }
}
