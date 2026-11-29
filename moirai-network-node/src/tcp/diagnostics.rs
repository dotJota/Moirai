use super::PeerDiagnostics;
use serde::Serialize;
use std::{
    collections::VecDeque,
    net::TcpStream,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TrafficClass {
    Broadcast,
    Recovery,
    Handshake,
}

#[derive(Clone, Copy)]
pub(super) struct Active {
    pub class: TrafficClass,
    pub submitted: Instant,
    pub remaining: usize,
}

#[derive(Clone, Copy, Default, Serialize)]
pub struct WriterCounters {
    pub broadcast_frames_accepted: u64,
    pub recovery_frames_accepted: u64,
    pub broadcast_payload_bytes_accepted: u64,
    pub recovery_payload_bytes_accepted: u64,
    pub socket_bytes_accepted: u64,
    pub write_would_block: u64,
    pub writability_wait_ns: u64,
    pub max_writability_wait_ns: u64,
}

impl WriterCounters {
    pub(super) fn add(self, other: Self) -> Self {
        Self {
            broadcast_frames_accepted: self.broadcast_frames_accepted
                + other.broadcast_frames_accepted,
            recovery_frames_accepted: self.recovery_frames_accepted
                + other.recovery_frames_accepted,
            broadcast_payload_bytes_accepted: self.broadcast_payload_bytes_accepted
                + other.broadcast_payload_bytes_accepted,
            recovery_payload_bytes_accepted: self.recovery_payload_bytes_accepted
                + other.recovery_payload_bytes_accepted,
            socket_bytes_accepted: self.socket_bytes_accepted + other.socket_bytes_accepted,
            write_would_block: self.write_would_block + other.write_would_block,
            writability_wait_ns: self
                .writability_wait_ns
                .saturating_add(other.writability_wait_ns),
            max_writability_wait_ns: self
                .max_writability_wait_ns
                .max(other.max_writability_wait_ns),
        }
    }
}

pub(super) fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Default)]
pub(super) struct WriterState {
    pub broadcast: VecDeque<Instant>,
    pub recovery: VecDeque<Instant>,
    pub active: Option<Active>,
    pub wait: Option<Instant>,
    pub totals: WriterCounters,
}

impl WriterState {
    pub fn accepted(&mut self, n: usize, payload: bool) {
        self.totals.socket_bytes_accepted += n as u64;
        let active = self.active.as_mut().unwrap();
        active.remaining -= n;
        match active.class {
            TrafficClass::Broadcast => {
                self.totals.broadcast_payload_bytes_accepted += if payload { n as u64 } else { 0 };
                self.totals.broadcast_frames_accepted += u64::from(active.remaining == 0);
            }
            TrafficClass::Recovery => {
                self.totals.recovery_payload_bytes_accepted += if payload { n as u64 } else { 0 };
                self.totals.recovery_frames_accepted += u64::from(active.remaining == 0);
            }
            TrafficClass::Handshake => {}
        }
        if active.remaining == 0 {
            self.active = None;
        }
    }

    pub fn start_wait(&mut self, now: Instant) {
        self.totals.write_would_block += 1;
        self.wait = Some(now);
    }

    pub fn finish_wait(&mut self, now: Instant) {
        let elapsed = nanos(now.duration_since(self.wait.take().unwrap()));
        self.totals.writability_wait_ns = self.totals.writability_wait_ns.saturating_add(elapsed);
        self.totals.max_writability_wait_ns = self.totals.max_writability_wait_ns.max(elapsed);
    }
}

#[derive(Default, Serialize)]
pub struct WriterGauges {
    pub broadcast_queued_frames: usize,
    pub recovery_queued_frames: usize,
    pub oldest_broadcast_age_ns: Option<u64>,
    pub oldest_recovery_age_ns: Option<u64>,
    pub active_frame: Option<ActiveFrame>,
    pub waiting_for_writability: bool,
    pub current_writability_wait_ns: Option<u64>,
}

#[derive(Serialize)]
pub struct ActiveFrame {
    pub traffic_class: TrafficClass,
    pub age_ns: u64,
    pub remaining_bytes: usize,
}

impl WriterState {
    pub fn snapshot(&self, now: Instant) -> (WriterCounters, WriterGauges) {
        let age = |start| nanos(now.saturating_duration_since(start));
        let active = self.active;
        let oldest = |queued, active| [queued, active].into_iter().flatten().min();
        let broadcast = self.broadcast.front().copied();
        let outstanding = |queued, class| {
            oldest(
                queued,
                active
                    .filter(|frame| frame.class == class)
                    .map(|frame| frame.submitted),
            )
            .map(age)
        };
        let current = self.wait.map(age);
        let mut totals = self.totals;
        let elapsed = current.unwrap_or_default();
        totals.writability_wait_ns = totals.writability_wait_ns.saturating_add(elapsed);
        totals.max_writability_wait_ns = totals.max_writability_wait_ns.max(elapsed);
        (
            totals,
            WriterGauges {
                broadcast_queued_frames: self.broadcast.len(),
                recovery_queued_frames: self.recovery.len(),
                oldest_broadcast_age_ns: outstanding(broadcast, TrafficClass::Broadcast),
                oldest_recovery_age_ns: outstanding(
                    self.recovery.front().copied(),
                    TrafficClass::Recovery,
                ),
                active_frame: active.map(|frame| ActiveFrame {
                    traffic_class: frame.class,
                    age_ns: age(frame.submitted),
                    remaining_bytes: frame.remaining,
                }),
                waiting_for_writability: current.is_some(),
                current_writability_wait_ns: current,
            },
        )
    }
}

#[derive(Serialize)]
pub struct ConnectionDiagnostics {
    pub peer_id: u16,
    pub traffic_plane: &'static str,
    pub connected: bool,
    pub connection_generation: u64,
    #[serde(flatten)]
    pub outgoing: PeerDiagnostics,
    #[serde(flatten)]
    pub writer: WriterCounters,
    #[serde(flatten)]
    pub outstanding: WriterGauges,
    pub tcp: Option<TcpDiagnostics>,
    pub broadcast_queued_bytes: usize,
    pub recovery_queued_bytes: usize,
    pub accounted_outstanding_bytes: usize,
    pub congested: bool,
    pub congestion_transitions: u64,
    pub tcp_accounting_available: bool,
}

#[derive(Default, Serialize)]
pub struct TcpDiagnostics {
    pub send_queue_bytes: Option<u32>,
    pub not_sent_bytes: Option<u32>,
    pub unacked_segments: Option<u32>,
    pub total_retransmissions: Option<u32>,
    pub smoothed_rtt_us: Option<u32>,
    pub rtt_variation_us: Option<u32>,
    pub congestion_window_segments: Option<u32>,
    pub sender_mss_bytes: Option<u32>,
    pub local_receive_space_bytes: Option<u32>,
}

#[cfg(target_os = "linux")]
pub(super) fn send_queue_bytes(socket: &TcpStream) -> Option<u32> {
    use std::os::fd::AsRawFd;
    output_queue(socket.as_raw_fd(), libc::TIOCOUTQ)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn send_queue_bytes(_socket: &TcpStream) -> Option<u32> {
    None
}

#[cfg(target_os = "linux")]
fn output_queue(fd: std::os::fd::RawFd, request: libc::Ioctl) -> Option<u32> {
    let mut bytes: libc::c_int = 0;
    // Linux output-queue ioctls write one int.
    let status = unsafe { libc::ioctl(fd, request, &mut bytes) };
    if status == 0 {
        u32::try_from(bytes).ok()
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
pub(super) fn tcp_state(socket: &TcpStream) -> Option<TcpDiagnostics> {
    use std::os::fd::AsRawFd;
    Some(linux_tcp_state(socket.as_raw_fd()))
}

#[cfg(target_os = "linux")]
fn linux_tcp_state(fd: std::os::fd::RawFd) -> TcpDiagnostics {
    use std::mem::{offset_of, size_of};

    // Linux SIOCOUTQNSD reports only bytes not yet transmitted.
    const SIOCOUTQNSD: libc::Ioctl = 0x894b;
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut len = size_of::<libc::tcp_info>() as libc::socklen_t;
    // TCP_INFO writes at most len bytes into the initialized ABI structure.
    let status = unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&mut info as *mut libc::tcp_info).cast(),
            &mut len,
        )
    };
    macro_rules! field {
        ($name:ident) => {
            (status == 0 && len as usize >= offset_of!(libc::tcp_info, $name) + size_of::<u32>())
                .then_some(info.$name)
        };
    }
    TcpDiagnostics {
        send_queue_bytes: output_queue(fd, libc::TIOCOUTQ),
        not_sent_bytes: output_queue(fd, SIOCOUTQNSD),
        unacked_segments: field!(tcpi_unacked),
        total_retransmissions: field!(tcpi_total_retrans),
        smoothed_rtt_us: field!(tcpi_rtt),
        rtt_variation_us: field!(tcpi_rttvar),
        congestion_window_segments: field!(tcpi_snd_cwnd),
        sender_mss_bytes: field!(tcpi_snd_mss),
        local_receive_space_bytes: field!(tcpi_rcv_space),
    }
}

#[cfg(not(target_os = "linux"))]
pub(super) fn tcp_state(_socket: &TcpStream) -> Option<TcpDiagnostics> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_kernel_probes_serialize_as_null() {
        let tcp = serde_json::to_value(linux_tcp_state(-1)).unwrap();
        assert!(
            tcp.as_object()
                .unwrap()
                .values()
                .all(serde_json::Value::is_null)
        );
    }

    #[test]
    fn active_age_and_current_wait_are_sampled_without_double_counting() {
        let start = Instant::now();
        let at = |ns| start + Duration::from_nanos(ns);
        let mut state = WriterState::default();
        state.active = Some(Active {
            class: TrafficClass::Recovery,
            submitted: start,
            remaining: 10,
        });
        state.accepted(4, false);
        state.accepted(2, true);
        state.start_wait(at(10));
        let (totals, gauges) = state.snapshot(at(30));
        assert_eq!(totals.recovery_frames_accepted, 0);
        assert_eq!(totals.recovery_payload_bytes_accepted, 2);
        assert_eq!(totals.socket_bytes_accepted, 6);
        assert_eq!(totals.writability_wait_ns, 20);
        assert_eq!(totals.max_writability_wait_ns, 20);
        assert_eq!(gauges.current_writability_wait_ns, Some(20));
        assert_eq!(gauges.oldest_recovery_age_ns, Some(30));
        assert_eq!(gauges.active_frame.unwrap().remaining_bytes, 4);
        assert_eq!(state.snapshot(at(40)).0.writability_wait_ns, 30);
        state.finish_wait(at(50));
        state.accepted(4, true);
        let (totals, gauges) = state.snapshot(at(80));
        assert_eq!(totals.writability_wait_ns, 40);
        assert_eq!(totals.recovery_frames_accepted, 1);
        assert!(!gauges.waiting_for_writability);
        assert!(gauges.oldest_recovery_age_ns.is_none());
        assert!(gauges.active_frame.is_none());
    }
}
