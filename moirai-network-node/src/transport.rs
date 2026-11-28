use std::{io, sync::Arc};

/// One complete message from a configured peer. Identity is supplied by the adapter.
pub struct Packet {
    pub peer: u16,
    pub bytes: Vec<u8>,
}

/// Implement this interface to add another transport. No Moirai types cross it.
///
/// `poll` must do bounded work, preserving partial reads/writes between calls
/// and servicing any pending broadcasts.
/// `send` queues a complete payload or returns an error without queuing it.
/// Disconnections and full queues can discard messages; periodic pulls repair gaps.
pub trait Transport {
    fn poll(&mut self) -> io::Result<Vec<Packet>>;
    fn send(&mut self, peer: u16, bytes: Arc<[u8]>) -> io::Result<()>;

    /// Submit an ordinary broadcast. TCP may retain it in the owner's pending queue.
    fn send_broadcast(&mut self, peer: u16, bytes: Arc<[u8]>) -> io::Result<()> {
        self.send(peer, bytes)
    }

    /// Recovery traffic uses a separate queue when supported by the adapter.
    /// A pull request may be coalesced with an earlier queued request.
    fn send_recovery(&mut self, peer: u16, bytes: Arc<[u8]>, _request: bool) -> io::Result<()> {
        self.send(peer, bytes)
    }

    /// Whether the peer lacks a usable writer or has pending broadcasts.
    fn blocks_admission(&self, _peer: u16) -> bool {
        false
    }

    /// Stop outgoing workers when the owner loop exits.
    fn shutdown(&mut self) {}
}

/// Shared by the codec and TCP adapter.
pub const MAX_FRAME_BYTES: usize = 1024 * 1024;
