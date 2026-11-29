use moirai_network_node::{PeerConfig, TcpTransport, Transport, transport::MAX_FRAME_BYTES};
use std::{
    io::{self, Write},
    net::{TcpListener, TcpStream},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

fn peer(id: u16, address: impl ToString) -> PeerConfig {
    PeerConfig {
        replica_id: id,
        replica_name: String::new(),
        address: address.to_string(),
    }
}

fn pair() -> (TcpTransport, TcpTransport) {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let a_address = reservation.local_addr().unwrap();
    let b = TcpTransport::bind(10, "127.0.0.1:0", &[peer(2, a_address)]).unwrap();
    drop(reservation);
    let a = TcpTransport::bind(2, a_address, &[peer(10, b.local_addr().unwrap())]).unwrap();
    (a, b)
}

fn eventually(mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if check() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "TCP condition did not become true"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

fn connect(a: &mut TcpTransport, b: &mut TcpTransport) {
    eventually(|| {
        a.poll().unwrap();
        b.poll().unwrap();
        a.is_connected(10) && b.is_connected(2)
    });
}

#[test]
fn persistent_link_carries_large_frames_both_ways_and_enforces_frame_limit() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let bytes: Arc<[u8]> = vec![42; MAX_FRAME_BYTES].into();
    let mut submitted = 0;
    b.send(2, Arc::from(&b"reply"[..])).unwrap();
    let mut received = 0;
    let mut reply = false;
    eventually(|| {
        if submitted < 4 {
            match a.send(10, bytes.clone()) {
                Ok(()) => submitted += 1,
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
            }
        }
        for packet in a.poll().unwrap() {
            assert_eq!(packet.peer, 10);
            assert_eq!(packet.bytes, b"reply");
            reply = true;
        }
        for packet in b.poll().unwrap() {
            assert_eq!(packet.peer, 2);
            assert_eq!(&packet.bytes[..], &*bytes);
            received += 1;
        }
        received == 4 && reply
    });
    assert_eq!(
        a.send(10, vec![0; MAX_FRAME_BYTES + 1].into())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn peer_exit_is_detected_and_links_reconnect() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let a_address = a.local_addr().unwrap();
    let b_address = b.local_addr().unwrap();
    eventually(|| a.connection_diagnostics()[0].writer.socket_bytes_accepted > 0);
    let before = a.connection_diagnostics().remove(0);
    assert_eq!(before.connection_generation, 1);
    assert_eq!(before.writer.write_would_block, 0);
    assert!(!before.outstanding.waiting_for_writability);
    #[cfg(target_os = "linux")]
    {
        let tcp = before.tcp.unwrap();
        assert!(tcp.sender_mss_bytes.unwrap() > 0);
        assert!(tcp.send_queue_bytes.is_some());
    }
    drop(b);
    eventually(|| {
        a.poll().unwrap();
        !a.is_connected(10)
    });
    assert_eq!(
        a.send(10, Arc::from(&b"lost"[..])).unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    let disconnected = a.connection_diagnostics().remove(0);
    assert!(disconnected.tcp.is_none());
    assert!(disconnected.outstanding.oldest_broadcast_age_ns.is_none());
    assert_eq!(
        disconnected.writer.socket_bytes_accepted,
        before.writer.socket_bytes_accepted
    );
    let mut b = TcpTransport::bind(10, b_address, &[peer(2, a_address)]).unwrap();
    connect(&mut a, &mut b);
    assert_eq!(a.connection_diagnostics()[0].connection_generation, 2);
    a.send_recovery(10, Arc::from(&b"after reconnect"[..]), false)
        .unwrap();
    eventually(|| {
        a.poll().unwrap();
        b.poll()
            .unwrap()
            .into_iter()
            .any(|packet| packet.bytes == b"after reconnect")
    });
    eventually(|| {
        a.connection_diagnostics()[0]
            .writer
            .recovery_frames_accepted
            == 1
    });
    let after = a.connection_diagnostics().remove(0);
    assert_eq!(after.writer.recovery_payload_bytes_accepted, 15);
    assert!(after.writer.socket_bytes_accepted >= before.writer.socket_bytes_accepted + 19);
}

fn frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(payload);
    frame
}

#[test]
fn partial_handshakes_and_frames_are_retained_and_invalid_lengths_close_links() {
    let mut b = TcpTransport::bind(10, "127.0.0.1:0", &[peer(2, "127.0.0.1:1")]).unwrap();
    let mut raw = TcpStream::connect(b.local_addr().unwrap()).unwrap();
    raw.set_nodelay(true).unwrap();
    let hello = frame(&[b'M', b'R', b'N', b'2', 0, 2, 0, 2, 0, 10]);
    for byte in hello {
        raw.write_all(&[byte]).unwrap();
        assert!(b.poll().unwrap().is_empty());
    }
    eventually(|| {
        b.poll().unwrap();
        b.is_connected(2)
    });
    let payload = frame(b"fragmented");
    for byte in &payload[..payload.len() - 1] {
        raw.write_all(&[*byte]).unwrap();
        assert!(b.poll().unwrap().is_empty());
    }
    raw.write_all(&payload[payload.len() - 1..]).unwrap();
    eventually(|| {
        b.poll()
            .unwrap()
            .into_iter()
            .any(|packet| packet.peer == 2 && packet.bytes == b"fragmented")
    });
    raw.write_all(&((MAX_FRAME_BYTES + 1) as u32).to_be_bytes())
        .unwrap();
    eventually(|| {
        b.poll().unwrap();
        !b.is_connected(2)
    });
}

#[test]
fn membership_mismatches_are_rejected_during_handshake() {
    let mut b = TcpTransport::bind(10, "127.0.0.1:0", &[peer(2, "127.0.0.1:1")]).unwrap();
    let mut raw = TcpStream::connect(b.local_addr().unwrap()).unwrap();
    // Claims the configured sender, but a different member set.
    raw.write_all(&frame(&[b'M', b'R', b'N', b'2', 0, 2, 0, 2, 0, 11]))
        .unwrap();
    for _ in 0..5 {
        assert!(b.poll().unwrap().is_empty());
    }
    assert!(!b.is_connected(2));
}

#[cfg(target_os = "linux")]
#[test]
fn nonreading_receiver_accumulates_tcp_backlog_while_another_peer_drains() {
    use std::io::Read;

    let mut transport = TcpTransport::bind(
        3,
        "127.0.0.1:0",
        &[peer(1, "127.0.0.1:1"), peer(2, "127.0.0.1:1")],
    )
    .unwrap();
    let mut slow = TcpStream::connect(transport.local_addr().unwrap()).unwrap();
    socket2::SockRef::from(&slow)
        .set_recv_buffer_size(4096)
        .unwrap();
    let mut fast = TcpStream::connect(transport.local_addr().unwrap()).unwrap();
    for (id, stream) in [(1, &mut slow), (2, &mut fast)] {
        stream
            .write_all(&frame(&[b'M', b'R', b'N', b'2', 0, id, 0, 1, 0, 2, 0, 3]))
            .unwrap();
    }
    eventually(|| {
        transport.poll().unwrap();
        transport.is_connected(1) && transport.is_connected(2)
    });
    transport.send(1, vec![42; MAX_FRAME_BYTES].into()).unwrap();
    eventually(|| {
        transport.poll().unwrap();
        let sample = transport.connection_diagnostics().remove(0);
        sample.writer.broadcast_frames_accepted == 1
            && sample.outstanding.broadcast_queued_frames == 0
            && sample.outstanding.active_frame.is_none()
            && sample.tcp.unwrap().send_queue_bytes.unwrap() >= 65_536
            && transport.blocks_admission(1)
    });
    assert!(!transport.blocks_admission(2));
    transport
        .send_recovery(2, Arc::from(&b"repair"[..]), false)
        .unwrap();
    fast.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut data = [0; 26]; // 16-byte handshake followed by a ten-byte recovery frame.
    fast.read_exact(&mut data).unwrap();
    assert_eq!(&data[16..], frame(b"repair"));
    transport.shutdown();
}

#[test]
fn legacy_wire_version_is_rejected_before_a_peer_is_established() {
    let mut node = TcpTransport::bind(10, "127.0.0.1:0", &[peer(2, "127.0.0.1:1")]).unwrap();
    let mut legacy = TcpStream::connect(node.local_addr().unwrap()).unwrap();
    legacy
        .write_all(&frame(&[b'M', b'R', b'N', b'1', 0, 2, 0, 2, 0, 10]))
        .unwrap();
    use std::io::Read;
    legacy.set_nonblocking(true).unwrap();
    eventually(|| {
        assert!(node.poll().unwrap().is_empty());
        assert!(!node.is_connected(2));
        match legacy.read(&mut [0; 32]) {
            Ok(0) => true,
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => true,
            _ => false,
        }
    });
}
