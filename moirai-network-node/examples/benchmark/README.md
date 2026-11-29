# Replica-only commitment benchmark

The `benchmark` Cargo example runs the existing Moirai TCP node, TCSB, and
BTree-backed LWW set. All three protocols use the same workload and
instrumentation.

| Option | Protocol |
|---|---|
| `timestamp` | Timestamp-stability based on Lamport clocks and all-member progress. |
| `commit` | Event-oracle majority commitment. |
| `creek` | Existing Creek commitment with an independent Paxos worker and TCP connections. |

Each replica has one Rust producer and a bounded in-process queue. The
producer offers a seeded random mix of `Add`, `Remove`, and `Contains`
operations over uniformly sampled integer keys. `query_percent` is the
probability of `Contains`, and `add_percent` is the conditional probability
of adding among updates. Contains queries evaluate the local optimistic
view. Updates enter TCSB and the selected commit protocol. Idle replicated
no-ops keep the protocol progressing when updates are infrequent.

The rate is the expected offered operations per second per replica. The
generator samples independent exponential interarrival delays with mean
`1 / rate_per_replica` and schedules them against a monotonic clock until
`duration_s` elapses. Arrival schedules are seeded per replica. The number
scheduled in a run varies around `duration_s * rate_per_replica`. Arrivals
more than 1 ms late are counted as missed, while arrivals presented to a
full queue are dropped. The completion record reports both counters.
Each active iteration services the node and protocol, then consumes at most
`workload.operations_per_iteration` operations (default 32) from the local workload
queue. Queries count toward the limit. Admission is checked before each nonblocking
dequeue, and an empty queue ends the batch. After periodic and control work the
loop waits `workload.iteration_wait_ms` (default 1 ms) even when admission is paused
or the queue is empty. Processing time adds to the wait. Both settings are
positive integers, capped at 1000000 operations and 60000 ms respectively.
The HTTP request queue has its own limit. TCP polling, commitment, recovery, admin requests, idle no-ops and
sampling continue while admission is paused. The producer continues to offer
operations to the bounded local queue. A full local queue contributes to the
existing `queue_full` counter. Samples include `network_diagnostics` with
outgoing queue and failure counters and the number of admission pauses.
See the [network-node configuration](../../README.md#admission-and-recovery)
for defaults and the majority threshold.

## Per-peer network diagnostics

Periodic and final `benchmark_sample` records include the existing
`network_diagnostics.outgoing` and `client_admission_pauses` fields and a
`network_diagnostics.peers` array sorted by peer ID. Each configured remote
replica has an entry, including when disconnected. Entries cover the causal
transport, identified by `traffic_plane: "causal"`. Creek owns its consensus
transport on a separate worker and its sockets are outside this sampling path.

An illustrative entry from `network_diagnostics.peers`:

```json
{
  "peer_id": 3,
  "traffic_plane": "causal",
  "connected": true,
  "connection_generation": 2,
  "broadcast_skipped_pushes": 12,
  "recovery_enqueue_failures": 2,
  "connection_failures": 1,
  "worker_failures": 0,
  "broadcast_frames_accepted": 830,
  "recovery_frames_accepted": 19,
  "broadcast_payload_bytes_accepted": 18400,
  "recovery_payload_bytes_accepted": 2100,
  "socket_bytes_accepted": 23928,
  "write_would_block": 24,
  "writability_wait_ns": 98000000,
  "max_writability_wait_ns": 47000000,
  "broadcast_queued_frames": 64,
  "recovery_queued_frames": 2,
  "broadcast_queued_bytes": 86400,
  "recovery_queued_bytes": 2100,
  "accounted_outstanding_bytes": 91381,
  "congested": true,
  "congestion_transitions": 1,
  "tcp_accounting_available": true,
  "oldest_broadcast_age_ns": 52000000,
  "oldest_recovery_age_ns": 20000000,
  "active_frame": {"traffic_class": "broadcast", "age_ns": 52000000, "remaining_bytes": 81},
  "waiting_for_writability": true,
  "current_writability_wait_ns": 47000000,
  "tcp": {
    "send_queue_bytes": 2800,
    "not_sent_bytes": 1400,
    "unacked_segments": 1,
    "total_retransmissions": 3,
    "smoothed_rtt_us": 900,
    "rtt_variation_us": 150,
    "congestion_window_segments": 10,
    "sender_mss_bytes": 1400,
    "local_receive_space_bytes": 65536
  }
}
```

- `connected` is a gauge. `connection_generation` starts at zero and increases
  on each established connection. It keeps its last value when disconnected.
- Per-class queue gauges include reserved commands waiting in shared ingress
  and frames in worker queues. Queued bytes include prefixes. Oldest ages
  include active frames and use a monotonic clock starting at first submission. Empty ages are null. `active_frame` is null when idle.
  Its class can also be `handshake`. Its remaining byte count includes any
  unwritten part of the four-byte prefix.
- Skipped pushes, recovery enqueue failures, connection failures and worker
  failures are cumulative per peer. Writer counters retain the last accounting
  snapshot of each retired established connection. Traffic on handshakes that
  never become the selected connection is outside the writer totals.
- Frame counters advance after a complete frame reaches the local socket.
  Class payload-byte counters count successful writes to serialized payloads,
  including partial payload writes. The total socket-byte count includes both
  classes, length prefixes and handshake writes. Socket acceptance precedes
  remote receipt, causal delivery and commitment.
- `write_would_block` counts socket write calls returning WouldBlock.
  `writability_wait_ns` and `max_writability_wait_ns` include an ongoing wait
  as of the sample. Idle channel waits are excluded. An ongoing blocked
  writer can show a growing `current_writability_wait_ns` and active frame
  age while accepted frames and bytes stay flat. The current wait is null
  outside a socket wait.
- Linux `send_queue_bytes` uses TIOCOUTQ and includes both bytes still to
  transmit and transmitted bytes awaiting ACK. `not_sent_bytes` uses
  SIOCOUTQNSD and covers only bytes still to transmit. TCP_INFO reports
  unacknowledged segments, connection-lifetime retransmitted segments,
  smoothed RTT and variation in microseconds, congestion window in segments,
  and sender MSS in bytes. Local receive space is the receive-side TCP
  sizing estimate in bytes. It does not measure the peer's advertised window.
  TCP values are connection-local and a reconnect starts fresh. Missing
  fields are null. The whole TCP object is null for disconnected peers and
  on platforms without these probes.
- `accounted_outstanding_bytes` includes queued and active bytes plus the last
  successful TCP occupancy estimate and bytes accepted since that estimate.
  `tcp_accounting_available` means this connection has had a successful
  occupancy probe. `congested` and `congestion_transitions` describe the
  current connection's hysteresis state and transitions. They reset on
  reconnect. `network_diagnostics.ingress_congested` signals a full command
  mailbox or a deferred broadcast. `outbound_worker_failed` signals that
  the shared worker exited unexpectedly.

Divide the change in an accepted-byte counter by elapsed sample seconds to
get bytes per second for a peer. Divide the change in `writability_wait_ns`
by the change in sample `elapsed_ns` to estimate the blocked-time fraction.
The cumulative duration already includes the current wait. Compare TCP
counter deltas only within the same connection generation.

Each writer's queue and progress counters are copied together. Peers and
kernel probes are sampled sequentially, so their values can reflect slightly
different instants. Writes update userspace counters after the syscall
returns. Kernel queue bytes describe a separate backlog from the application
queues. Both can change before the sample is emitted.

To corroborate Linux counters manually, run `ss -tin` and
`tc -s qdisc show dev eth0` in the replica's network namespace. In Kubernetes,
use a container in the same Pod with those tools and any permissions needed
to inspect the namespace. Replace `eth0` with the configured interface.

## Run one replica on Linux

From the Moirai root, create a replica configuration.

```sh
cat >/tmp/moirai-bench-replica.json <<'JSON'
{
  "replica": {
    "replica_id": 0,
    "listen_port": 19001,
    "http_port": 8081,
    "noop_interval_ms": 150
  },
  "protocol": "commit",
  "workload": {
    "rate_per_replica": 100,
    "duration_s": 5,
    "query_percent": 20,
    "add_percent": 50,
    "key_space": 128,
    "queue_capacity": 1024,
    "seed": 1
  },
  "sample_interval_ms": 1000,
  "network_interface": "lo"
}
JSON

cargo run --release --locked --manifest-path moirai-network-node/Cargo.toml \
  --example benchmark -- /tmp/moirai-bench-replica.json
```

From another terminal, POST `/api/benchmark/start` on port 8081. Poll
`GET /api/benchmark/status` until it returns phase `drained`. Keep the
replica alive for the desired grace period and POST `/api/benchmark/seal`.
Phase `sealed` means the final record is available. Stop the example with
Ctrl+C. For a Kubernetes run, use the [benchmark launcher](../../../kubernetes-launcher/benchmark-replica/README.md).

## Replica records

| Record | Contents |
|---|---|
| `benchmark_start` | Unix timestamp in milliseconds when the replica starts its local workload. |
| `benchmark_sample` | Elapsed monotonic nanoseconds, cumulative processed and committed counters, new latency samples, log bytes, CPU microseconds, RX bytes and TX bytes. A sample is also emitted at queue drain and at seal. |
| `benchmark_workload_done` | Scheduled, enqueued, missed and queue-full slot counts plus processed assignments by operation class. |
| `benchmark_uncommitted` | Batches of `[dequeue_elapsed_ns, origin_sequence]` for local updates still pending at seal, along with the seal time. |
| `benchmark_sealed` | Final sample was emitted and the benchmark loop will stop processing more work. |

A commit-latency tuple is `[commit_elapsed_ns, latency_ns, origin_sequence]`.
Latency starts immediately after the replica dequeues a local update. It ends
when the commit protocol first publishes a frontier that covers the update.
The protocol observer records each frontier inside the commit path, including
when one network batch triggers several commits. Both timestamps use the same
monotonic clock. Each sample also has `queue_wait_ns_by_seq`, an object mapping
the local sequence number from each completed tuple to its queue wait in nanoseconds.
The producer captures enqueue time immediately before its successful nonblocking
enqueue attempt. Queue wait ends immediately after dequeue. Queue + commit latency
adds the two durations for the same update and excludes producer scheduling delay
and reply delivery. Local queries, idle no-ops, and rejected operations contribute
no latency samples. Pending-at-seal records support dequeue-based lower bounds.
Backpressure can stabilize protocol latency while waiting grows in the workload queue.

The cumulative commit counter counts every newly covered workload update
from any origin once at each observer from its local start. The local commit counter counts just
its own originated updates. Use one observer's all-origin counter for cluster
throughput. CPU is process-wide user plus system CPU time and includes the
generator, instrumentation, and admin thread. Network counters measure all
traffic on the configured interface. Log memory uses Moirai's deep-size
estimate for the set log and commitment state. Benchmark observer heap
allocations and TCP/TCSB buffers are outside that estimate. Creek's network and CPU
counters include its consensus worker. Log memory counts the replica-owned
Creek state and excludes the independently owned Paxos worker journal.

## Files

| File | Purpose |
|---|---|
| `main.rs` | Cargo's auto-discovered example entry point. |
| `commit_set_benchmark.rs` | Chooses the protocol and runs the replica, queue, idle no-ops and periodic sampling. |
| `workload.rs` | Configures random workload generation, pacing, and queue admission. |
| `measurement.rs` | Observes commit frontiers and reads CPU and network counters on Linux. |
| `control.rs` | Provides health, status, start, seal, and optional crash control over HTTP. |
