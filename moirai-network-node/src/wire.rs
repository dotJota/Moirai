//! Static membership is agreed during the TCP handshake, never repeated per message.
use crate::transport::MAX_FRAME_BYTES;
use moirai_protocol::{
    broadcast::{
        batch::Batch,
        internalizer::{Interner, Resolver},
        message::{BatchMessage, EventMessage, SinceMessage},
        since::Since,
        tcsb::Recovery,
    },
    clock::version_vector::Version,
    event::{Event, id::EventId, lamport::Lamport},
    replica::{ReplicaId, ReplicaIdx},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
};

pub(crate) enum Incoming<P> {
    Event(EventMessage<P>),
    Batch(BatchMessage<P>),
    Pull(SinceMessage),
}

#[derive(Clone, Serialize, Deserialize)]
struct Clock {
    origin: u16,
    entries: Vec<usize>,
}

#[derive(Serialize, Deserialize)]
struct Id {
    origin: u16,
    seq: usize,
}

#[derive(Serialize, Deserialize)]
struct WireEvent<P> {
    version: Clock,
    update: P,
}

#[derive(Serialize, Deserialize)]
enum Payload<P> {
    Event(WireEvent<P>),
    Batch {
        version: Clock,
        events: Vec<WireEvent<P>>,
    },
    Pull {
        version: Clock,
        except: Vec<Id>,
    },
}

// Bincode encodes the enum discriminant before the variant fields.
const EVENT_TAG: u32 = 0;
const BATCH_TAG: u32 = 1;
const PULL_TAG: u32 = 2;

pub(crate) struct Codec {
    resolver: Resolver,
    indices: BTreeMap<ReplicaId, u16>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn format() -> impl bincode::config::Config {
    // The decoder charges integers by their fixed width even when a varint
    // uses one byte. Allow that overhead while separately enforcing the hard
    // limit on the input slice and on all encoded frames.
    bincode::config::standard().with_limit::<{ 16 * MAX_FRAME_BYTES }>()
}

struct FrameBuffer {
    bytes: Vec<u8>,
    limit: usize,
    full: bool,
}

impl io::Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.full = true;
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Codec {
    pub fn is_pull(bytes: &[u8]) -> bool {
        matches!(
            bincode::decode_from_slice(bytes, format()),
            Ok((PULL_TAG, _))
        )
    }

    pub fn new(members: impl IntoIterator<Item = u16>) -> Self {
        let mut ids: Vec<_> = members.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        let mut interner = Interner::new();
        let indices = ids
            .into_iter()
            .enumerate()
            .map(|(slot, id)| {
                let id: ReplicaId = id.to_string().into();
                interner.intern(&id);
                (id, slot as u16)
            })
            .collect();
        Self {
            resolver: interner.resolver().clone(),
            indices,
        }
    }

    fn clock(&self, version: &Version) -> io::Result<Clock> {
        let mut entries = vec![0; self.indices.len()];
        if version.resolver().len() != entries.len() {
            return Err(invalid("replica membership differs from configuration"));
        }
        for (idx, seq) in version.iter() {
            let id = version
                .resolver()
                .resolve(idx)
                .ok_or_else(|| invalid("unknown clock index"))?;
            let slot = *self
                .indices
                .get(id)
                .ok_or_else(|| invalid("unknown member"))?;
            entries[usize::from(slot)] = seq;
        }
        let origin = *self
            .indices
            .get(version.origin_id())
            .ok_or_else(|| invalid("unknown origin"))?;
        Ok(Clock { origin, entries })
    }

    fn version(&self, clock: Clock) -> io::Result<Version> {
        if usize::from(clock.origin) >= self.indices.len()
            || clock.entries.len() != self.indices.len()
            || clock
                .entries
                .iter()
                .try_fold(0usize, |sum, seq| sum.checked_add(*seq))
                .is_none_or(|sum| sum == usize::MAX)
        {
            return Err(invalid("invalid vector clock"));
        }
        let mut version =
            Version::new(ReplicaIdx(usize::from(clock.origin)), self.resolver.clone());
        for (slot, seq) in clock.entries.into_iter().enumerate() {
            version.set_by_idx(ReplicaIdx(slot), seq);
        }
        Ok(version)
    }

    fn event<'a, P>(&self, event: &'a Event<P>) -> io::Result<WireEvent<&'a P>> {
        if event.id().disambiguator().is_some() {
            return Err(invalid(
                "only root broadcast events travel over the network",
            ));
        }
        Ok(WireEvent {
            version: self.clock(event.version())?,
            update: event.op(),
        })
    }

    fn encode<P: Serialize>(&self, payload: &Payload<P>) -> io::Result<Arc<[u8]>> {
        let mut frame = FrameBuffer {
            bytes: Vec::new(),
            limit: MAX_FRAME_BYTES,
            full: false,
        };
        bincode::serde::encode_into_std_write(payload, &mut frame, format()).map_err(|error| {
            if frame.full {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "replica message exceeds the frame limit",
                )
            } else {
                io::Error::other(error)
            }
        })?;
        Ok(frame.bytes.into())
    }

    pub fn encode_event<P: Serialize>(&self, event: &Event<P>) -> io::Result<Arc<[u8]>> {
        self.encode(&Payload::Event(self.event(event)?))
    }

    pub fn encode_pull(&self, delivered: &Version) -> io::Result<Arc<[u8]>> {
        // Duplicate repair is safe. Omitting the exceptions bounds the request
        // by membership and avoids walking the causal inbox on every pull.
        self.encode(&Payload::<()>::Pull {
            version: self.clock(delivered)?,
            except: Vec::new(),
        })
    }

    pub fn encode_recovery<P: Serialize>(
        &self,
        recovery: &Recovery<'_, P>,
        first_origin: usize,
        max_events: usize,
        max_bytes: usize,
    ) -> io::Result<Option<Arc<[u8]>>> {
        let version = recovery.version();
        let members = version.resolver().len();
        let mut origins: VecDeque<_> = (0..members)
            .map(|offset| recovery.events(ReplicaIdx((first_origin + offset) % members)))
            .collect();
        let events = std::iter::from_fn(|| {
            while let Some(mut origin) = origins.pop_front() {
                if let Some(event) = origin.next() {
                    origins.push_back(origin);
                    return Some(event);
                }
            }
            None
        });

        let mut events = events.take(max_events);
        let Some(first) = events.next() else {
            return Ok(None);
        };
        let mut header = bincode::serde::encode_to_vec((BATCH_TAG, self.clock(version)?), format())
            .map_err(io::Error::other)?;
        let mut frame = FrameBuffer {
            bytes: Vec::new(),
            limit: MAX_FRAME_BYTES - 1, // Leave room for the standalone Event tag.
            full: false,
        };
        bincode::serde::encode_into_std_write(self.event(first)?, &mut frame, format())
            .map_err(io::Error::other)?;
        let mut count = 1usize;
        if header.len() + 1 + frame.bytes.len() > MAX_FRAME_BYTES {
            // A valid event can use the entire hard limit on its own. Send it
            // alone through the recovery queue. It was still selected under
            // the same delivered-clock coverage invariant.
            let mut bytes = vec![EVENT_TAG as u8];
            bytes.append(&mut frame.bytes);
            return Ok(Some(bytes.into()));
        }
        if header.len() + 1 + frame.bytes.len() <= max_bytes {
            for event in events {
                let mut count_bytes = [0; 9];
                let count_len =
                    bincode::serde::encode_into_slice(count + 1, &mut count_bytes, format())
                        .map_err(io::Error::other)?;
                let retained = frame.bytes.len();
                frame.limit = max_bytes.saturating_sub(header.len() + count_len);
                if retained >= frame.limit {
                    break;
                }
                match bincode::serde::encode_into_std_write(
                    self.event(event)?,
                    &mut frame,
                    format(),
                ) {
                    Ok(_) => count += 1,
                    Err(_) if frame.full => {
                        frame.bytes.truncate(retained);
                        break;
                    }
                    Err(error) => return Err(io::Error::other(error)),
                }
            }
        }
        // A first event above the configured budget remains recoverable as
        // a singleton, capped by the hard frame limit.
        bincode::serde::encode_into_std_write(count, &mut header, format())
            .map_err(io::Error::other)?;
        header.append(&mut frame.bytes);
        Ok(Some(header.into()))
    }

    fn decode_event<P>(&self, event: WireEvent<P>, local: u16) -> io::Result<Event<P>> {
        let version = self.version(event.version)?;
        if version.origin_seq() == 0 || version.origin_id().as_ref() == local.to_string() {
            return Err(invalid("invalid or local event origin"));
        }
        let id = EventId::from(&version);
        let lamport = Lamport::from(&version);
        Ok(Event::new(id, lamport, event.update, version))
    }

    pub fn decode<P: DeserializeOwned>(
        &self,
        bytes: &[u8],
        sender: u16,
        local: u16,
    ) -> io::Result<Incoming<P>> {
        if bytes.len() > MAX_FRAME_BYTES
            || sender == local
            || !self.indices.contains_key(&sender.to_string().into())
        {
            return Err(invalid("invalid sender or frame size"));
        }
        let (payload, used): (Payload<P>, _) =
            bincode::serde::decode_from_slice(bytes, format()).map_err(io::Error::other)?;
        if used != bytes.len() {
            return Err(invalid("trailing message bytes"));
        }
        let resolver = self.resolver.clone();
        let check_sender = |version: &Version| {
            if version.origin_id().as_ref() != sender.to_string() {
                Err(invalid("message origin differs from sender"))
            } else {
                Ok(())
            }
        };
        match payload {
            Payload::Event(event) => Ok(Incoming::Event(EventMessage::new(
                self.decode_event(event, local)?,
                resolver,
            ))),
            Payload::Batch { version, events } => {
                let version = self.version(version)?;
                check_sender(&version)?;
                let events = events
                    .into_iter()
                    .map(|e| self.decode_event(e, local))
                    .collect::<io::Result<Vec<_>>>()?;
                if events.iter().any(|e| {
                    e.version()
                        .iter()
                        .any(|(idx, seq)| seq > version.seq_by_idx(idx))
                }) {
                    return Err(invalid("event exceeds batch clock"));
                }
                Ok(Incoming::Batch(BatchMessage::new(
                    Batch::new(events, version),
                    resolver,
                )))
            }
            Payload::Pull { version, except } => {
                let version = self.version(version)?;
                check_sender(&version)?;
                #[allow(clippy::mutable_key_type)]
                let except = except
                    .into_iter()
                    .map(|id| {
                        if usize::from(id.origin) >= self.indices.len()
                            || id.seq == 0
                            || id.seq == usize::MAX
                        {
                            return Err(invalid("invalid exception event ID"));
                        }
                        Ok(EventId::new(
                            ReplicaIdx(usize::from(id.origin)),
                            id.seq,
                            resolver.clone(),
                        ))
                    })
                    .collect::<io::Result<_>>()?;
                Ok(Incoming::Pull(SinceMessage::new(
                    Since::new(version, except),
                    resolver,
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moirai_protocol::{
        broadcast::tcsb::Tcsb,
        commitment::{
            commit_protocols::omega::support_op::{PartialReference, SupportOp, VoteEncoding},
            examples::commit_set::{CommitSet, SetUpdate},
            wire_id::{StableEventId, StableReplicaId},
        },
        data_type::query::Contains,
        replica::{IsReplica, Replica},
        state::po_log::VecLog,
    };
    type Update = SetUpdate<String>;
    type TestReplica = Replica<VecLog<CommitSet<String>>, Tcsb<Update>>;

    fn replica(id: &str) -> TestReplica {
        Replica::bootstrap(id.into(), &["2", "10"])
    }

    #[test]
    fn support_control_bytes_and_full_frame_sizes_match_the_layout() {
        #[derive(Serialize)]
        struct Legacy<O> {
            op: O,
            vote: StableReplicaId,
            is_partial: bool,
            last_partial: Option<StableEventId>,
        }
        let codec = Codec::new([2, 10]);
        let mut issuer = replica("2");
        let message = issuer.send(SetUpdate::Add("apple".into())).unwrap();
        let event = message.event();
        let old_reference = StableEventId::new(StableReplicaId(2), 6);
        let fallback = StableEventId::new(StableReplicaId(u16::MAX), 70_000);
        let cases = [
            (
                VoteEncoding::Previous,
                false,
                PartialReference::Absent,
                None,
                0x00,
                3,
                1,
            ),
            (
                VoteEncoding::Previous,
                true,
                PartialReference::PreviousOwnEvent,
                Some(old_reference),
                0x06,
                5,
                1,
            ),
            (
                VoteEncoding::Explicit(StableReplicaId(2)),
                false,
                PartialReference::Absent,
                None,
                0x01,
                3,
                2,
            ),
            (
                VoteEncoding::Explicit(StableReplicaId(2)),
                true,
                PartialReference::Explicit(fallback),
                Some(fallback),
                0x0b,
                11,
                10,
            ),
        ];
        let plain_len = codec.encode_event(event).unwrap().len();
        assert_eq!(plain_len, 12);
        for (vote, is_partial, last_partial, old_ref, control, old_len, new_len) in cases {
            let payload = SupportOp {
                op: event.op(),
                vote,
                is_partial,
                last_partial,
            };
            let encoded = bincode::serde::encode_to_vec(&payload, format()).unwrap();
            assert_eq!(encoded[0], control);
            let legacy = Legacy {
                op: event.op(),
                vote: StableReplicaId(2),
                is_partial,
                last_partial: old_ref,
            };
            let old = codec.encode_event(&event.clone().unfold(legacy)).unwrap();
            let compact = event.clone().unfold(payload.clone());
            let bytes = codec.encode_event(&compact).unwrap();
            assert_eq!(
                (old.len(), bytes.len()),
                (plain_len + old_len, plain_len + new_len)
            );
            assert_eq!(codec.encode_event(&compact).unwrap(), bytes);
            let Incoming::Event(decoded) =
                codec.decode::<SupportOp<Update>>(&bytes, 2, 10).unwrap()
            else {
                panic!()
            };
            assert_eq!(decoded.event().op().vote, vote);
            assert_eq!(decoded.event().op().last_partial, last_partial);
        }
        let mut version = event.version().clone();
        version.set_by_idx(version.origin_idx(), 70_000);
        let long = Event::new(
            EventId::from(&version),
            Lamport::from(&version),
            event.op(),
            version,
        );
        let old = long.clone().unfold(Legacy {
            op: long.op(),
            vote: StableReplicaId(u16::MAX),
            is_partial: true,
            last_partial: Some(StableEventId::new(StableReplicaId(u16::MAX), 69_999)),
        });
        let new = long.clone().unfold(SupportOp {
            op: long.op(),
            vote: VoteEncoding::Previous,
            is_partial: true,
            last_partial: PartialReference::PreviousOwnEvent,
        });
        assert_eq!(codec.encode_event(&old).unwrap().len() + 4, 33);
        assert_eq!(codec.encode_event(&new).unwrap().len() + 4, 21);
    }

    #[test]
    fn bincode_round_trips_all_control_modes_and_rejects_bad_or_truncated_fields() {
        for vote in [
            VoteEncoding::Previous,
            VoteEncoding::Explicit(StableReplicaId(u16::MAX)),
        ] {
            for (is_partial, last_partial) in [
                (false, PartialReference::Absent),
                (true, PartialReference::Absent),
                (true, PartialReference::PreviousOwnEvent),
                (
                    true,
                    PartialReference::Explicit(StableEventId::new(StableReplicaId(2), u64::MAX)),
                ),
            ] {
                let payload = SupportOp {
                    op: "child".to_owned(),
                    vote,
                    is_partial,
                    last_partial,
                };
                let pair = (payload.clone(), payload.clone());
                let bytes = bincode::serde::encode_to_vec(&pair, format()).unwrap();
                let (decoded, used) = bincode::serde::decode_from_slice::<
                    (SupportOp<String>, SupportOp<String>),
                    _,
                >(&bytes, format())
                .unwrap();
                assert_eq!(decoded, pair);
                assert_eq!(used, bytes.len());
                for len in 0..bytes.len() {
                    assert!(
                        bincode::serde::decode_from_slice::<
                            (SupportOp<String>, SupportOp<String>),
                            _,
                        >(&bytes[..len], format())
                        .is_err()
                    );
                }
            }
        }
        for control in [0x10, 0x0e, 0x04, 0x08] {
            assert!(
                bincode::serde::decode_from_slice::<SupportOp<u8>, _>(&[control, 0], format())
                    .is_err()
            );
        }
    }

    #[test]
    fn a_relay_repairs_a_missing_vote_change_before_delivering_compact_successors() {
        use moirai_protocol::commitment::{
            commit_log::CommitmentLog,
            commit_protocols::omega::{
                omega_commit::OmegaCommit,
                oracle::{IsOracle, Omega},
            },
        };
        use moirai_protocol::replica::ReplicaId;
        type Log = CommitmentLog<VecLog<CommitSet<String>>, OmegaCommit<Omega>>;
        type Node = Replica<Log, Tcsb<SupportOp<Update>>>;
        let names = ["2", "10", "42"];
        let members = || {
            [2, 10, 42]
                .into_iter()
                .zip(names.map(ReplicaId::from))
                .map(|(id, name)| (StableReplicaId(id), name))
                .collect()
        };
        let node = |name: &str, id, vote| {
            Node::bootstrap_with_state(
                name.into(),
                &names,
                Log::new(
                    VecLog::default(),
                    OmegaCommit::from_parts(
                        Omega::with_leader(StableReplicaId(vote)),
                        members(),
                        StableReplicaId(id),
                    ),
                ),
            )
        };
        let codec = Codec::new([2, 10, 42]);
        let (mut issuer, mut receiver, mut relay) =
            (node("2", 2, 2), node("10", 10, 10), node("42", 42, 42));
        let first = issuer.send(SetUpdate::Add("first".into())).unwrap();
        issuer
            .state_mut()
            .protocol_mut()
            .get_mut_oracle()
            .set_leader(StableReplicaId(42));
        let change = issuer.send(SetUpdate::Add("change".into())).unwrap();
        let compact = issuer.send(SetUpdate::Add("compact".into())).unwrap();
        assert_eq!(
            change.event().op().vote,
            VoteEncoding::Explicit(StableReplicaId(42))
        );
        assert_eq!(compact.event().op().vote, VoteEncoding::Previous);
        for event in [&compact, &first, &compact] {
            let bytes = codec.encode_event(event.event()).unwrap();
            let Incoming::Event(decoded) =
                codec.decode::<SupportOp<Update>>(&bytes, 2, 10).unwrap()
            else {
                panic!()
            };
            receiver.receive(decoded);
        }
        assert_eq!(receiver.delivered_count(), 1);
        assert_eq!(receiver.tcsb().inbox_len(), 1);

        relay.receive(first);
        relay.receive(change);
        relay.receive(compact.clone());
        relay.send(SetUpdate::Add("relay".into())).unwrap();
        let pull = codec.encode_pull(receiver.delivered_version()).unwrap();
        let Incoming::Pull(request) = codec.decode::<SupportOp<Update>>(&pull, 10, 42).unwrap()
        else {
            panic!()
        };
        let bytes = codec
            .encode_recovery(&relay.recovery(request), 0, 16, 4096)
            .unwrap()
            .unwrap();
        let Incoming::Batch(decoded) = codec.decode::<SupportOp<Update>>(&bytes, 42, 10).unwrap()
        else {
            panic!()
        };
        assert_eq!(decoded.batch().events().len(), 3); // Includes the buffered successor and two origins.
        receiver.receive_batch(decoded.clone());
        receiver.receive_batch(decoded);
        receiver.receive(compact);
        assert_eq!(receiver.delivered_count(), 4);
        assert_eq!(receiver.tcsb().inbox_len(), 0);
        for item in ["first", "change", "compact", "relay"] {
            assert!(receiver.query(&Contains(item.to_owned())));
        }
        assert_eq!(
            receiver.state().protocol().get_oracle().query(),
            StableReplicaId(10)
        );
    }

    #[test]
    fn canonical_wire_indices_handle_local_ordering_causality_and_duplicates() {
        let codec = Codec::new([10, 2]);
        let mut a = replica("2");
        let mut b = replica("10");
        let first = a.send(SetUpdate::Add("x".into())).unwrap();
        let second = a.send(SetUpdate::Remove("x".into())).unwrap();
        for message in [&second, &second, &first, &first] {
            let bytes = codec.encode_event(message.event()).unwrap();
            let Incoming::Event(decoded) = codec.decode::<Update>(&bytes, 2, 10).unwrap() else {
                panic!()
            };
            b.receive(decoded);
        }
        assert_eq!(b.delivered_count(), 2);
        assert!(!b.query(&Contains("x".to_string())));
    }

    #[test]
    fn bounded_pulls_rotate_origins_retry_losses_and_deliver_each_event_once() {
        let members = ["2", "10", "20", "30"];
        let codec = Codec::new([2, 10, 20, 30]);
        let mut a = TestReplica::bootstrap("2".into(), &members);
        let mut donor = TestReplica::bootstrap("10".into(), &members);
        let mut c = TestReplica::bootstrap("20".into(), &members);
        let mut requester = TestReplica::bootstrap("30".into(), &members);
        for i in 0..8 {
            donor.receive(a.send(SetUpdate::Add(format!("a{i}"))).unwrap());
            donor.receive(c.send(SetUpdate::Add(format!("c{i}"))).unwrap());
        }
        donor.send(SetUpdate::Add("from donor".into())).unwrap();
        let mut origins = Vec::new();
        for cursor in 0..40 {
            let pull = codec.encode_pull(requester.delivered_version()).unwrap();
            let Incoming::Pull(pull) = codec.decode::<Update>(&pull, 30, 10).unwrap() else {
                panic!()
            };
            let recovery = donor.recovery(pull);
            let Some(frame) = codec.encode_recovery(&recovery, cursor % 4, 1, 64).unwrap() else {
                break;
            };
            assert!(frame.len() <= 64);
            let Incoming::Batch(batch) = codec.decode::<Update>(&frame, 10, 30).unwrap() else {
                panic!()
            };
            assert_eq!(batch.batch().events().len(), 1);
            let event = &batch.batch().events()[0];
            origins.push(event.id().origin_id().as_ref().to_owned());
            if cursor != 0 {
                requester.receive_batch(batch.clone());
                requester.receive_batch(batch);
            }
        }
        assert_eq!(&origins[..3], &["10", "2", "20"]);
        assert_eq!(requester.delivered_count(), 17);
    }

    #[test]
    fn bounded_recovery_honors_byte_budget_and_sends_oversized_events_alone() {
        let codec = Codec::new([2, 10]);
        let mut donor = replica("2");
        let requester = replica("10");
        let value = "x".repeat(200);
        let example = donor.send(SetUpdate::Add(value.clone())).unwrap();
        donor.send(SetUpdate::Remove(value)).unwrap();
        let single_len = codec.encode_event(example.event()).unwrap().len();
        let recovery = donor.recovery(requester.since());
        let single = codec
            .encode_recovery(&recovery, 0, 8, single_len + 8)
            .unwrap()
            .unwrap();
        assert!(single.len() <= single_len + 8);
        let oversized = codec.encode_recovery(&recovery, 0, 8, 1).unwrap().unwrap();
        assert_eq!(oversized, single);
        for frame in [single, oversized] {
            let Incoming::Batch(batch) = codec.decode::<Update>(&frame, 2, 10).unwrap() else {
                panic!()
            };
            assert_eq!(batch.batch().events().len(), 1);
        }

        let mut donor = replica("2");
        let probe = donor.send(SetUpdate::Add("x".repeat(100_000))).unwrap();
        let overhead = codec.encode_event(probe.event()).unwrap().len() - 100_000;
        let mut donor = replica("2");
        donor
            .send(SetUpdate::Add("y".repeat(MAX_FRAME_BYTES - overhead)))
            .unwrap();
        let recovery = donor.recovery(requester.since());
        let frame = codec
            .encode_recovery(&recovery, 0, 8, 256 * 1024)
            .unwrap()
            .unwrap();
        assert_eq!(frame.len(), MAX_FRAME_BYTES);
        assert!(matches!(
            codec.decode::<Update>(&frame, 2, 10).unwrap(),
            Incoming::Event(_)
        ));
    }

    #[test]
    fn pulls_advertise_the_delivered_clock_with_no_inbox_exceptions() {
        let codec = Codec::new([2, 10]);
        let mut a = replica("2");
        let mut b = replica("10");
        b.send(SetUpdate::NoOp).unwrap();
        let original = codec.encode_pull(b.delivered_version()).unwrap();
        a.send(SetUpdate::NoOp).unwrap();
        for _ in 0..256 {
            b.receive(a.send(SetUpdate::NoOp).unwrap());
        }
        assert_eq!(b.since().since().except().len(), 256);
        let pull = codec.encode_pull(b.delivered_version()).unwrap();
        assert_eq!(pull, original);
        let Incoming::Pull(pull) = codec.decode::<Update>(&pull, 10, 2).unwrap() else {
            panic!()
        };
        assert_eq!(pull.since().version().origin_seq(), 1);
        assert!(pull.since().except().is_empty());
    }

    #[test]
    fn recovery_excludes_buffered_events_until_their_dependencies_are_delivered() {
        let members = ["2", "10", "20", "30"];
        let codec = Codec::new([2, 10, 20, 30]);
        let mut a = TestReplica::bootstrap("2".into(), &members);
        let mut donor = TestReplica::bootstrap("10".into(), &members);
        let mut c = TestReplica::bootstrap("20".into(), &members);
        let requester = TestReplica::bootstrap("30".into(), &members);
        let first = a.send(SetUpdate::NoOp).unwrap();
        let dependency = c.send(SetUpdate::NoOp).unwrap();
        a.receive(dependency.clone());
        let blocked = a.send(SetUpdate::NoOp).unwrap();
        donor.receive(first);
        donor.receive(blocked.clone());
        assert_eq!(donor.tcsb().inbox_len(), 1);
        assert_eq!(donor.tcsb().outbox_len(), 2);

        let batch = donor.pull(requester.since());
        assert_eq!(batch.batch().events().len(), 1);
        assert_eq!(batch.batch().events()[0].id().seq(), 1);
        let recovery = donor.recovery(requester.since());
        let frame = codec
            .encode_recovery(&recovery, 0, 64, 1024)
            .unwrap()
            .unwrap();
        let Incoming::Batch(batch) = codec.decode::<Update>(&frame, 10, 30).unwrap() else {
            panic!()
        };
        assert_eq!(batch.batch().events().len(), 1);

        let blocked = codec.event(blocked.event()).unwrap();
        let mut version = codec.clock(donor.delivered_version()).unwrap();
        let origin = usize::from(blocked.version.origin);
        // Cover the event's own sequence but leave a dependency uncovered.
        version.entries[origin] = blocked.version.entries[origin];
        let malformed = codec
            .encode(&Payload::Batch {
                version,
                events: vec![blocked],
            })
            .unwrap();
        assert_eq!(
            codec
                .decode::<Update>(&malformed, 10, 30)
                .err()
                .unwrap()
                .to_string(),
            "event exceeds batch clock"
        );

        donor.receive(dependency);
        assert_eq!(donor.tcsb().inbox_len(), 0);
        let recovery = donor.recovery(requester.since());
        let frame = codec
            .encode_recovery(&recovery, 0, 64, 1024)
            .unwrap()
            .unwrap();
        let Incoming::Batch(batch) = codec.decode::<Update>(&frame, 10, 30).unwrap() else {
            panic!()
        };
        let events = batch.batch().events();
        assert_eq!(events.len(), 3);
        assert!(
            events
                .iter()
                .any(|event| event.id().origin_id().as_ref() == "2" && event.id().seq() == 2)
        );
    }

    #[test]
    fn malformed_frames_and_self_origin_events_are_rejected() {
        let codec = Codec::new([2, 10]);
        let mut a = replica("2");
        let message = a.send(SetUpdate::NoOp).unwrap();
        let bytes = codec.encode_event(message.event()).unwrap();
        assert!(codec.decode::<Update>(&bytes, 10, 2).is_err());
        assert!(codec.decode::<Update>(&bytes, 99, 10).is_err());
        assert!(
            codec
                .decode::<Update>(&bytes[..bytes.len() - 1], 2, 10)
                .is_err()
        );
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        assert!(codec.decode::<Update>(&trailing, 2, 10).is_err());
        for version in [
            Clock {
                origin: 0,
                entries: vec![1],
            },
            Clock {
                origin: 2,
                entries: vec![1, 0],
            },
            Clock {
                origin: 0,
                entries: vec![usize::MAX, 1],
            },
        ] {
            let bytes = codec
                .encode(&Payload::Event(WireEvent {
                    version,
                    update: SetUpdate::<String>::NoOp,
                }))
                .unwrap();
            assert!(codec.decode::<Update>(&bytes, 2, 10).is_err());
        }
        let bytes = codec
            .encode(&Payload::<()>::Pull {
                version: Clock {
                    origin: 1,
                    entries: vec![0, 0],
                },
                except: vec![],
            })
            .unwrap();
        assert!(codec.decode::<Update>(&bytes, 2, 10).is_err());
    }
}
