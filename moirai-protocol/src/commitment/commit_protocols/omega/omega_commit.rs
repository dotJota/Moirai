use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    commitment::{
        commit_protocols::omega::{
            oracle::IsOracle,
            support_op::{PartialReference, SupportOp, VoteEncoding},
            versioned_vote::VersionedVote,
            vote_log::VoteLog,
            vote_origin::VoteOrigin,
        },
        protocol::AtomicBroadcastProtocol,
        wire_id::{StableEventId, StableReplicaId},
    },
    event::Event,
    replica::{ReplicaId, ReplicaIdx},
    state::{effect_context::EffectContext, log::IsLog},
};

#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub struct OmegaCommit<O>
where
    O: IsOracle,
{
    oracle: O,
    vote_log: VoteLog,
    committed_frontier: Option<CausalFrontier>,
    system_members: Vec<(StableReplicaId, ReplicaId)>,
    local_indices: FxHashMap<StableReplicaId, ReplicaIdx>,
    member_indices: Vec<ReplicaIdx>,
    name_order: Vec<usize>,
    own_id: StableReplicaId,
    // The last causally delivered sequence and resolved vote for each origin.
    // Unlike VoteLog metadata these baselines survive every pruning cut.
    delivered_votes: Vec<Option<(usize, StableReplicaId)>>,
}

impl<L, O> AtomicBroadcastProtocol<L> for OmegaCommit<O>
where
    L: IsLog,
    O: IsOracle,
{
    type Update = SupportOp<L::Update>;

    fn child_op(op: &Self::Update) -> &L::Update {
        &op.op
    }

    fn is_default(&self) -> bool {
        self.vote_log.is_empty()
    }

    fn ab_prepare(&self, op: L::Update) -> Self::Update {
        self.assert_configured();
        let (vote, is_partial, reference) = self.select_metadata();
        let mut payload = SupportOp::new(op, vote, is_partial, reference);
        // TCSB puts the issuer at index zero and synchronously delivers each
        // successful local send before another sequence can be issued.
        if let Some((seq, previous_vote)) = self.delivered_votes[0] {
            if vote == previous_vote {
                payload.vote = VoteEncoding::Previous;
            }
            if reference.is_some_and(|id| id.origin == self.own_id && id.seq == seq as u64) {
                payload.last_partial = PartialReference::PreviousOwnEvent;
            }
        }
        payload
    }

    fn ab_handler(&mut self, event: Event<Self::Update>, _ctx: &mut EffectContext<'_>) {
        self.assert_configured();
        assert_eq!(
            event.version().iter().count(),
            self.system_members.len(),
            "Fixed membership changed"
        );
        let event = self.oracle.update(event);
        let origin = event.version().origin_idx();
        let seq = event.version().origin_seq();
        let payload = event.op();
        assert!(
            payload.is_partial || payload.last_partial == PartialReference::Absent,
            "Non-partial vertex has a partial reference"
        );
        let predecessor = self.delivered_votes[origin.0];
        assert_eq!(
            predecessor.map_or(0, |(seq, _)| seq).checked_add(1),
            Some(seq),
            "Missing immediate commitment predecessor"
        );
        let stable_vote = match payload.vote {
            VoteEncoding::Explicit(vote) => vote,
            VoteEncoding::Previous => {
                predecessor
                    .expect("First event must carry an explicit vote")
                    .1
            }
        };
        let vote = self.local_id(stable_vote);
        let last_partial = match payload.last_partial {
            PartialReference::Absent => None,
            PartialReference::Explicit(id) => Some(id),
            PartialReference::PreviousOwnEvent => {
                assert!(seq > 1, "First event cannot reference its predecessor");
                Some(StableEventId::new(
                    self.system_members[origin.0].0,
                    (seq - 1) as u64,
                ))
            }
        };
        let last_partial = last_partial.map(|id| {
            assert!(id.seq > 0, "Invalid checkpoint ID");
            let origin = self.local_id(id.origin);
            let seq = usize::try_from(id.seq).expect("Checkpoint sequence exceeds local range");
            let previous = event.version().seq_by_idx(origin);
            assert!(
                seq <= previous && (origin != event.version().origin_idx() || seq < previous),
                "Checkpoint must be in the event's strict causal past"
            );
            VoteOrigin::new(origin, seq)
        });
        let origin_order = self.name_order[event.version().origin_idx().0];
        let vertex = VersionedVote::new(
            vote,
            event.version().clone(),
            payload.is_partial,
            last_partial,
            origin_order,
        );
        self.vote_log.insert(vertex);
        self.delivered_votes[origin.0] = Some((seq, stable_vote));
    }

    fn ab_ready_to_commit(&self) -> Vec<&Version> {
        self.vote_log.ready_to_commit(&self.member_indices)
    }

    fn ab_prune(&mut self, event_version: &Version) {
        let meta_frontier = self.vote_log.get_causal_frontier(event_version);
        self.vote_log.prune(&meta_frontier);
    }

    fn ab_last_committed(&self) -> Option<&CausalFrontier> {
        self.committed_frontier.as_ref()
    }

    fn ab_set_last_committed(&mut self, event_version: &Version) {
        self.vote_log.set_committed(event_version);
        self.committed_frontier = self
            .vote_log
            .last_committed
            .as_ref()
            .map(|checkpoint| CausalFrontier::from(checkpoint.version()));
    }
}

impl<O> OmegaCommit<O>
where
    O: IsOracle,
{
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure fixed membership once. Pass the same member order to TCSB's
    /// `Replica::bootstrap_with_state`; both put the local member at index zero.
    pub fn from_parts(
        mut oracle: O,
        mut system_members: Vec<(StableReplicaId, ReplicaId)>,
        own_id: StableReplicaId,
    ) -> Self {
        assert!(
            !system_members.is_empty(),
            "Commitment requires nonempty fixed membership"
        );
        let mut stable_ids = FxHashSet::default();
        let mut names = FxHashSet::default();
        for (id, name) in &system_members {
            assert!(stable_ids.insert(*id), "Duplicate stable member ID");
            assert!(names.insert(name), "Duplicate replica ID");
        }
        let own = system_members
            .iter()
            .position(|(id, _)| *id == own_id)
            .expect("Own ID must be a configured member");
        let own = system_members.remove(own);
        system_members.insert(0, own);
        let local_indices: FxHashMap<_, _> = system_members
            .iter()
            .enumerate()
            .map(|(idx, (id, _))| (*id, ReplicaIdx(idx)))
            .collect();
        let member_indices: Vec<_> = (0..system_members.len()).map(ReplicaIdx).collect();
        let mut by_name = member_indices.clone();
        by_name.sort_unstable_by(|a, b| system_members[a.0].1.cmp(&system_members[b.0].1));
        let mut name_order = vec![0; system_members.len()];
        for (rank, idx) in by_name.into_iter().enumerate() {
            name_order[idx.0] = rank;
        }
        oracle.configure_members(&system_members.iter().map(|(id, _)| *id).collect::<Vec<_>>());
        assert!(
            local_indices.contains_key(&oracle.query()),
            "Oracle must name a configured member"
        );
        Self {
            oracle,
            vote_log: VoteLog::default(),
            committed_frontier: None,
            delivered_votes: vec![None; system_members.len()],
            system_members,
            local_indices,
            member_indices,
            name_order,
            own_id,
        }
    }

    pub fn get_oracle(&self) -> &O {
        &self.oracle
    }

    pub fn get_mut_oracle(&mut self) -> &mut O {
        &mut self.oracle
    }

    pub fn get_own_id(&self) -> StableReplicaId {
        self.own_id
    }

    pub fn set_oracle(&mut self, mut oracle: O) {
        oracle.configure_members(
            &self
                .system_members
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
        );
        assert!(
            self.local_indices.contains_key(&oracle.query()),
            "Oracle must name a configured member"
        );
        self.oracle = oracle;
    }

    /// Fixed membership in local TCSB index order, with this replica first.
    pub fn get_members(&self) -> &[(StableReplicaId, ReplicaId)] {
        &self.system_members
    }

    fn assert_configured(&self) {
        assert!(
            !self.system_members.is_empty(),
            "Use from_stable/from_parts and Replica::bootstrap_with_state"
        );
    }

    fn select_metadata(&self) -> (StableReplicaId, bool, Option<StableEventId>) {
        let (is_partial, previous) = self
            .vote_log
            .is_potential(ReplicaIdx(0), &self.member_indices);
        let vote = self.oracle.query();
        assert!(
            self.local_indices.contains_key(&vote),
            "Oracle must name a configured member"
        );
        let reference = previous.map(|id| {
            StableEventId::new(
                self.system_members[id.id().0].0,
                u64::try_from(id.seq()).expect("Event sequence exceeds wire ID range"),
            )
        });
        (vote, is_partial, reference)
    }

    fn local_id(&self, stable: StableReplicaId) -> ReplicaIdx {
        *self
            .local_indices
            .get(&stable)
            .expect("Unknown stable replica ID")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        broadcast::internalizer::Interner,
        commitment::{
            commit_log::CommitmentLog, commit_protocols::omega::oracle::Omega,
            examples::commit_set::CommitSet,
        },
        state::po_log::VecLog,
    };

    type Log = VecLog<CommitSet<u8>>;

    #[test]
    fn committed_frontier_tracks_the_full_checkpoint() {
        let mut protocol = OmegaCommit::<Omega>::default();
        assert!(
            <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_last_committed(&protocol)
                .is_none()
        );
        let mut interner = Interner::new();
        let (origin, _) = interner.intern(&ReplicaId::from("A"));
        let mut version = Version::new(origin, interner.resolver().clone());
        version.set_by_idx(origin, 1);
        protocol
            .vote_log
            .insert(VersionedVote::new(origin, version.clone(), true, None, 0));
        <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_set_last_committed(
            &mut protocol,
            &version,
        );
        assert_eq!(
            <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_last_committed(&protocol),
            Some(&CausalFrontier::from(&version)),
        );
    }

    #[test]
    fn fixed_tables_match_tcsb_with_sparse_ids_and_unsorted_names() {
        use crate::{
            broadcast::tcsb::Tcsb,
            replica::{IsReplica, Replica},
        };
        let members = vec![
            (StableReplicaId(42), ReplicaId::from("zulu")),
            (StableReplicaId(7), ReplicaId::from("middle")),
            (StableReplicaId(u16::MAX), ReplicaId::from("alpha")),
        ];
        let ids: Vec<_> = members.iter().map(|(_, id)| id.clone()).collect();
        for (own, name) in &members {
            let protocol = OmegaCommit::from_parts(Omega::with_leader(*own), members.clone(), *own);
            let node = Replica::<CommitmentLog<Log, OmegaCommit<Omega>>, Tcsb<SupportOp<_>>>::bootstrap_with_state(
                name.clone(), &ids, CommitmentLog::new(Log::default(), protocol.clone()));
            let since = node.since();
            for (idx, (stable, name)) in protocol.get_members().iter().enumerate() {
                assert_eq!(protocol.local_id(*stable), ReplicaIdx(idx));
                // Verify the unchanged clock metadata at the TCSB boundary.
                assert_eq!(since.resolver().resolve(ReplicaIdx(idx)), Some(name));
            }
            assert_eq!(protocol.local_id(*own), ReplicaIdx(0));
            assert_eq!(
                protocol.name_order[protocol.local_id(StableReplicaId(u16::MAX)).0],
                0
            );
            assert_eq!(
                protocol.name_order[protocol.local_id(StableReplicaId(7)).0],
                1
            );
            assert_eq!(
                protocol.name_order[protocol.local_id(StableReplicaId(42)).0],
                2
            );
        }
    }

    #[test]
    fn event_oracle_uses_the_fixed_local_order_before_and_after_replacement() {
        use super::super::oracle::EventOracle;
        use crate::{
            broadcast::tcsb::Tcsb,
            replica::{IsReplica, Replica},
        };
        let members = vec![
            (StableReplicaId(9), ReplicaId::from("A")),
            (StableReplicaId(3), ReplicaId::from("B")),
        ];
        let mut protocol = OmegaCommit::from_parts(
            EventOracle::with_leader(StableReplicaId(9)),
            members,
            StableReplicaId(3),
        );
        let mut node = Replica::<CommitmentLog<Log, OmegaCommit<EventOracle>>, Tcsb<SupportOp<_>>>::bootstrap_with_state(
            "B".into(), &["A", "B"], CommitmentLog::new(Log::default(), protocol.clone()));
        let message = node
            .send(crate::commitment::examples::commit_set::SetUpdate::Add(7))
            .unwrap();
        assert_eq!(
            message.event().op().vote,
            VoteEncoding::Explicit(StableReplicaId(9))
        );
        // Replaying only the immutable event through a freshly configured oracle
        // must observe local index zero as B (stable ID 3), rather than A.
        protocol.get_mut_oracle().update(message.event().clone());
        assert_eq!(protocol.get_oracle().query(), StableReplicaId(3));
        protocol.set_oracle(EventOracle::with_leader(StableReplicaId(9)));
        assert_eq!(protocol.get_oracle().query(), StableReplicaId(9));
        protocol.get_mut_oracle().update(message.event().clone());
        assert_eq!(protocol.get_oracle().query(), StableReplicaId(3));
    }

    #[test]
    fn invalid_predecessors_leave_vote_log_and_baseline_untouched() {
        use crate::event::{id::EventId, lamport::Lamport};
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let own = StableReplicaId(42);
        let name = ReplicaId::from("A");
        let mut protocol =
            OmegaCommit::from_parts(Omega::with_leader(own), vec![(own, name.clone())], own);
        let mut interner = Interner::new();
        let (origin, _) = interner.intern(&name);
        let mut version = Version::new(origin, interner.resolver().clone());
        version.increment();
        for (vote, last_partial) in [
            (VoteEncoding::Previous, PartialReference::Absent),
            (
                VoteEncoding::Explicit(own),
                PartialReference::PreviousOwnEvent,
            ),
            (
                VoteEncoding::Explicit(own),
                PartialReference::Explicit(StableEventId::new(own, 1)),
            ),
        ] {
            let event = Event::new(
                EventId::from(&version),
                Lamport::from(&version),
                SupportOp {
                    vote,
                    is_partial: true,
                    last_partial,
                    op: crate::commitment::examples::commit_set::SetUpdate::NoOp,
                },
                version.clone(),
            );
            let result = catch_unwind(AssertUnwindSafe(|| {
                <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_handler(
                    &mut protocol,
                    event,
                    &mut EffectContext::root("test", None),
                );
            }));
            assert!(result.is_err());
            assert!(protocol.vote_log.is_empty());
            assert_eq!(protocol.delivered_votes, [None]);
        }
    }

    #[cfg(feature = "test_utils")]
    #[test]
    fn compact_and_explicit_paths_match_through_changes_and_pruning() {
        use crate::{
            broadcast::tcsb::Tcsb,
            commitment::examples::commit_set::SetUpdate,
            data_type::{query::Read, sequential::SequentialEval},
            replica::{IsReplica, Replica},
        };
        use std::{cell::RefCell, collections::HashSet};

        #[derive(Default)]
        struct Path {
            inner: OmegaCommit<Omega>,
            explicit: bool,
            ready: RefCell<Vec<Version>>,
        }

        impl AtomicBroadcastProtocol<Log> for Path {
            type Update = SupportOp<SetUpdate<u8>>;

            fn ab_prepare(&self, op: SetUpdate<u8>) -> Self::Update {
                if !self.explicit {
                    return <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_prepare(
                        &self.inner,
                        op,
                    );
                }
                let (partial, reference) = self
                    .inner
                    .vote_log
                    .is_potential(ReplicaIdx(0), &self.inner.member_indices);
                SupportOp::new(
                    op,
                    self.inner.oracle.query(),
                    partial,
                    reference.map(|id| {
                        StableEventId::new(self.inner.system_members[id.id().0].0, id.seq() as u64)
                    }),
                )
            }

            fn child_op(op: &Self::Update) -> &SetUpdate<u8> {
                &op.op
            }
            fn is_default(&self) -> bool {
                self.inner.vote_log.is_empty()
            }

            fn ab_handler(&mut self, event: Event<Self::Update>, ctx: &mut EffectContext<'_>) {
                if !self.explicit {
                    <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_handler(
                        &mut self.inner,
                        event,
                        ctx,
                    );
                    return;
                }
                let payload = event.op();
                let VoteEncoding::Explicit(vote) = payload.vote else {
                    panic!("explicit baseline")
                };
                let reference = match payload.last_partial {
                    PartialReference::Absent => None,
                    PartialReference::Explicit(id) => Some(VoteOrigin::new(
                        self.inner.local_id(id.origin),
                        id.seq as usize,
                    )),
                    PartialReference::PreviousOwnEvent => panic!("explicit baseline"),
                };
                self.inner.vote_log.insert(VersionedVote::new(
                    self.inner.local_id(vote),
                    event.version().clone(),
                    payload.is_partial,
                    reference,
                    self.inner.name_order[event.version().origin_idx().0],
                ));
            }

            fn ab_ready_to_commit(&self) -> Vec<&Version> {
                let ready = self
                    .inner
                    .vote_log
                    .ready_to_commit(&self.inner.member_indices);
                self.ready
                    .borrow_mut()
                    .extend(ready.iter().map(|version| (*version).clone()));
                ready
            }
            fn ab_prune(&mut self, version: &Version) {
                <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_prune(
                    &mut self.inner,
                    version,
                );
            }
            fn ab_last_committed(&self) -> Option<&CausalFrontier> {
                self.inner.committed_frontier.as_ref()
            }
            fn ab_set_last_committed(&mut self, version: &Version) {
                <OmegaCommit<Omega> as AtomicBroadcastProtocol<Log>>::ab_set_last_committed(
                    &mut self.inner,
                    version,
                );
            }
        }

        type Node = Replica<CommitmentLog<Log, Path>, Tcsb<SupportOp<SetUpdate<u8>>>>;
        let ids = [
            StableReplicaId(42),
            StableReplicaId(7),
            StableReplicaId(u16::MAX),
        ];
        let names = ["zulu", "middle", "alpha"];
        let members: Vec<_> = ids.into_iter().zip(names.map(ReplicaId::from)).collect();
        let network = |explicit| {
            (0..3)
                .map(|i| {
                    let protocol = Path {
                        inner: OmegaCommit::from_parts(
                            Omega::with_leader(ids[0]),
                            members.clone(),
                            ids[i],
                        ),
                        explicit,
                        ..Path::default()
                    };
                    Node::bootstrap_with_state(
                        names[i].into(),
                        &names,
                        CommitmentLog::new(Log::default(), protocol),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut compact = network(false);
        let mut explicit = network(true);
        // Start with concurrent no-ops, delivered in different orders across
        // replicas but identically in each corresponding explicit execution.
        for nodes in [&mut compact, &mut explicit] {
            let first: Vec<_> = nodes
                .iter_mut()
                .map(|node| node.send(SetUpdate::NoOp).unwrap())
                .collect();
            for (receiver, node) in nodes.iter_mut().enumerate() {
                let order = if receiver == 1 { [2, 1, 0] } else { [0, 1, 2] };
                for issuer in order {
                    if issuer != receiver {
                        node.receive(first[issuer].clone());
                    }
                }
            }
        }
        // Discard a prepared vote change. No sequence was issued, so a
        // subsequent preparation with the actual predecessor vote reuses it.
        compact[0]
            .state_mut()
            .protocol_mut()
            .inner
            .oracle
            .set_leader(ids[1]);
        assert_eq!(
            compact[0].prepare(SetUpdate::NoOp).vote,
            VoteEncoding::Explicit(ids[1])
        );
        compact[0]
            .state_mut()
            .protocol_mut()
            .inner
            .oracle
            .set_leader(ids[0]);
        assert_eq!(
            compact[0].prepare(SetUpdate::NoOp).vote,
            VoteEncoding::Previous
        );

        let mut repeated = 0;
        let mut shorthand = 0;
        for round in 0..72 {
            // Stable A, then B, then back to A. Begin with a dissenting issuer.
            let leader = if (24..48).contains(&round) {
                ids[1]
            } else {
                ids[0]
            };
            for origin in 0..3 {
                let vote = if round == 0 && origin == 2 {
                    ids[2]
                } else {
                    leader
                };
                for nodes in [&mut compact, &mut explicit] {
                    nodes[origin]
                        .state_mut()
                        .protocol_mut()
                        .inner
                        .oracle
                        .set_leader(vote);
                }
                let cmd = SetUpdate::Add((round * 3 + origin) as u8);
                let trial = compact[origin].prepare(cmd.clone());
                let a = compact[origin].send(cmd.clone()).unwrap();
                let b = explicit[origin].send(cmd).unwrap();
                assert_eq!(trial.vote, a.event().op().vote);
                assert_eq!(trial.last_partial, a.event().op().last_partial);
                if [24, 48].contains(&round) || (round == 0 && origin == 2) {
                    assert_eq!(trial.vote, VoteEncoding::Explicit(vote));
                }
                repeated += usize::from(trial.vote == VoteEncoding::Previous);
                shorthand += usize::from(trial.last_partial == PartialReference::PreviousOwnEvent);
                for i in 0..3 {
                    if i != origin {
                        compact[i].receive(a.clone());
                        compact[i].receive(a.clone());
                        explicit[i].receive(b.clone());
                    }
                    let left = compact[i].state();
                    let right = explicit[i].state();
                    let l = left.protocol();
                    let r = right.protocol();
                    assert_eq!(l.inner.vote_log.causal_votes, r.inner.vote_log.causal_votes);
                    let vertices = |path: &Path| {
                        path.inner
                            .vote_log
                            .partial_leaders
                            .iter()
                            .map(|(vertex, support)| {
                                let (origin, vote, version, partial, reference) =
                                    vertex.clone().split();
                                (
                                    origin,
                                    vote,
                                    version.iter().collect::<Vec<_>>(),
                                    partial,
                                    reference,
                                    support.clone(),
                                )
                            })
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(vertices(l), vertices(r));
                    let checkpoints = |path: &Path| {
                        path.ready
                            .borrow()
                            .iter()
                            .map(|v| (v.origin_idx(), v.iter().collect::<Vec<_>>()))
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(checkpoints(l), checkpoints(r));
                    assert_eq!(
                        left.committed_frontier()
                            .map(|f| f.iter().collect::<Vec<_>>()),
                        right
                            .committed_frontier()
                            .map(|f| f.iter().collect::<Vec<_>>()),
                    );
                    let stable = |log: &Log| -> HashSet<u8, _> {
                        SequentialEval::eval(log.stable(), &Read::new())
                    };
                    assert_eq!(stable(left.child()), stable(right.child()));
                }
            }
        }
        assert!(repeated > 190 && shorthand > 10);
        let committed_prefix = |node: &Node| {
            node.state()
                .protocol()
                .ready
                .borrow()
                .iter()
                .map(|v| {
                    let mut clock = v
                        .iter()
                        .map(|(idx, seq)| (v.resolver().resolve(idx).unwrap().clone(), seq))
                        .collect::<Vec<_>>();
                    clock.sort_unstable();
                    (v.origin_id().clone(), clock)
                })
                .collect::<Vec<_>>()
        };
        let prefixes: Vec<_> = compact.iter().map(committed_prefix).collect();
        for a in &prefixes {
            for b in &prefixes {
                assert!(a.starts_with(b) || b.starts_with(a));
            }
        }
        for node in &compact {
            let prefix = node.state().protocol().ready.borrow();
            assert!(prefix.len() > 10);
            let state: HashSet<u8, _> = node.query(&Read::new());
            assert_eq!(state.len(), 216);
        }
    }
}
