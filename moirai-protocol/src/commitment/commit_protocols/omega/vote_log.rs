use std::collections::{BTreeMap, BTreeSet};

use super::{
    versioned_vote::{VersionedVote, VoteOrder},
    vote_origin::VoteOrigin,
};
use crate::{
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    replica::ReplicaIdx,
};

#[cfg(test)]
pub(super) mod reference;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
struct Candidate {
    vertex: VersionedVote,
    /// Presence means still supporting; true means the first successor has arrived.
    /// The map length counts both pending and confirmed support.
    support: BTreeMap<ReplicaIdx, bool>,
    confirmed: usize,
}

#[derive(Debug, Clone, Copy)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
struct DeliveredVote {
    seq: usize,
    vote: ReplicaIdx,
    run_start: usize,
}

/// Causally delivered votes and incremental support for candidate leaders.
#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub struct VoteLog {
    quorum: usize,
    causal_votes: BTreeMap<ReplicaIdx, BTreeMap<usize, ReplicaIdx>>,
    latest_votes: Vec<Option<DeliveredVote>>,
    latest_vote_counts: Vec<usize>,
    partial_leaders: BTreeMap<VoteOrder, Candidate>,
    candidate_keys: BTreeMap<VoteOrigin, VoteOrder>,
    /// Per arriving origin, pending candidates grouped by candidate issuer,
    /// then ordered by that issuer's sequence.
    waiting: Vec<BTreeMap<ReplicaIdx, BTreeMap<usize, VoteOrder>>>,
    pub(super) last_committed: Option<VersionedVote>,
    has_new_leader: bool,
}

impl VoteLog {
    /// The fixed local member indices are 0 through member_count - 1.
    pub fn new(member_count: usize) -> Self {
        assert!(
            member_count > 0,
            "Commitment requires a fixed nonempty membership"
        );
        Self {
            quorum: member_count / 2 + 1,
            latest_votes: vec![None; member_count],
            latest_vote_counts: vec![0; member_count],
            waiting: vec![BTreeMap::new(); member_count],
            ..Self::default()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.causal_votes.values().all(BTreeMap::is_empty)
            && self.partial_leaders.is_empty()
            && self.last_committed.is_none()
    }

    pub fn insert(&mut self, vertex: VersionedVote) {
        assert!(
            vertex.origin_idx().0 < self.latest_votes.len()
                && vertex.vote().0 < self.latest_votes.len(),
            "Votes must use configured local member indices"
        );
        assert!(vertex.origin_seq() > 0, "Votes must identify actual events");
        let origin = vertex.origin_idx();
        let vote = vertex.vote();
        let previous = self.latest_votes[origin.0];
        let previous_seq = previous.map_or(0, |latest| latest.seq);
        assert_eq!(
            previous_seq,
            vertex.origin_seq() - 1,
            "Votes must be delivered once, in causal order"
        );
        let seq = vertex.origin_seq();
        let run_start = if let Some(latest) = previous.filter(|latest| latest.vote == vote) {
            latest.run_start
        } else {
            if let Some(old) = previous {
                self.latest_vote_counts[old.vote.0] -= 1;
            }
            self.latest_vote_counts[vote.0] += 1;
            seq
        };
        self.latest_votes[origin.0] = Some(DeliveredVote {
            seq,
            vote,
            run_start,
        });
        self.causal_votes
            .entry(origin)
            .or_default()
            .insert(seq, vote);
        self.update_partial_states(&vertex);

        // A delayed candidate concurrent with a committed checkpoint can never
        // enter its committed chain. Its old predecessor votes may be pruned.
        // Still record its vote above: later candidates can depend on it.
        if vertex.is_partial() && self.after_committed(&vertex) {
            let support = self.get_partial_state(&vertex);
            let key = vertex.order_key();
            let candidate_origin = vertex.origin_idx();
            let candidate_seq = vertex.origin_seq();

            for origin in support.keys() {
                self.waiting[origin.0]
                    .entry(candidate_origin)
                    .or_default()
                    .insert(candidate_seq, key);
            }
            self.candidate_keys
                .insert(vertex.vote_origin().clone(), key);
            self.partial_leaders.insert(
                key,
                Candidate {
                    vertex,
                    support,
                    // Under causal delivery no first successor can have arrived.
                    confirmed: 0,
                },
            );
        }
    }

    fn after_committed(&self, vertex: &VersionedVote) -> bool {
        self.last_committed.as_ref().is_none_or(|committed| {
            vertex.vote_origin() != committed.vote_origin()
                && committed
                    .version()
                    .iter()
                    .all(|(r, seq)| vertex.version().seq_by_idx(r) >= seq)
        })
    }

    fn already_committed(&self, id: &VoteOrigin) -> bool {
        self.last_committed
            .as_ref()
            .is_some_and(|v| id.seq() <= v.version().seq_by_idx(id.id()))
    }

    /// No successor of a newly delivered vertex has been delivered yet.
    fn get_partial_state(&self, vertex: &VersionedVote) -> BTreeMap<ReplicaIdx, bool> {
        let mut state = BTreeMap::new();
        for (&replica, trace) in &self.causal_votes {
            let previous = if replica == vertex.origin_idx() {
                vertex.origin_seq() - 1
            } else {
                vertex.version().seq_by_idx(replica)
            };
            if previous == 0 {
                continue;
            }
            // For a candidate strictly after last_committed, the metadata
            // retention boundary preserves this predecessor. Never interpret
            // a missing/pruned trace as vacuous support.
            assert!(
                trace.contains_key(&previous),
                "Missing candidate predecessor vote"
            );
            // At insertion the inclusive interval ends at the latest
            // delivery from this origin. First-successor intervals close
            // separately in update_partial_states and never use this test.
            #[cfg(test)]
            reference::count_work(|work| work.suffix += 1);
            let latest = self.latest_votes[replica.0].expect("Missing latest delivered vote");
            if latest.vote == vertex.origin_idx() && latest.run_start <= previous {
                state.insert(replica, false);
            }
        }
        state
    }

    fn update_partial_states(&mut self, vertex: &VersionedVote) {
        let origin = vertex.origin_idx();
        let vote = vertex.vote();
        let seen_seq = vertex.version().seq_by_idx(vote);

        // Take ownership of the groups to update candidate metadata without
        // holding a borrow of the waiting index.
        let mut groups = std::mem::take(&mut self.waiting[origin.0]);

        // This group still agrees with the arriving vote.
        let mut matching = groups.remove(&vote).unwrap_or_default();

        // Every other issuer loses this origin's pending support,
        // regardless of whether the arriving vertex sees the candidate.
        for (_, candidates) in groups {
            for (_, key) in candidates {
                #[cfg(test)]
                reference::count_work(|work| work.updates += 1);
                let candidate = self
                    .partial_leaders
                    .get_mut(&key)
                    .expect("Missing waiting candidate");

                let previous = candidate.support.remove(&origin);
                debug_assert_eq!(previous, Some(false));
            }
        }

        // Matching candidates seen by the arriving vertex gain confirmed
        // support. Unseen candidates remain pending without a metadata lookup.
        while matching
            .first_key_value()
            .is_some_and(|(&seq, _)| seq <= seen_seq)
        {
            let (_, key) = matching
                .pop_first()
                .expect("Checked nonempty waiting group");

            #[cfg(test)]
            reference::count_work(|work| work.updates += 1);

            let candidate = self
                .partial_leaders
                .get_mut(&key)
                .expect("Missing waiting candidate");

            let previous = candidate.support.insert(origin, true);
            debug_assert_eq!(previous, Some(false));

            candidate.confirmed += 1;
            self.has_new_leader |= candidate.confirmed == self.quorum;
        }

        if !matching.is_empty() {
            self.waiting[origin.0].insert(vote, matching);
        }
    }

    pub fn set_committed(&mut self, version: &Version) {
        let Some(candidate) = Self::get_partial_by_vote_origin(
            &self.partial_leaders,
            &self.candidate_keys,
            &VoteOrigin::from(version),
        ) else {
            return;
        };
        assert!(
            self.after_committed(&candidate.vertex),
            "Commit checkpoints must advance causally"
        );
        self.last_committed = Some(candidate.vertex.clone());
    }

    /// Collect all new leaders and their immutable sender-chosen predecessors.
    pub fn ready_to_commit(&mut self) -> Vec<&Version> {
        if !self.has_new_leader {
            return Vec::new();
        }
        let mut ready = BTreeSet::new();
        for candidate in self.partial_leaders.values().rev() {
            #[cfg(test)]
            reference::count_work(|work| work.readiness += 1);
            if candidate.confirmed < self.quorum || !self.after_committed(&candidate.vertex) {
                continue;
            }
            let mut anchor = &candidate.vertex;
            // A previously added checkpoint already has its entire chain in ready.
            while ready.insert(anchor) {
                let Some(id) = anchor.last_partial() else {
                    break;
                };
                if self.already_committed(id) {
                    break;
                }
                let previous = &Self::get_partial_by_vote_origin(
                    &self.partial_leaders,
                    &self.candidate_keys,
                    id,
                )
                .expect("Missing uncommitted predecessor checkpoint")
                .vertex;
                assert!(
                    previous.vote_origin() != anchor.vote_origin()
                        && previous
                            .version()
                            .iter()
                            .all(|(r, seq)| anchor.version().seq_by_idx(r) >= seq),
                    "Checkpoint predecessor must be in its strict causal past"
                );
                anchor = previous;
            }
        }
        let batch = ready.into_iter().map(VersionedVote::version).collect();
        self.has_new_leader = false;
        batch
    }

    pub fn get_leaders(&self) -> BTreeSet<&VersionedVote> {
        self.partial_leaders
            .values()
            .filter(|c| c.confirmed >= self.quorum)
            .map(|c| &c.vertex)
            .collect()
    }

    fn get_partial_by_vote_origin<'a>(
        candidates: &'a BTreeMap<VoteOrder, Candidate>,
        keys: &BTreeMap<VoteOrigin, VoteOrder>,
        id: &VoteOrigin,
    ) -> Option<&'a Candidate> {
        #[cfg(test)]
        reference::count_work(|work| work.lookup += 1);
        keys.get(id).map(|key| &candidates[key])
    }

    #[cfg(test)]
    pub(crate) fn candidate_support(
        &self,
        vertex: &VersionedVote,
    ) -> Option<&BTreeMap<ReplicaIdx, bool>> {
        Self::get_partial_by_vote_origin(
            &self.partial_leaders,
            &self.candidate_keys,
            vertex.vote_origin(),
        )
        .map(|candidate| &candidate.support)
    }

    #[cfg(test)]
    pub(crate) fn retained_vote(&self, origin: ReplicaIdx, seq: usize) -> Option<ReplicaIdx> {
        self.causal_votes.get(&origin)?.get(&seq).copied()
    }

    /// Metadata retention boundary ONLY; not a causally closed application cut.
    /// Retain previous(v) and v, even though their application operations commit.
    pub fn get_causal_frontier(&self, version: &Version) -> CausalFrontier {
        let mut frontier = CausalFrontier::from(version);
        for (r, seq) in version.iter() {
            let retained = if r == version.origin_idx() { 2 } else { 1 };
            frontier.set_by_idx(r, seq.saturating_sub(retained));
        }
        frontier
    }

    pub fn prune(&mut self, frontier: &CausalFrontier) {
        // Each trace is ordered by sequence. Remove its obsolete prefix,
        // stopping as soon as the oldest remaining vote must be retained.
        for (&origin, trace) in &mut self.causal_votes {
            let through = frontier.seq_by_idx(origin);

            while trace
                .first_key_value()
                .is_some_and(|(&seq, _)| seq <= through)
            {
                trace.pop_first();
            }
        }

        // candidate_keys is ordered by (origin, sequence), unlike
        // partial_leaders, whose ordering serves checkpoint selection.
        for r in 0..self.latest_votes.len() {
            let origin = ReplicaIdx(r);
            let through = frontier.seq_by_idx(origin);

            if through == 0 {
                continue;
            }

            let start = VoteOrigin::new(origin, 0);
            let end = VoteOrigin::new(origin, through);

            loop {
                // End the immutable borrow before modifying the maps.
                let obsolete = self
                    .candidate_keys
                    .range(start.clone()..=end.clone())
                    .next()
                    .map(|(id, &key)| (id.clone(), key));

                let Some((id, key)) = obsolete else {
                    break;
                };

                let candidate = self
                    .partial_leaders
                    .remove(&key)
                    .expect("Missing indexed candidate");

                self.candidate_keys.remove(&id);

                // Only pending support has an entry in the waiting index.
                for (support_origin, confirmed) in candidate.support {
                    if confirmed {
                        continue;
                    }

                    let groups = &mut self.waiting[support_origin.0];

                    let group_is_empty = {
                        let pending = groups
                            .get_mut(&id.id())
                            .expect("Missing waiting issuer group");

                        let removed = pending.remove(&id.seq());
                        debug_assert_eq!(removed, Some(key));

                        pending.is_empty()
                    };

                    if group_is_empty {
                        groups.remove(&id.id());
                    }
                }
            }
        }
    }

    /// Deliberately select the predecessor in past(new_vertex), before its vote.
    /// This defines the recursive closure documented in CORRECTNESS.md.
    pub fn is_potential(&self, my_id: ReplicaIdx) -> (bool, Option<VoteOrigin>) {
        #[cfg(test)]
        reference::count_work(|work| work.eligibility += 1);
        let Some(&votes) = self.latest_vote_counts.get(my_id.0) else {
            return (false, None);
        };
        if votes < self.quorum {
            return (false, None);
        }
        let previous = self
            .partial_leaders
            .values()
            .rev()
            .find(|c| c.support.len() >= self.quorum)
            .map(|c| c.vertex.vote_origin().clone());
        (true, previous)
    }

    pub fn latest_frontier(&self) -> Vec<(ReplicaIdx, usize, ReplicaIdx)> {
        self.latest_votes
            .iter()
            .enumerate()
            .filter_map(|(r, latest)| latest.map(|v| (ReplicaIdx(r), v.seq, v.vote)))
            .collect()
    }

    /// The reconstructed delivered baseline survives metadata pruning.
    pub(super) fn latest_vote(&self, origin: ReplicaIdx) -> Option<(usize, ReplicaIdx)> {
        self.latest_votes[origin.0].map(|v| (v.seq, v.vote))
    }
}
