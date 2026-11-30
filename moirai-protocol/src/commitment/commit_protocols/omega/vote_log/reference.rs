use super::*;

/// The original scanning implementation, independent of the indexes and caches.
#[derive(Default)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub(in crate::commitment::commit_protocols::omega) struct ScanningVoteLog {
    pub(super) causal_votes: BTreeMap<ReplicaIdx, BTreeMap<usize, ReplicaIdx>>,
    pub(super) partial_leaders: BTreeMap<VersionedVote, BTreeMap<ReplicaIdx, bool>>,
    last_committed: Option<VersionedVote>,
}

impl ScanningVoteLog {
    #[cfg(feature = "test_utils")]
    pub fn is_empty(&self) -> bool {
        self.causal_votes.values().all(BTreeMap::is_empty)
            && self.partial_leaders.is_empty()
            && self.last_committed.is_none()
    }

    pub fn insert(&mut self, vertex: VersionedVote) {
        let origin = vertex.origin_idx();
        let trace = self.causal_votes.entry(origin).or_default();
        assert_eq!(
            trace.last_key_value().map_or(0, |(s, _)| *s) + 1,
            vertex.origin_seq()
        );
        trace.insert(vertex.origin_seq(), vertex.vote());
        for (candidate, state) in &mut self.partial_leaders {
            count_work(|work| work.updates += 1);
            if state.get(&origin) != Some(&false) {
                continue;
            }
            if vertex.vote() != candidate.origin_idx() {
                state.remove(&origin);
            } else if vertex.version().seq_by_idx(candidate.origin_idx()) >= candidate.origin_seq()
            {
                state.insert(origin, true);
            }
        }
        if vertex.is_partial() && self.after_committed(&vertex) {
            let state = self.get_partial_state(&vertex);
            self.partial_leaders.insert(vertex, state);
        }
    }

    fn after_committed(&self, vertex: &VersionedVote) -> bool {
        self.last_committed.as_ref().is_none_or(|last| {
            vertex.vote_origin() != last.vote_origin()
                && last
                    .version()
                    .iter()
                    .all(|(r, seq)| vertex.version().seq_by_idx(r) >= seq)
        })
    }

    pub(super) fn get_partial_state(&self, vertex: &VersionedVote) -> BTreeMap<ReplicaIdx, bool> {
        self.causal_votes
            .iter()
            .filter_map(|(&r, trace)| {
                let base = if r == vertex.origin_idx() {
                    vertex.origin_seq() - 1
                } else {
                    vertex.version().seq_by_idx(r)
                };
                if base == 0 {
                    return None;
                }
                assert!(
                    trace.contains_key(&base),
                    "Missing candidate predecessor vote"
                );
                trace
                    .range(base..)
                    .all(|(_, vote)| {
                        count_work(|work| work.suffix += 1);
                        *vote == vertex.origin_idx()
                    })
                    .then_some((r, false))
            })
            .collect()
    }

    pub fn is_potential(&self, origin: ReplicaIdx, members: usize) -> (bool, Option<VoteOrigin>) {
        let eligible = (0..members)
            .filter(|&r| {
                count_work(|work| work.eligibility += 1);
                self.causal_votes
                    .get(&ReplicaIdx(r))
                    .and_then(|trace| trace.last_key_value())
                    .is_some_and(|(_, vote)| *vote == origin)
            })
            .count()
            > members / 2;
        if !eligible {
            return (false, None);
        }
        let previous = self
            .partial_leaders
            .iter()
            .rev()
            .find(|(_, state)| {
                (0..members)
                    .filter(|&r| state.contains_key(&ReplicaIdx(r)))
                    .count()
                    > members / 2
            })
            .map(|(v, _)| v.vote_origin().clone());
        (true, previous)
    }

    pub fn ready_to_commit(&self, members: usize) -> Vec<&Version> {
        let Some((mut anchor, _)) = self.partial_leaders.iter().rev().find(|(v, state)| {
            count_work(|work| work.readiness += 1);
            self.after_committed(v)
                && (0..members)
                    .filter(|&r| state.get(&ReplicaIdx(r)) == Some(&true))
                    .count()
                    > members / 2
        }) else {
            return Vec::new();
        };
        let mut ready = BTreeSet::from([anchor]);
        while let Some(id) = anchor.last_partial() {
            if self
                .last_committed
                .as_ref()
                .is_some_and(|last| id.seq() <= last.version().seq_by_idx(id.id()))
            {
                break;
            }
            let previous = self
                .get_partial_by_vote_origin(id)
                .expect("Missing predecessor checkpoint");
            assert!(ready.insert(previous), "Cycle in checkpoint chain");
            anchor = previous;
        }
        ready.into_iter().map(VersionedVote::version).collect()
    }

    pub(super) fn get_partial_by_vote_origin(&self, id: &VoteOrigin) -> Option<&VersionedVote> {
        self.partial_leaders.keys().find(|vertex| {
            count_work(|work| work.lookup += 1);
            vertex.vote_origin() == id
        })
    }

    pub fn set_committed(&mut self, version: &Version) {
        let vertex = self
            .get_partial_by_vote_origin(&VoteOrigin::from(version))
            .unwrap();
        assert!(self.after_committed(vertex));
        self.last_committed = Some(vertex.clone());
    }

    pub fn prune(&mut self, frontier: &CausalFrontier) {
        for (&r, trace) in &mut self.causal_votes {
            trace.retain(|&seq, _| seq > frontier.seq_by_idx(r));
        }
        self.partial_leaders
            .retain(|v, _| v.origin_seq() > frontier.seq_by_idx(v.origin_idx()));
    }
}

impl VoteLog {
    /// Check caches against authoritative vote history and the old support maps.
    pub(in crate::commitment::commit_protocols::omega) fn assert_matches(
        &self,
        old: &ScanningVoteLog,
    ) {
        assert_eq!(self.causal_votes, old.causal_votes);
        assert_eq!(self.last_committed, old.last_committed);
        assert_eq!(self.partial_leaders.len(), old.partial_leaders.len());
        assert_eq!(self.candidate_keys.len(), old.partial_leaders.len());
        let mut waiting:
            Vec<BTreeMap<ReplicaIdx, BTreeMap<usize, VoteOrder>>> =
            vec![BTreeMap::new(); self.waiting.len()];
        for (vertex, state) in &old.partial_leaders {
            let key = self.candidate_keys[vertex.vote_origin()];
            let candidate = &self.partial_leaders[&key];
            assert_eq!(key, vertex.order_key());
            assert_eq!(
                candidate.vertex.version().origin_idx(),
                vertex.version().origin_idx()
            );
            assert!(
                candidate
                    .vertex
                    .version()
                    .iter()
                    .eq(vertex.version().iter())
            );
            assert_eq!(candidate.vertex.last_partial(), vertex.last_partial());
            assert_eq!(candidate.vertex.vote(), vertex.vote());
            assert_eq!(&candidate.support, state);
            assert_eq!(
                candidate.confirmed,
                state.values().filter(|&&ready| ready).count()
            );
            for (origin, &confirmed) in state {
                if !confirmed {
                    waiting[origin.0]
                        .entry(vertex.origin_idx())
                        .or_default()
                        .insert(vertex.origin_seq(), key);
                }
            }
        }
        assert_eq!(self.waiting, waiting);

        let members = self.latest_vote_counts.len();
        let mut votes = vec![0; members];
        for r in 0..members {
            let origin = ReplicaIdx(r);
            let latest = old
                .causal_votes
                .get(&origin)
                .and_then(BTreeMap::last_key_value);
            assert_eq!(
                self.latest_vote(origin),
                latest.map(|(&seq, &vote)| (seq, vote))
            );
            if let Some((_, vote)) = latest {
                votes[vote.0] += 1;
            }
            assert_eq!(self.is_potential(origin), old.is_potential(origin, members));
        }
        assert_eq!(self.latest_vote_counts, votes);
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Work {
    pub updates: usize,
    pub readiness: usize,
    pub lookup: usize,
    pub suffix: usize,
    pub eligibility: usize,
}

thread_local! {
    static WORK: std::cell::Cell<Option<Work>> = const { std::cell::Cell::new(None) };
}

pub(super) fn count_work(update: impl FnOnce(&mut Work)) {
    WORK.with(|work| {
        if let Some(mut counts) = work.get() {
            update(&mut counts);
            work.set(Some(counts));
        }
    });
}

pub(super) fn measure_work(run: impl FnOnce()) -> Work {
    WORK.set(Some(Work::default()));
    run();
    WORK.take().unwrap()
}
