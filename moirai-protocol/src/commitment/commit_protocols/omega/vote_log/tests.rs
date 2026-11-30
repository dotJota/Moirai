use super::{reference::*, *};
use crate::{broadcast::internalizer::Interner, replica::ReplicaId};

fn clock() -> Version {
    let mut interner = Interner::new();
    for name in ["A", "B", "C"] {
        interner.intern(&ReplicaId::from(name));
    }
    Version::new(ReplicaIdx(0), interner.resolver().clone())
}

fn event(
    clock: &Version,
    origin: usize,
    sequences: [usize; 3],
    vote: usize,
    candidate: bool,
    reference: Option<usize>,
) -> VersionedVote {
    let mut version = Version::new(ReplicaIdx(origin), clock.resolver().clone());
    for (r, seq) in sequences.into_iter().enumerate() {
        version.set_by_idx(ReplicaIdx(r), seq);
    }
    VersionedVote::new(
        ReplicaIdx(vote),
        version,
        candidate,
        reference.map(|seq| VoteOrigin::new(ReplicaIdx(origin), seq)),
        origin,
    )
}

#[test]
fn sticky_readiness_collects_shared_chains_in_both_causal_orders() {
    let clock = clock();
    let history = [
        event(&clock, 0, [1, 0, 0], 0, false, None),
        event(&clock, 1, [0, 1, 0], 0, false, None),
        event(&clock, 2, [0, 0, 1], 0, false, None),
        event(&clock, 0, [2, 1, 1], 0, true, None),
        event(&clock, 0, [3, 1, 1], 0, true, Some(2)),
        event(&clock, 0, [4, 1, 1], 0, true, Some(3)),
        event(&clock, 0, [5, 1, 1], 0, true, Some(4)),
        event(&clock, 1, [4, 2, 1], 0, false, None),
        event(&clock, 1, [4, 3, 1], 0, false, None),
        event(&clock, 2, [4, 1, 2], 0, false, None),
        event(&clock, 2, [4, 1, 3], 1, false, None),
    ];
    for delivery_order in [[0, 1, 2, 3, 4, 5, 6, 7, 8], [2, 1, 0, 3, 4, 5, 7, 6, 8]] {
        let mut log = VoteLog::new(3);
        let mut old = ScanningVoteLog::default();
        for i in delivery_order {
            let vertex = history[i].clone();
            old.insert(vertex.clone());
            log.insert(vertex.clone());
            if vertex.is_partial() {
                assert_eq!(log.partial_leaders[&vertex.order_key()].confirmed, 0);
            }
            log.assert_matches(&old);
            if i <= 5 {
                assert!(old.ready_to_commit(3).is_empty());
                assert!(log.ready_to_commit().is_empty());
            }
        }
        assert!(log.has_new_leader);
        assert_eq!(log.get_leaders().len(), 3);
        let batch: Vec<_> = log.ready_to_commit().into_iter().cloned().collect();
        assert_eq!(batch.iter().collect::<Vec<_>>(), old.ready_to_commit(3));
        assert_eq!(
            batch.iter().map(Version::origin_seq).collect::<Vec<_>>(),
            [2, 3, 4]
        );
        assert!(!log.has_new_leader);
        for checkpoint in &batch {
            let cut = log.get_causal_frontier(checkpoint);
            log.prune(&cut);
            old.prune(&cut);
            log.set_committed(checkpoint);
            old.set_committed(checkpoint);
            log.assert_matches(&old);
        }
        // The last cut removes A2, including its pending C support. C2 can
        // close support for the two remaining leaders without notifying again.
        assert!(log.candidate_support(&history[3]).is_none());
        for vertex in &history[9..] {
            log.insert(vertex.clone());
            old.insert(vertex.clone());
            log.assert_matches(&old);
            assert!(!log.has_new_leader);
            assert!(log.ready_to_commit().is_empty());
            assert!(old.ready_to_commit(3).is_empty());
        }
        // C3 disqualifies the still-open C support for A5, which C2 did not see.
        let candidate = &history[6];

        assert!(
            !log.waiting[2]
                .get(&candidate.origin_idx())
                .is_some_and(|pending| {
                    pending.contains_key(&candidate.origin_seq())
                })
        );
    }
}

#[test]
fn suffix_runs_match_history_through_vote_changes_and_pruning() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let clock = clock();
    let mut log = VoteLog::new(3);
    let mut old = ScanningVoteLog::default();
    let mut pruned_through = 0;
    // B's vote switches A -> B -> A, then stays in the final A run.
    for (i, target) in [0, 0, 0, 1, 1, 0, 0, 0, 0].into_iter().enumerate() {
        let seq = i + 1;
        let vertex = event(&clock, 1, [0, seq, 0], target, false, None);
        log.insert(vertex.clone());
        old.insert(vertex);
        if let Some(cut) = match seq {
            3 => Some(1),
            7 => Some(5),
            9 => Some(7),
            _ => None,
        } {
            pruned_through = cut;
            let mut frontier = CausalFrontier::from(&clock);
            frontier.set_by_idx(ReplicaIdx(1), cut);
            log.prune(&frontier);
            old.prune(&frontier);
        }
        log.assert_matches(&old);
        for base in std::iter::once(0).chain(pruned_through + 1..=seq) {
            let query = event(&clock, 0, [1, base, 0], 0, true, None);
            assert_eq!(log.get_partial_state(&query), old.get_partial_state(&query));
        }
        if seq == 6 {
            let before_run = event(&clock, 0, [1, 2, 0], 0, true, None);
            let at_run = event(&clock, 0, [1, 6, 0], 0, true, None);
            assert!(log.get_partial_state(&before_run).is_empty());
            assert_eq!(
                log.get_partial_state(&at_run).get(&ReplicaIdx(1)),
                Some(&false)
            );
        }
    }
    for absent in [pruned_through, 10] {
        let query = event(&clock, 0, [1, absent, 0], 0, true, None);
        assert!(catch_unwind(AssertUnwindSafe(|| log.get_partial_state(&query))).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| old.get_partial_state(&query))).is_err());
    }

    // Even a metadata cut that removes all retained events leaves the
    // delivered vote and sequence available for compact decoding.
    let mut frontier = CausalFrontier::from(&clock);
    frontier.set_by_idx(ReplicaIdx(1), 9);
    log.prune(&frontier);
    assert!(log.causal_votes[&ReplicaIdx(1)].is_empty());
    assert_eq!(log.latest_vote(ReplicaIdx(1)), Some((9, ReplicaIdx(0))));
    assert_eq!(log.latest_vote_counts, [1, 0, 0]);
    let absent = event(&clock, 0, [1, 9, 0], 0, true, None);
    assert!(catch_unwind(AssertUnwindSafe(|| log.get_partial_state(&absent))).is_err());
}

#[test]
fn operation_counts_for_retained_candidates() {
    let clock = clock();
    for retained in [8, 256] {
        let mut log = VoteLog::new(3);
        let mut old = ScanningVoteLog::default();
        let setup = std::iter::once(event(&clock, 0, [1, 0, 0], 0, false, None))
            .chain((1..=retained + 1).map(|seq| event(&clock, 1, [0, seq, 0], 0, false, None)))
            .chain((2..=retained + 1).map(|seq| {
                event(
                    &clock,
                    0,
                    [seq, 1, 0],
                    0,
                    true,
                    (seq > 2).then_some(seq - 1),
                )
            }));
        for vertex in setup {
            log.insert(vertex.clone());
            old.insert(vertex);
        }
        let unrelated = event(&clock, 2, [0, 0, 1], 0, false, None);
        let last_id = VoteOrigin::new(ReplicaIdx(0), retained + 1);
        let next = event(&clock, 0, [retained + 2, 1, 0], 0, true, Some(retained + 1));
        let scanned = measure_work(|| {
            old.insert(unrelated.clone());
            assert!(old.ready_to_commit(3).is_empty());
            assert!(old.get_partial_by_vote_origin(&last_id).is_some());
            assert!(old.is_potential(ReplicaIdx(0), 3).0);
        });
        let indexed = measure_work(|| {
            log.insert(unrelated);
            assert!(log.ready_to_commit().is_empty());
            assert!(
                VoteLog::get_partial_by_vote_origin(
                    &log.partial_leaders,
                    &log.candidate_keys,
                    &last_id
                )
                .is_some()
            );
            assert!(log.is_potential(ReplicaIdx(0)).0);
        });
        assert_eq!((scanned.updates, indexed.updates), (retained, 0));
        assert_eq!((scanned.readiness, indexed.readiness), (retained, 0));
        assert_eq!((scanned.lookup, indexed.lookup), (retained, 1));
        assert_eq!((scanned.eligibility, indexed.eligibility), (3, 1));

        #[cfg(feature = "test_utils")]
        {
            use deepsize::DeepSizeOf;

            use crate::commitment::wire_id::StableReplicaId;
            // Include the original OmegaCommit vectors moved/replaced by VoteLog.
            let members = vec![ReplicaIdx(0), ReplicaIdx(1), ReplicaIdx(2)];
            let delivered = vec![Some((1_usize, StableReplicaId(0))); 3];
            let original = old.deep_size_of() + members.deep_size_of() + delivered.deep_size_of();
            eprintln!(
                "{retained} candidates: estimated metadata bytes {original} -> {}",
                log.deep_size_of()
            );
            assert!(log.deep_size_of() > original);
        }

        let suffix_scan = measure_work(|| old.insert(next.clone())).suffix;
        let suffix_checks = measure_work(|| log.insert(next)).suffix;
        assert_eq!((suffix_scan, suffix_checks), (retained + 3, 2));
        // Every candidate still awaits B, and this B delivery sees none of them.
        let awaited = event(&clock, 1, [0, retained + 2, 0], 0, false, None);
        let dense_scan = measure_work(|| old.insert(awaited.clone())).updates;
        let dense_index = measure_work(|| log.insert(awaited)).updates;
        assert_eq!((dense_scan, dense_index), (retained + 1, 0));
        log.assert_matches(&old);
        eprintln!(
            "{retained} candidates: scanning {scanned:?}, indexed {indexed:?}; suffix votes {suffix_scan}, run checks {suffix_checks}; all waiting {dense_scan} -> {dense_index} visits"
        );
    }
}
