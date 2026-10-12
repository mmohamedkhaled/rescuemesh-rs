//! Worker selection (need N1 in the survey): the cost function, the tie rule,
//! and the two baseline policies.
//!
//! Every function here is deterministic and uses only integers, because the
//! state machine calls the same code to re-check a proposed winner on every replica.

use std::collections::BTreeSet;

use crate::types::{BidEntry, NodeId, Policy, RequestId, Selection, SharedConfig};
use crate::util::mix;

/// One whole unit of cost (1.0) in the fixed-point scale used for bids.
pub const COST_ONE: u32 = 1_000_000;

/// Survey Equation 1: weighted sum of six normalized measurements.
/// `components` are in millionths, `weights` in per-mille.
pub fn cost_micros(weights: &[u32; 6], components: &[u32; 6]) -> u32 {
    let total: u64 = weights.iter().sum::<u32>().max(1) as u64;
    let sum: u64 = weights.iter().zip(components).map(|(w, c)| *w as u64 * (*c).min(COST_ONE) as u64).sum();
    (sum / total) as u32
}

/// Survey Equation 2: bucket the cost, then order by `(bucket, nonce, node)`.
///
/// Bucketing (rather than "equal within a tolerance") keeps the order
/// transitive, so every peer that holds the same bids picks the same winner.
pub fn winner_metric(bids: &[BidEntry], bucket_micros: u32) -> Option<NodeId> {
    let b = bucket_micros.max(1);
    bids.iter().min_by_key(|e| (e.cost / b, e.nonce, e.node)).map(|e| e.node)
}

/// Bully-style baseline: the highest identifier wins.
pub fn winner_static(candidates: &[NodeId]) -> Option<NodeId> {
    candidates.iter().copied().max()
}

/// Uniform baseline: a hash of the request picks the peer, so all peers agree without messages.
pub fn winner_random(candidates: &[NodeId], request: RequestId, attempt: u32) -> Option<NodeId> {
    if candidates.is_empty() {
        return None;
    }
    let h = mix(request.client ^ mix(request.seq) ^ ((attempt as u64) << 48));
    Some(candidates[(h % candidates.len() as u64) as usize])
}

/// Peers allowed to take a request: eligible, and not the worker being replaced.
pub fn candidates(eligible: &BTreeSet<NodeId>, exclude: Option<NodeId>) -> Vec<NodeId> {
    eligible.iter().copied().filter(|n| Some(*n) != exclude).collect()
}

/// Check that `worker` really is the winner under the recorded selection evidence, and that the
/// evidence was produced under the configuration in force: the same policy and, for bids, the same
/// configuration version and bucket width. A decision made just before a configuration change is
/// refused and made again, so every peer switches at the same log position.
pub fn validate(selection: &Selection, worker: NodeId, eligible: &BTreeSet<NodeId>, exclude: Option<NodeId>, request: RequestId, attempt: u32, cfg: &SharedConfig) -> bool {
    let cands = candidates(eligible, exclude);
    match selection {
        Selection::Metric { bids, bucket_micros, config_version, .. } => {
            if cfg.policy != Policy::Metric || *config_version != cfg.version || *bucket_micros != cfg.bucket_micros {
                return false;
            }
            if bids.is_empty() {
                return false;
            }
            let mut seen = BTreeSet::new();
            for b in bids {
                // Each bid must come from a distinct peer that may take the work.
                if !seen.insert(b.node) || !cands.contains(&b.node) || b.cost > COST_ONE {
                    return false;
                }
            }
            winner_metric(bids, *bucket_micros) == Some(worker)
        }
        Selection::StaticId => cfg.policy == Policy::StaticId && winner_static(&cands) == Some(worker),
        Selection::Random => cfg.policy == Policy::Random && winner_random(&cands, request, attempt) == Some(worker),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bid(node: NodeId, cost: u32, nonce: u64) -> BidEntry {
        BidEntry { node, cost, sample_version: 0, nonce }
    }

    #[test]
    fn cost_is_a_weighted_average() {
        let w = [500, 500, 0, 0, 0, 0];
        assert_eq!(cost_micros(&w, &[1_000_000, 0, 9, 9, 9, 9]), 500_000);
        assert_eq!(cost_micros(&w, &[0, 0, 0, 0, 0, 0]), 0);
        // Components above 1.0 are clamped, so the cost stays in [0, 1].
        assert_eq!(cost_micros(&[1000, 0, 0, 0, 0, 0], &[5_000_000, 0, 0, 0, 0, 0]), COST_ONE);
    }

    #[test]
    fn lowest_bucket_wins_and_nonce_breaks_ties() {
        // 0.10 and 0.14 share bucket [0.10, 0.15); 0.18 does not.
        let bids = vec![bid(1, 100_000, 9), bid(2, 140_000, 3), bid(3, 180_000, 1)];
        assert_eq!(winner_metric(&bids, 50_000), Some(2), "same bucket: lower nonce wins");
        assert_eq!(winner_metric(&bids, 1), Some(1), "tiny buckets: lowest cost wins");
    }

    #[test]
    fn winner_does_not_depend_on_bid_order() {
        let mut bids = vec![bid(1, 100_000, 5), bid(2, 140_000, 5), bid(3, 120_000, 5)];
        let w = winner_metric(&bids, 50_000);
        bids.reverse();
        assert_eq!(winner_metric(&bids, 50_000), w);
        assert_eq!(w, Some(1), "equal bucket and nonce: lowest node id wins");
    }

    #[test]
    fn validate_rejects_bad_evidence() {
        let eligible: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        let rid = RequestId { client: 1, seq: 1 };
        let cfg = SharedConfig::default();
        let sel = |bids| Selection::Metric { bids, missing: vec![], bucket_micros: cfg.bucket_micros, config_version: cfg.version };
        assert!(validate(&sel(vec![bid(1, 10, 1), bid(2, 900_000, 1)]), 1, &eligible, None, rid, 1, &cfg));
        assert!(!validate(&sel(vec![bid(1, 10, 1), bid(2, 900_000, 1)]), 2, &eligible, None, rid, 1, &cfg), "not the winner");
        assert!(!validate(&sel(vec![bid(3, 10, 1)]), 3, &eligible, None, rid, 1, &cfg), "ineligible bidder");
        assert!(!validate(&sel(vec![bid(1, 10, 1), bid(1, 5, 2)]), 1, &eligible, None, rid, 1, &cfg), "duplicate bidder");
        assert!(!validate(&sel(vec![]), 1, &eligible, None, rid, 1, &cfg), "no bids");
        assert!(!validate(&sel(vec![bid(1, 10, 1)]), 1, &eligible, Some(1), rid, 2, &cfg), "replaced worker cannot win");
        let fixed = SharedConfig { policy: Policy::StaticId, ..SharedConfig::default() };
        assert!(validate(&Selection::StaticId, 2, &eligible, None, rid, 1, &fixed));
        assert!(validate(&Selection::StaticId, 1, &eligible, Some(2), rid, 2, &fixed));
    }

    #[test]
    fn evidence_from_another_configuration_is_rejected() {
        let eligible: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        let rid = RequestId { client: 1, seq: 1 };
        let cfg = SharedConfig::default();
        let bids = vec![bid(1, 10, 1), bid(2, 900_000, 1)];
        let sel = |bucket_micros, config_version| Selection::Metric { bids: bids.clone(), missing: vec![], bucket_micros, config_version };
        assert!(validate(&sel(cfg.bucket_micros, cfg.version), 1, &eligible, None, rid, 1, &cfg));
        assert!(!validate(&sel(cfg.bucket_micros, cfg.version + 1), 1, &eligible, None, rid, 1, &cfg), "bids made under another configuration version");
        assert!(!validate(&sel(cfg.bucket_micros * 2, cfg.version), 1, &eligible, None, rid, 1, &cfg), "a bucket width the cluster does not use");
        // The kind of evidence must be the kind the policy in force asks for.
        assert!(!validate(&Selection::StaticId, 2, &eligible, None, rid, 1, &cfg), "a static choice under the metric policy");
        let fixed = SharedConfig { policy: Policy::StaticId, ..SharedConfig::default() };
        assert!(!validate(&sel(fixed.bucket_micros, fixed.version), 1, &eligible, None, rid, 1, &fixed), "bids under the static policy");
        assert!(!validate(&Selection::Random, winner_random(&[1, 2], rid, 1).unwrap(), &eligible, None, rid, 1, &fixed), "a random choice under the static policy");
    }

    #[test]
    fn random_policy_is_roughly_uniform() {
        let c = [1u8, 2, 3];
        let mut n = [0u32; 4];
        for seq in 0..30_000 {
            n[winner_random(&c, RequestId { client: 42, seq }, 1).unwrap() as usize] += 1;
        }
        for k in 1..=3 {
            assert!((9_000..11_000).contains(&n[k]), "node {k} got {}", n[k]);
        }
    }
}
