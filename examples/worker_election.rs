//! Worker election without a cluster: how a bid's cost is computed, how the winner is chosen,
//! and how every replica re-checks a proposed winner. These are the same functions the nodes call.
//!
//!   cargo run --release --example worker_election

use std::collections::BTreeSet;

use rescuemesh::select::{candidates, cost_micros, validate, winner_metric, winner_random, winner_static};
use rescuemesh::types::*;

fn main() {
    let cfg = SharedConfig::default();
    println!("Cost weights (per mille): queue, CPU, delay, service time, I/O, reliability = {:?}", cfg.weights);
    println!("Each measurement is normalized to 0..1 against a shared limit; the cost is their weighted mean.\n");

    // Three peers with different load. Components are in millionths, in the order of the weights.
    let peers: [(NodeId, &str, [u32; 6]); 3] = [
        (1, "idle", [0, 50_000, 10_000, 30_000, 100_000, 0]),
        (2, "one job queued", [62_500, 400_000, 10_000, 40_000, 100_000, 0]),
        (3, "slow plans, long queue", [500_000, 300_000, 10_000, 900_000, 100_000, 0]),
    ];
    let mut bids = Vec::new();
    for (node, what, comps) in peers {
        let cost = cost_micros(&cfg.weights, &comps);
        println!("node {node} ({what}): cost {:.3}, bucket {}", cost as f64 / 1e6, cost / cfg.bucket_micros);
        // The nonce is random in a real bid; fixed here so the output is the same every time.
        bids.push(BidEntry { node, cost, sample_version: 1, nonce: [7, 3, 9][node as usize - 1] });
    }
    println!("\nMetric bidding: lowest (bucket, nonce, node) wins -> node {:?}", winner_metric(&bids, cfg.bucket_micros).unwrap());

    // Two peers in the same bucket: the nonce decides, so equal peers share the work.
    let tie = vec![BidEntry { node: 1, cost: 20_000, sample_version: 1, nonce: 8 }, BidEntry { node: 2, cost: 40_000, sample_version: 1, nonce: 5 }];
    println!(
        "Costs 0.020 and 0.040 share a bucket of width {:.2}: the lower nonce wins -> node {:?}",
        cfg.bucket_micros as f64 / 1e6,
        winner_metric(&tie, cfg.bucket_micros).unwrap()
    );

    // The baselines use only replicated state, so they need no messages.
    let eligible: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
    let all = candidates(&eligible, None);
    println!("\nStatic-ID baseline: the highest eligible ID -> node {:?}", winner_static(&all).unwrap());
    let picks: Vec<NodeId> = (0..12).map(|seq| winner_random(&all, RequestId { client: 5, seq }, 1).unwrap()).collect();
    println!("Random baseline: a hash of the request picks the peer -> {picks:?}");

    // When node 3 goes silent and is marked ineligible, its work is offered again as attempt 2.
    let without_3: BTreeSet<NodeId> = [1, 2].into_iter().collect();
    println!("\nReplacing node 3 (attempt 2, node 3 excluded): static picks node {:?}", winner_static(&candidates(&without_3, Some(3))).unwrap());

    // Every replica re-checks the evidence attached to an assignment before applying it.
    let rid = RequestId { client: 5, seq: 1 };
    let evidence = Selection::Metric { bids: bids.clone(), missing: vec![], bucket_micros: cfg.bucket_micros, config_version: cfg.version };
    println!("\nThe state machine re-checks the evidence when it applies an assignment:");
    println!("  'node 1 won' with these bids:            accepted = {}", validate(&evidence, 1, &eligible, None, rid, 1, &cfg));
    println!("  'node 3 won' with the same bids:          accepted = {}", validate(&evidence, 3, &eligible, None, rid, 1, &cfg));
    println!("  'node 1 won' after node 1 became ineligible: accepted = {}", validate(&evidence, 1, &[2, 3].into_iter().collect(), None, rid, 1, &cfg));
}
