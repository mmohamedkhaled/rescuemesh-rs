//! Student 2's cross-test of student 3's pending store (`peer::pending`, design log D121), from
//! dissemination's side: the summaries that dissemination could not deliver are held here, so the store
//! must keep its promises under the order a busy zone produces (design log D115).
//!
//! One randomized run over many seeds: offers of many versions of many keys for many recipients,
//! replacements that arrive between a `collect` and its `ack`, acknowledgements from an older store
//! (`epoch`) and for sequence numbers never handed out, expiries, and limits small enough that
//! evictions happen all the time. After every step the store must keep these promises, taken from its
//! own documentation:
//!
//! 1. one update per (recipient, key), and it is the newest version kept and not delivered;
//! 2. no collect hands out an update whose TTL has ended;
//! 3. an ack never removes an update offered after the collect it answers, and an ack from another
//!    epoch removes nothing;
//! 4. the limits hold: per recipient (count and bytes) and over all recipients (bytes);
//! 5. every kept update ends in exactly one of delivered, superseded, TTL ended, aged or evicted, or is
//!    still held.

use std::collections::BTreeMap;

use rescuemesh::peer::pending::{Held, Offered, PendingStore, Retention};
use rescuemesh::util::SplitMix64;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Summary {
    incident: u32,
    version: u64,
    expires: u64,
    size: usize,
    severity: u8,
}

impl Held for Summary {
    type Key = u32;
    fn key(&self) -> u32 {
        self.incident
    }
    fn version(&self) -> u64 {
        self.version
    }
    fn expires_ms(&self) -> u64 {
        self.expires
    }
    fn size(&self) -> usize {
        self.size
    }
    fn priority(&self) -> u8 {
        self.severity
    }
}

const EPOCH: u64 = 41;

#[test]
fn the_pending_store_keeps_its_promises_under_a_busy_zones_order() {
    let cfg = Retention { max_per_peer: 6, max_bytes_per_peer: 1_500, max_bytes: 6_000, max_age_ms: 4_000 };
    for seed in 1..=300u64 {
        let mut rng = SplitMix64::new(seed);
        let mut s: PendingStore<Summary> = PendingStore::new(cfg, EPOCH);
        // What each recipient was last handed by a collect: the highest sequence number, per epoch.
        let mut collected: BTreeMap<u64, u64> = BTreeMap::new();
        let mut now = 0u64;
        for step in 0..400 {
            now += rng.below(60);
            let peer = 1 + rng.below(8);
            match rng.below(10) {
                0..=5 => {
                    let u = Summary {
                        incident: rng.below(12) as u32,
                        version: rng.below(6),
                        expires: now + rng.below(3_000),
                        size: 50 + rng.below(400) as usize,
                        severity: 1 + rng.below(5) as u8,
                    };
                    // What is held now, after what expires at this time has gone (as `offer` does first).
                    s.expire(now);
                    let before = s.get(peer, &u.incident).map(|h| h.version);
                    let r = s.offer(peer, u.clone(), now);
                    match before {
                        Some(v) if u.version == v => assert!(r == Offered::Duplicate || r == Offered::Obsolete, "seed {seed} step {step}: {r:?}"),
                        Some(v) if u.version < v => assert!(r == Offered::Stale || r == Offered::Obsolete, "seed {seed} step {step}: {r:?}"),
                        _ => {}
                    }
                    if r.kept() {
                        assert_eq!(s.get(peer, &u.incident), Some(&u), "seed {seed} step {step}: promise 1, the newest is held");
                    }
                }
                6 | 7 => {
                    let got = s.collect(peer, now);
                    for (_, u) in &got {
                        assert!(u.expires > now, "seed {seed} step {step}: promise 2, an expired update was handed out");
                    }
                    if let Some((seq, _)) = got.last() {
                        collected.insert(peer, *seq);
                    }
                }
                8 => {
                    // An ack for what was collected, possibly after newer versions replaced it.
                    if let Some(&upto) = collected.get(&peer) {
                        let after: Vec<Summary> = s.collect(peer, now).into_iter().filter(|(q, _)| *q > upto).map(|(_, u)| u).collect();
                        s.ack(peer, EPOCH, upto);
                        for u in after {
                            assert_eq!(s.get(peer, &u.incident), Some(&u), "seed {seed} step {step}: promise 3, an ack removed a later update");
                        }
                        collected.remove(&peer);
                    }
                }
                _ => {
                    // An ack from an older store, for any number: removes nothing.
                    let before = s.held_for(peer);
                    assert_eq!(s.ack(peer, EPOCH - 1, u64::MAX), 0, "seed {seed} step {step}: promise 3, another epoch");
                    assert_eq!(s.held_for(peer), before);
                }
            }
            // Promise 4: the limits.
            let st = s.stats();
            assert!(st.bytes_now as usize <= cfg.max_bytes, "seed {seed} step {step}: {st:?}");
            for p in s.peers() {
                assert!(s.held_for(p) <= cfg.max_per_peer, "seed {seed} step {step}: peer {p}");
                let bytes: usize = (0..12u32).filter_map(|k| s.get(p, &k)).map(|u| u.size).sum();
                assert!(bytes <= cfg.max_bytes_per_peer, "seed {seed} step {step}: peer {p} holds {bytes} bytes");
            }
            // Promise 5: every kept update is accounted for exactly once.
            assert_eq!(st.held, st.delivered + st.dropped() + st.items_now, "seed {seed} step {step}: {st:?}");
        }
    }
}
