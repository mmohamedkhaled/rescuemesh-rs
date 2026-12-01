//! The dissemination sweep (student 2, design log D114): the split list (the design) against random
//! push (the comparison), over fanout, hop limit, zone size and loss, on the fake network (`SimLinks`,
//! virtual time). For each point and seed one summary is disseminated from its reporter to every other
//! listener of one zone, and the run measures:
//!
//! - **delivery ratio**: listeners that took the summary in, of all listeners (none crashed here);
//! - **duplicate rate**: further copies of an ID received, per first copy;
//! - **envelopes per listener**: every envelope the cores asked the link to send (first sends, forwards,
//!   passes, repairs, acknowledgements), divided by the number of listeners; the link's own resends are
//!   reported apart (wire frames per listener);
//! - **delivery time** p50 / p99 (ms of virtual time from the reporter's send) and the deepest hop;
//! - **busiest sender**: the most summaries one peer sent (first sends, forwards, passes, repairs), the
//!   highest over the seeds: a low hop limit keeps the total but piles the sending onto the last forwarders.
//!
//!   cargo run --release --example gossip_sweep -- [out.csv] [seeds]
//!
//! Writes `docs/gossip-measurements/sweep.csv` by default, one row per point (means over the seeds).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use rescuemesh::peer::gossip::{GossipConfig, GossipCore, Mode};
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::msg::{Member, MsgIds, PeerId};
use rescuemesh::peer::sim::{SimFaults, SimLinks};
use rescuemesh::peer::{LinkEvent, PeerLink};
use rescuemesh::types::{Category, Incident, IncidentChange, IncidentSpec, IncidentStatus, RequestId};

const ORIGIN: PeerId = 1_000_000;

struct Run {
    delivered: u64,
    duplicates: u64,
    envelopes: u64,
    acks: u64,
    repairs: u64,
    wire: u64,
    lat: Vec<u64>,
    max_hops: u8,
    busiest: u64,
}

fn addr(p: PeerId) -> String {
    format!("10.0.{}.{}:7400", (p / 250) % 250, p % 250)
}

fn one(seed: u64, n: u64, cfg: GossipConfig, loss_permille: u32) -> Run {
    let faults = SimFaults { loss_permille, dup_permille: 0, delay_ms: (1, 5) };
    let mut link = SimLinks::with(seed, faults, LinkTimers::default());
    let mut cores: BTreeMap<PeerId, (GossipCore, MsgIds)> = BTreeMap::new();
    let mut listeners: Vec<Member> = Vec::new();
    for p in (1..=n).chain([ORIGIN]) {
        link.add_peer(p, &addr(p));
        cores.insert(p, (GossipCore::new(p, &addr(p), cfg), MsgIds::new(p, 1)));
        if p != ORIGIN {
            listeners.push((p, addr(p)));
        }
    }
    link.poll(0);
    let id = RequestId { client: ORIGIN, seq: seed };
    let spec = IncidentSpec { reporter: ORIGIN, category: Category::Flooding, zone: 1, severity: 3, created_ms: 0, ttl_ms: 600_000 };
    let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Open }, changed_at: 1, outcome: None };
    {
        let (core, ids) = cores.get_mut(&ORIGIN).unwrap();
        for o in core.publish(&change, &listeners, ids, 0) {
            link.send(o);
        }
    }
    let mut got: BTreeSet<PeerId> = BTreeSet::new();
    let mut t = 0;
    while t <= 30_000 {
        let mut out = Vec::new();
        for ev in link.poll(t) {
            match ev {
                LinkEvent::Received(env) => {
                    let (core, ids) = cores.get_mut(&env.to).unwrap();
                    let h = core.on_received(&env, &listeners, ids, t);
                    if h.summary.is_some() {
                        got.insert(env.to);
                    }
                    out.extend(h.out);
                }
                LinkEvent::GaveUp(env) => out.extend(cores.get_mut(&env.from).unwrap().0.on_gave_up(env).out),
                LinkEvent::Delivered { .. } => {}
            }
        }
        for (core, ids) in cores.values_mut() {
            out.extend(core.tick(ids, t));
        }
        for o in out {
            link.send(o);
        }
        t += 5;
    }
    let (mut delivered, mut duplicates, mut envelopes, mut acks, mut repairs) = (0, 0, 0, 0, 0);
    let (mut lat, mut max_hops, mut busiest) = (Vec::new(), 0u8, 0u64);
    for (c, _) in cores.values_mut() {
        let s = c.stats();
        delivered += s.delivered;
        duplicates += s.duplicates;
        envelopes += s.envelopes();
        acks += s.acks_sent;
        repairs += s.repairs;
        busiest = busiest.max(s.first_sends + s.forwards + s.passes + s.repairs);
        let (l, h) = c.take_samples();
        lat.extend(l);
        max_hops = max_hops.max(h.into_iter().max().unwrap_or(0));
    }
    let _ = delivered;
    let c = link.counters();
    Run { delivered: got.len() as u64, duplicates, envelopes, acks, repairs, wire: c.delivers_sent + c.acks_sent, lat, max_hops, busiest }
}

fn pct(v: &mut [u64], q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort();
    v[((v.len() - 1) as f64 * q).round() as usize] as f64
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let out = args.first().cloned().unwrap_or_else(|| "docs/gossip-measurements/sweep.csv".into());
    let seeds: u64 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(5);
    if let Some(dir) = std::path::Path::new(&out).parent() {
        std::fs::create_dir_all(dir).expect("output folder");
    }
    let mut f = std::fs::File::create(&out).expect("create csv");
    writeln!(f, "mode,zone,fanout,hop_limit,loss_permille,seeds,delivery_ratio,duplicate_rate,envelopes_per_listener,acks_per_listener,repairs,wire_frames_per_listener,p50_ms,p99_ms,max_hops,busiest_sender").unwrap();
    for mode in [Mode::SplitList, Mode::RandomPush] {
        for n in [100u64, 1_000] {
            for fanout in [2usize, 3, 4, 8] {
                for hop_limit in [2u8, 3, 4, 6] {
                    for loss in [0u32, 50] {
                        let cfg = GossipConfig { fanout, hop_limit, mode, ..GossipConfig::default() };
                        let (mut got, mut dup, mut env, mut acks, mut rep, mut wire, mut hops, mut busiest) = (0, 0, 0, 0, 0, 0, 0u8, 0u64);
                        let mut lat = Vec::new();
                        for seed in 1..=seeds {
                            let r = one(seed * 7_919 + n, n, cfg, loss);
                            got += r.delivered;
                            dup += r.duplicates;
                            env += r.envelopes;
                            acks += r.acks;
                            rep += r.repairs;
                            wire += r.wire;
                            hops = hops.max(r.max_hops);
                            busiest = busiest.max(r.busiest);
                            lat.extend(r.lat);
                        }
                        let listeners = (n * seeds) as f64;
                        writeln!(
                            f,
                            "{},{},{},{},{},{},{:.4},{:.4},{:.3},{:.3},{},{:.3},{:.0},{:.0},{},{}",
                            mode.as_str(),
                            n,
                            fanout,
                            hop_limit,
                            loss,
                            seeds,
                            got as f64 / listeners,
                            dup as f64 / got.max(1) as f64,
                            env as f64 / listeners,
                            acks as f64 / listeners,
                            rep,
                            wire as f64 / listeners,
                            pct(&mut lat, 0.5),
                            pct(&mut lat, 0.99),
                            hops,
                            busiest
                        )
                        .unwrap();
                    }
                }
            }
        }
    }
    println!("wrote {out}");
}
