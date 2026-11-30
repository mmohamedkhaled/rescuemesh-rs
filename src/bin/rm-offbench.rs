//! measurements of offline clients (design log d126): how long reconciliation takes against how
//! long the peers were offline, and how many held updates were kept, delivered and dropped.
//!
//! each run: `--peers` peers in `--zones` zones go offline together for one of the `--offline-ms`
//! times. while they are away the cloud gets `--rate` incidents a second in their zones (one in ten
//! with a ttl shorter than the time away, so it is obsolete by the time they return), a holder keeps
//! a summary of each incident for each offline peer of its zone (and the newer version when the
//! incident changes), and each peer logs one report, one ack and one claim. then they all reconnect
//! at once. one run is one sample: means and 95% intervals are across runs, never across the peers
//! of one run (they share a holder and a cloud, so they are not independent).
//!
//! `--local` starts three nodes in this process (directory mode, durable logs); otherwise the three
//! nodes at `--nodes` must be running in directory mode.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rescuemesh::client::{dir_query_at, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClientId, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::offline::{reconnect, AcceptAll, AllNew, FileStore, HostRegistrar, KeepOutbox, OfflineClient, PeerUpdate, ReconnectConfig, ReconnectReport, UpdateKind, Wiring};
use rescuemesh::peer::pending::net::HoldServer;
use rescuemesh::peer::pending::{PendingStats, Retention};
use rescuemesh::stats::{ci95, summarize};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args, SplitMix64};

/// request ids must never repeat (the cloud drops a repeated one), so each kind of client gets its
/// own range in the high bits.
const REPORTER: u64 = 1 << 40;
const READER: u64 = 2 << 40;
const PEER_REPORTS: u64 = 3 << 40;
const PEER_READS: u64 = 4 << 40;
const PROBE: u64 = 5 << 40;

const USAGE: &str = "\
rm-offbench [--nodes a:p,b:p,c:p | --local] [options]

  --offline-ms 1000,5000,10000,20000,40000   the time offline (one sweep point each)
  --runs R          runs per point (default 5)
  --peers P         peers offline together in a run (default 20)
  --zones Z         zones the peers are spread over (default 4)
  --rate N          incidents a second while they are away (default 10)
  --per-peer N      retention: updates held per peer (default 256)
  --max-age-ms MS   retention: age limit (default 120000)
  --listen ADDR     address of the simulated peers and the holder (default 127.0.0.1:0)
  --heartbeat-ms MS directory heartbeat of the simulated clients (default 2000; --local also sets
                    the nodes' heartbeat to this and their expiry to three times it)
  --out DIR         raw CSV and the peers' logs (default results/offline-bench)
  --seed S
";

struct Opts {
    nodes: Vec<String>,
    offline: Vec<u64>,
    runs: usize,
    peers: u64,
    zones: u64,
    rate: u64,
    retention: Retention,
    listen: String,
    heartbeat_ms: u64,
    out: PathBuf,
    seed: u64,
}

/// three nodes in this process, for one machine.
async fn start_local(dir: &Path, heartbeat_ms: u64) -> (Vec<String>, Vec<NodeHandle>) {
    let _ = std::fs::remove_dir_all(dir);
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    let mut handles = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = i as NodeId + 1;
        let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
        let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
        cfg.resources = ResourceSource::Directory;
        cfg.dir_heartbeat_ms = heartbeat_ms;
        cfg.dir_expiry_ms = heartbeat_ms * 3;
        handles.push(node::start(cfg, listener).unwrap());
    }
    (addrs, handles)
}

fn client(addrs: &[String]) -> Client {
    Client::connect(addrs, ClientConfig { timeout_ms: 500, max_timeout_ms: 2_000, deadline_ms: 60_000 })
}

fn user(id: ClientId, zone: ZoneId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: vec![zone] }
}

/// what one run measured.
struct RunResult {
    reports: Vec<ReconnectReport>,
    /// per peer: incidents it should hold (changed at or before the upto it read) and does not.
    missed: Vec<usize>,
    holder: PendingStats,
    wall_ms: u64,
}

/// append a line to a csv file in `out`, writing the header first if the file is new.
fn raw(out: &Path, name: &str, header: &str, line: &str) {
    let _ = std::fs::create_dir_all(out);
    let path = out.join(name);
    let fresh = !path.exists();
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path).expect("raw csv");
    if fresh {
        writeln!(f, "{header}").unwrap();
    }
    writeln!(f, "{line}").unwrap();
}

async fn one_run(o: &Opts, addrs: &[String], host: &Arc<ClientHost>, offline_ms: u64, run: u64) -> RunResult {
    let mut rng = SplitMix64::new(o.seed ^ (offline_ms << 16) ^ run);
    let zones: Vec<ZoneId> = (0..o.zones).map(|z| (10 + z) as ZoneId).collect();
    // fresh peers for every run, so runs do not share state
    let base: ClientId = 50_000 + run * 1_000 + offline_ms / 100 * 100_000;
    let ids: Vec<ClientId> = (0..o.peers).map(|i| base + i).collect();
    let zone_of = |id: ClientId| zones[((id - base) % o.zones) as usize];
    for id in &ids {
        host.add(user(*id, zone_of(*id)));
    }
    let holder: HoldServer<PeerUpdate> = HoldServer::start(&o.listen, o.retention).await.expect("holder listen");
    let reporter = client(addrs);
    let peer_link = client(addrs);
    let reads = AtomicU64::new(1);
    let reader_id = READER | base;
    let cfg = ReconnectConfig::default();
    let logs = o.out.join("logs").join(format!("{offline_ms}-{run}"));
    let _ = std::fs::remove_dir_all(&logs);
    let mut peers: Vec<OfflineClient<FileStore>> = ids.iter().map(|id| OfflineClient::open(*id, PEER_REPORTS | id, FileStore::open(&logs.join(id.to_string()), true).unwrap(), cfg).unwrap()).collect();

    // online: each peer knows its zone's incidents when it leaves
    let first = reporter.changes_since(reader_id, &reads, 0, &zones).await.expect("changes since");
    let mut upto = first.upto;
    for p in peers.iter_mut() {
        let z = zone_of(p.id());
        let mine: Vec<PeerUpdate> = first.changes.iter().filter(|ch| ch.incident.spec.zone == z).map(PeerUpdate::from_change).collect();
        p.log_mut().receive(mine, Some(first.upto), now_ms()).unwrap();
    }
    // wait until every server lists every peer, so going offline is a real change
    for _ in 0..200 {
        let mut all = true;
        for a in addrs {
            let mut have = 0;
            for z in &zones {
                have += dir_query_at(a, Query::InZone(*z)).await.map(|rows| rows.iter().filter(|r| ids.contains(&r.id)).count()).unwrap_or(0);
            }
            all &= have == ids.len();
        }
        if all {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // offline
    for p in peers.iter_mut() {
        host.disconnect(p.id());
        p.go_offline(now_ms()).unwrap();
    }
    peer_link.set_cut(true);
    let started = Instant::now();
    let mut next_report = Instant::now();
    let mut next_read = Instant::now();
    let mut seq = 0u64;
    let mut known: BTreeMap<RequestId, (Incident, Index)> = BTreeMap::new();
    let mut offered: BTreeMap<RequestId, Index> = BTreeMap::new();
    let acts_at: Vec<u64> = ids.iter().map(|_| rng.below(offline_ms.max(1))).collect();
    let mut acted = vec![false; ids.len()];
    while started.elapsed() < Duration::from_millis(offline_ms) {
        let now = Instant::now();
        if now >= next_report {
            seq += 1;
            let ttl = if rng.below(10) == 0 { (offline_ms / 2).max(200) } else { 600_000 };
            let spec = IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone: zones[rng.below(o.zones) as usize], severity: 1 + rng.below(5) as u8, created_ms: now_ms(), ttl_ms: ttl };
            let (r, id) = (reporter.clone(), RequestId { client: REPORTER | base, seq });
            tokio::spawn(async move {
                let _ = r.request(id, ClientOp::SubmitIncident(spec)).await;
            });
            next_report += Duration::from_millis(1_000 / o.rate.max(1));
        }
        if now >= next_read {
            // a peer that could not reach the offline peers leaves its summaries with the holder
            if let Ok(a) = reporter.changes_since(reader_id, &reads, upto, &zones).await {
                upto = a.upto;
                let store = holder.store();
                let mut s = store.lock().unwrap();
                for ch in a.changes {
                    if offered.get(&ch.incident.id).is_some_and(|v| *v >= ch.changed_at) {
                        continue;
                    }
                    offered.insert(ch.incident.id, ch.changed_at);
                    let u = PeerUpdate::from_change(&ch);
                    for id in ids.iter().filter(|id| zone_of(**id) == ch.incident.spec.zone) {
                        s.offer(*id, PeerUpdate { from: 1, ..u.clone() }, now_ms());
                    }
                    known.insert(ch.incident.id, (ch.incident, ch.changed_at));
                }
            }
            next_read += Duration::from_millis(500);
        }
        // each peer acts once while offline: a report, an ack of something it knows, a claim
        let el = started.elapsed().as_millis() as u64;
        for (i, p) in peers.iter_mut().enumerate() {
            if acted[i] || el < acts_at[i] {
                continue;
            }
            acted[i] = true;
            let t = now_ms();
            let z = zone_of(p.id());
            let rid = p.report(IncidentSpec { reporter: p.id(), category: Category::Medical, zone: z, severity: 3, created_ms: t, ttl_ms: 600_000 }, t).unwrap();
            if let Some(u) = p.view(t).into_iter().find(|u| u.kind == UpdateKind::Summary).cloned() {
                p.ack(u.incident, u.version, t).unwrap();
            }
            p.claim(ResourceRef { owner: 1_000 + rng.below(30), item: 0 }, (1, 1), rid, 600_000, t).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // back: everyone reconnects at once
    peer_link.set_cut(false);
    let back = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for (i, mut p) in peers.into_iter().enumerate() {
        let w = Wiring {
            cloud: peer_link.clone(),
            registrar: Arc::new(HostRegistrar::new(host.clone(), p.id(), addrs.to_vec())),
            holders: vec![holder.addr().to_string()],
            zones: vec![zone_of(p.id())],
            changes_client: PEER_READS | p.id(),
            changes_seq: Arc::new(AtomicU64::new(1)),
            hold_call_ms: 2_000,
            tick_ms: 20,
        };
        tasks.spawn(async move {
            let (mut rec, mut view, mut out) = (AcceptAll::default(), AllNew::default(), KeepOutbox::default());
            let r = reconnect(&mut p, &w, &mut rec, &mut view, &mut out).await;
            (i, p, r)
        });
    }
    let mut done: Vec<(usize, OfflineClient<FileStore>, ReconnectReport)> = Vec::new();
    while let Some(j) = tasks.join_next().await {
        let (i, p, r) = j.expect("a reconnect task panicked");
        done.push((i, p, r.expect("reconnect")));
    }
    done.sort_by_key(|d| d.0);
    let wall_ms = back.elapsed().as_millis() as u64;
    // what each peer should hold: every incident of its zone known to the bench, still alive, that
    // changed at or before the upto the peer read (a later one is the log's lag, not a miss)
    let t = now_ms();
    let missed = done
        .iter()
        .map(|(_, p, r)| {
            let z = zone_of(p.id());
            known
                .values()
                .filter(|(inc, at)| inc.spec.zone == z && *at <= r.upto_after && inc.spec.created_ms.saturating_add(inc.spec.ttl_ms) > t)
                .filter(|(inc, at)| !p.log().updates().any(|u| u.incident.id == inc.id && u.kind == UpdateKind::Summary && u.version >= *at))
                .count()
        })
        .collect();
    for id in &ids {
        host.leave(*id);
    }
    let holder_stats = holder.store().lock().unwrap().stats();
    let _ = std::fs::remove_dir_all(&logs);
    RunResult { reports: done.into_iter().map(|d| d.2).collect(), missed, holder: holder_stats, wall_ms }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args = Args::from_env();
    if args.flag("help") {
        eprint!("{USAGE}");
        return;
    }
    let mut offline: Vec<u64> = args.list("offline-ms").iter().map(|s| s.parse().expect("--offline-ms")).collect();
    if offline.is_empty() {
        offline = vec![1_000, 5_000, 10_000, 20_000, 40_000];
    }
    let d = Retention::default();
    let o = Opts {
        nodes: args.list("nodes"),
        offline,
        runs: args.num("runs", 5),
        peers: args.num("peers", 20),
        zones: args.num("zones", 4u64).max(1),
        rate: args.num("rate", 10),
        retention: Retention { max_per_peer: args.num("per-peer", d.max_per_peer), max_age_ms: args.num("max-age-ms", d.max_age_ms), ..d },
        listen: args.string("listen", "127.0.0.1:0"),
        heartbeat_ms: args.num("heartbeat-ms", 2_000),
        out: args.string("out", "results/offline-bench").into(),
        seed: args.num("seed", 1),
    };
    let mut handles = Vec::new();
    let addrs = if args.flag("local") {
        let (a, h) = start_local(&o.out.join("nodes"), o.heartbeat_ms).await;
        handles = h;
        a
    } else if o.nodes.len() == 3 {
        o.nodes.clone()
    } else {
        eprint!("{USAGE}");
        std::process::exit(2);
    };
    // wait for the cloud to answer
    let probe = client(&addrs);
    let probe_seq = AtomicU64::new(1);
    let ready = Instant::now();
    while probe.changes_since(PROBE, &probe_seq, 0, &[]).await.is_err() {
        assert!(ready.elapsed() < Duration::from_secs(60), "the cloud does not answer");
    }
    let hcfg = HostConfig { heartbeat_ms: o.heartbeat_ms, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false };
    let host = Arc::new(ClientHost::start(&o.listen, None, client(&addrs), hcfg).await.expect("host listen"));
    for i in 0..30u64 {
        let kind = ResourceKind::ALL[(i % 10) as usize];
        host.add(Row { id: 1_000 + i, incarnation: 1, version: 1, role: Role::Resource, zone: (10 + i % o.zones) as ZoneId, caps: Caps::kind(kind), addr: String::new(), resources: vec![ResourceItem { item: 0, kind, quantity: 2, available: true }], subscribed: vec![] });
    }
    tokio::time::sleep(Duration::from_millis(o.heartbeat_ms)).await;

    let peer_header = "offline_target_ms,run,peer,offline_ms,total_ms,register_ms,collect_ms,catchup_ms,send_ms,claims_ms,held_got,held_new,changes_got,changes_new,reports_sent,acks_sent,obsolete,unsent,claims,missed";
    let run_header = "offline_target_ms,run,peers,wall_ms,mean_total_ms,p95_total_ms,offered,held,delivered,superseded,ttl_ended,aged,evicted,items_left,missed";
    println!("offline_ms  runs  reconcile mean (95% CI)   p50    p95    max   held/peer  delivered  dropped(sup/ttl/age/evict)  missed");
    for &off in &o.offline {
        let mut means = Vec::new();
        let mut all = Vec::new();
        let (mut held, mut delivered, mut sup, mut ttl, mut aged, mut ev, mut missed) = (0, 0, 0, 0, 0, 0, 0);
        for run in 0..o.runs as u64 {
            let r = one_run(&o, &addrs, &host, off, run).await;
            let totals: Vec<f64> = r.reports.iter().map(|x| x.total_ms as f64).collect();
            let s = summarize(&totals);
            means.push(s.mean);
            all.extend(totals);
            for (i, (x, m)) in r.reports.iter().zip(&r.missed).enumerate() {
                raw(
                    &o.out,
                    "peers.csv",
                    peer_header,
                    &format!(
                        "{off},{run},{i},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{m}",
                        x.offline_ms, x.total_ms, x.register_ms, x.collect_ms, x.catchup_ms, x.send_ms, x.claims_ms, x.held_got, x.held_new, x.changes_got, x.changes_new, x.reports_sent, x.acks_sent, x.obsolete, x.unsent, x.claims
                    ),
                );
            }
            let h = r.holder;
            let run_missed: usize = r.missed.iter().sum();
            raw(
                &o.out,
                "runs.csv",
                run_header,
                &format!("{off},{run},{},{},{:.1},{:.1},{},{},{},{},{},{},{},{},{run_missed}", r.reports.len(), r.wall_ms, s.mean, s.p95, h.offered, h.held, h.delivered, h.superseded, h.ttl_ended, h.aged, h.evicted, h.items_now),
            );
            held += h.held;
            delivered += h.delivered;
            sup += h.superseded;
            ttl += h.ttl_ended;
            aged += h.aged;
            ev += h.evicted;
            missed += run_missed;
        }
        let (m, ci) = ci95(&means);
        let s = summarize(&all);
        let per_peer = held as f64 / (o.runs as f64 * o.peers as f64);
        println!("{off:>10}  {:>4}  {m:>9.1} ms (±{ci:.1})  {:>5.0}  {:>5.0}  {:>5.0}  {per_peer:>9.1}  {delivered:>9}  {sup}/{ttl}/{aged}/{ev}  {missed:>12}", o.runs, s.p50, s.p95, s.max);
    }
    drop(host);
    for h in handles {
        h.shutdown().await;
    }
}
