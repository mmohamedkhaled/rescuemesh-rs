//! Workload generator and experiment runner.
//!
//! One process simulates many users. Each user is a task in a closed loop:
//! submit a request, wait for the answer, think, repeat. Every request is
//! recorded, and each run writes its raw data plus a summary so that results
//! can be re-analysed later.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ResourceItem, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::planner::ZONES;
use rescuemesh::stats::{ci95, jain, summarize, Summary};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args, SplitMix64};

// In a directory of its own, so that Cargo does not take it for another binary.
#[path = "rm-load/peers.rs"]
mod peers;
#[path = "rm-load/crash.rs"]
mod crash;

const USAGE: &str = "\
rm-load [--nodes a:p,b:p,c:p] <command> [options]

  seed  --resources N              offer N synthetic resources
  run   [options]                  one measured run
  sweep --users 10,50,100 --runs R one run per (users, repetition)
  aggregate --in DIR/runs.csv      mean and 95% confidence interval per (label, users)
  worlds FILE...                   delivery and agreement over the peers of several processes (--world-out)

run / sweep options:
  --users N            concurrent simulated users (default 20)
  --duration S         measured seconds (default 20)
  --requests N         stop after N requests instead of after --duration
  --warmup S           seconds excluded from the statistics (default 2)
  --think-ms MS        mean think time between requests (default 0)
  --offer-ratio F      fraction of operations that offer a resource (default 0.05)
  --resources N        top the resource pool up to N before starting (default 4000)
  --transports N       TCP connection sets shared by the users (default 8)
  --seed S             workload seed (default 1)
  --policy P           set the selection policy first (metric|static|random)
  --effort N           set the planner effort first
  --out DIR            where to write results (default results/<label>)
  --label NAME
  --timeout-ms MS      client retry timeout (default 1000)
  --client-tag N       1 to 255: put N in the top byte of this run's client IDs (default 0: none)
fault and load injection during a run (times are seconds after the warm-up):
  --silence-at S --silence-node N|worker|any --silence-ms MS
                       worker: the peer holding the most work; any: a peer chosen from --seed
  --burn-at S --burn-node N --burn-threads T --burn-ms MS
  --slow-at S --slow-node N --slow-delay-ms X --slow-ms MS
  --slow-plan S:N:X:MS,...   several slow periods, e.g. a hotspot that moves from node to node
  --ramp S:U,S:U,...   change the number of active users at S seconds (e.g. 0:4,10:32,20:64,30:8);
                       --users is raised to the largest U
  --chaos-drop PCT --chaos-dup PCT   every node drops / duplicates that share of its peer messages for the whole run
  --sample-ms MS       record every node's queue, CPU, memory and log size every MS ms (nodes_timeline.csv)
Every injection is written to injections.csv (time, kind, node, value, ms) next to the results.
directory mode (the nodes run with --resources directory):
  --resource-clients N simulate N resource clients, each owning one resource, behind one listener;
                       users get a directory row too, and no resources are offered to the cloud
  --claims-listen ADDR where that listener binds (default 127.0.0.1:0)
  --claims-advertise ADDR  the address the servers reach it at (default: the bound address)
  --dir-heartbeat-ms MS    must match the nodes' (default 2000)
client-side faults (design log D144; seconds after the warm-up; no root needed):
  --cut-at S [--cut-ms MS]   cut every client of this process off from the servers (default 5000 ms):
                       requests, heartbeats and pushes are lost both ways, the connections stay open
  --offline-at S [--offline-ms MS] [--offline-share F]
                       disconnect a share F (default 0.1) of the simulated directory clients for MS
                       (default 10000): no heartbeats, no answers to claims; they return with their row
  For a fault on a whole machine's link: scripts/sim6.sh link, scripts/ssh-cluster.sh link.
";

#[derive(Clone)]
struct Params {
    nodes: Vec<String>,
    users: usize,
    duration_s: f64,
    requests: Option<u64>,
    warmup_s: f64,
    think_ms: f64,
    offer_ratio: f64,
    resources: u64,
    transports: usize,
    client_tag: u64,
    seed: u64,
    timeout_ms: u64,
    out: PathBuf,
    label: String,
    silence: Option<(f64, String, u64)>,
    burn: Option<(f64, usize, u32, u64)>,
    /// Slow periods: (at, node, delay_ms, duration_ms).
    slow: Vec<(f64, usize, u64, u64)>,
    /// Active users from a given second on, in time order; empty means all users all the time.
    ramp: Vec<(f64, usize)>,
    /// Percent of peer messages dropped and duplicated by every node during the run.
    chaos: (f64, f64),
    sample_ms: u64,
    dir: Option<DirLoad>,
    /// Client-side faults (design log D144): every client of this process cut off at a second, for
    /// a time; and a share of the simulated directory clients disconnected at a second, for a time.
    cut: Option<(f64, u64)>,
    offline: Option<(f64, u64, f64)>,
    /// The Phase 2 workload (design log D152): peers next to the users.
    peers: Option<peers::PeerLoad>,
}

/// A client-side fault starting (`true`) or ending (`false`), design log D144.
#[derive(Clone, Copy)]
enum ClientFault {
    Cut(bool),
    Offline(bool),
}

/// Directory mode (design log D82): simulated clients in this process, behind one listener (D79).
#[derive(Clone)]
struct DirLoad {
    resource_clients: usize,
    listen: String,
    advertise: Option<String>,
    heartbeat_ms: u64,
}

struct Record {
    id: RequestId,
    /// Milliseconds from the end of the warm-up (negative during warm-up).
    start_ms: f64,
    latency_us: u64,
    ok: bool,
    retries: u32,
    worker: NodeId,
    attempt: u32,
    replied_by: NodeId,
    incident: bool,
    unmet: u8,
}

#[derive(serde::Serialize, Default, Clone)]
struct RunSummary {
    label: String,
    users: usize,
    seed: u64,
    policy: String,
    plan_effort: u32,
    measured_s: f64,
    completed: u64,
    failed: u64,
    throughput: f64,
    latency_ms: Summary,
    incident_latency_ms: Summary,
    retried: u64,
    reassigned: u64,
    duplicate_replies: u64,
    unmet_plans: u64,
    share_by_worker: BTreeMap<String, f64>,
    fairness: f64,
    // Cluster counters accumulated during the run (sum over the three nodes).
    vote_msgs: u64,
    vote_bytes: u64,
    append_msgs: u64,
    append_bytes: u64,
    bid_msgs: u64,
    bid_bytes: u64,
    forward_msgs: u64,
    snapshot_msgs: u64,
    snapshot_bytes: u64,
    reassignments: u64,
    conflicts: u64,
    stale_completions: u64,
    rejected_commands: u64,
    bid_rounds: u64,
    bid_retries: u64,
    recoveries: u64,
    last_recovery_ms: u64,
    /// Entries replayed in that recovery: recovery time is mostly proportional to this.
    last_recovery_entries: u64,
    /// Log syncs of 100 ms or more during the run: a slow disk, not a protocol effect.
    slow_fsyncs: u64,
    /// Smoothed log-sync time at the end of the run, mean over the nodes. Throughput is
    /// bounded by it, so it must be reported next to every throughput figure.
    fsync_ms: f64,
    // Fault window statistics (present only when a node was silenced).
    fault_at_s: Option<f64>,
    fault_node: Option<NodeId>,
    fault_ms: Option<u64>,
    before_fault_ms: Option<Summary>,
    during_fault_ms: Option<Summary>,
    after_fault_ms: Option<Summary>,
    /// Longest interval without any completed request after the fault began.
    max_gap_ms: Option<f64>,
    consistent: Option<bool>,
    /// How many nodes were compared for `consistent` (a node still catching up is left out).
    consistent_nodes: usize,
    /// Requests started in the measured window and answered only after it closed. They are in
    /// requests.csv but in none of the statistics; a large number means the run ended in a stall.
    answered_late: u64,
    /// The silenced node finished a recovery during this run (otherwise the recovery columns are 0).
    recovered: bool,
    /// Mean time from a winning bid to the start of its work (how stale the bid was when used).
    bid_age_ms: f64,
    /// The survey's "first accepted completion of an affected request": time from the start of the
    /// fault to the first answer for a request that was open then and had to be reassigned.
    first_reassigned_done_ms: Option<f64>,
    /// CPU used by the three nodes during the measured window, in cores, and the largest resident
    /// memory of a node at the end (0 where the node cannot read it).
    cpu_cores: f64,
    rss_mb: f64,
    /// Mean difference between the longest and the shortest queue (needs --sample-ms; else 0).
    queue_spread: f64,
    chaos_dropped: u64,
    chaos_duplicated: u64,
    /// Shared log, summed over the nodes: proposals started, slots lost to another proposer
    /// (collisions), rejections, gaps filled, slots and snapshots received through catch-up.
    proposals: u64,
    slots_lost: u64,
    paxos_rejects: u64,
    gap_fills: u64,
    catchup_slots: u64,
    catchup_snapshots: u64,
    /// Directory mode: what the resources and the workers did with claims, for the printed summary.
    #[serde(skip)]
    directory: Option<String>,
    /// Directory mode (design log D82): clients hosted, and the workers' claim counters over the window.
    dir_clients: u64,
    claim_rounds: u64,
    claim_held: u64,
    claim_failed: u64,
    refused_stale: u64,
    refused_contest: u64,
    claim_replans: u64,
    claim_escalations: u64,
    claim_not_accepted: u64,
    claim_too_late: u64,
    late_acceptances: u64,
    /// Mean time from a round's first claim to holding every item.
    claim_ms: f64,
    /// Directory mode without the log in the request path (design log D84-D92), summed over the nodes
    /// for the measured window: bids that came after the decision and the plans they stopped, bids
    /// answered with `AlreadyTaken`, requests bid again on a suspicion, suspicions that proved wrong,
    /// plans stopped while running, and `Taken` records naming a different plan (should be 0).
    late_bids: u64,
    late_bid_stops: u64,
    already_taken: u64,
    rebids_suspicion: u64,
    wrong_suspicions: u64,
    jobs_cancelled: u64,
    accept_conflicts: u64,
    /// The client middleware: later plans answered with `NotTaken`, `Take` messages sent again, and
    /// servers that had not acknowledged a `Take` by its request's deadline.
    not_taken: u64,
    take_resends: u64,
    take_unacked: u64,
    /// How long the oldest command of a node had waited for the shared log, the most seen in any
    /// sample (needs --sample-ms) or at the end of the run.
    log_lag_ms: u64,
    /// Presumed abort (design log D150), summed over the nodes for the measured window: plans given
    /// up, released once the log accepted the abort, given up but taken first in the log, `Take`s
    /// refused, and client retries that started a new attempt.
    presumed_aborts: u64,
    aborts_released: u64,
    aborts_overruled: u64,
    takes_refused: u64,
    retries_after_abort: u64,
    /// The Phase 2 workload (`--peers`, design log D152).
    peers: Option<peers::PeerSummary>,
}

fn gen_incident(rng: &mut SplitMix64, user: u64) -> IncidentSpec {
    // Severity is skewed towards minor incidents.
    let severity = match rng.below(100) {
        0..=39 => 1,
        40..=69 => 2,
        70..=86 => 3,
        87..=95 => 4,
        _ => 5,
    };
    IncidentSpec {
        reporter: user,
        category: Category::ALL[rng.below(Category::ALL.len() as u64) as usize],
        zone: rng.below(ZONES as u64) as ZoneId,
        severity,
        created_ms: now_ms(),
        ttl_ms: 30_000,
    }
}

fn gen_resource(rng: &mut SplitMix64, owner: u64) -> ResourceSpec {
    // Supply follows demand: technicians are needed by most incident categories.
    const MIX: [(ResourceKind, u64); 10] = [
        (ResourceKind::Technician, 6),
        (ResourceKind::Medic, 2),
        (ResourceKind::Vehicle, 2),
        (ResourceKind::Security, 2),
        (ResourceKind::FirstAidKit, 1),
        (ResourceKind::Electrician, 1),
        (ResourceKind::Generator, 1),
        (ResourceKind::Pump, 1),
        (ResourceKind::NetworkKit, 1),
        (ResourceKind::HazmatKit, 1),
    ];
    let mut pick = rng.below(MIX.iter().map(|m| m.1).sum());
    let mut kind = MIX[0].0;
    for (k, w) in MIX {
        if pick < w {
            kind = k;
            break;
        }
        pick -= w;
    }
    ResourceSpec { owner, kind, quantity: 1 + rng.below(4) as u32, zone: rng.below(ZONES as u64) as ZoneId, ttl_ms: 3_600_000 }
}

async fn cluster_status(nodes: &[String]) -> Vec<Option<NodeStatus>> {
    let mut v = Vec::new();
    for n in nodes {
        v.push(status(n).await);
    }
    v
}

async fn seed(nodes: &[String], count: u64, seed: u64) {
    if count == 0 {
        return;
    }
    let client = Client::connect(nodes, ClientConfig::default());
    let base = SplitMix64::from_time(seed).next_u64();
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for t in 0..16u64 {
        let (client, next) = (client.clone(), next.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SplitMix64::new(seed ^ (t << 40) ^ 0xABCD);
            loop {
                let seq = next.fetch_add(1, Ordering::Relaxed);
                if seq >= count {
                    return;
                }
                let id = RequestId { client: base, seq };
                let _ = client.request(id, ClientOp::OfferResource(gen_resource(&mut rng, base))).await;
            }
        }));
    }
    for t in tasks {
        let _ = t.await;
    }
}

async fn wait_for_cluster(nodes: &[String]) {
    for _ in 0..200 {
        let st = cluster_status(nodes).await;
        let ready = st.iter().flatten().filter(|s| s.ready && !s.silent).count();
        if ready >= 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("cluster is not ready (need at least two caught-up nodes)");
    std::process::exit(1);
}

async fn set_config(nodes: &[String], change: impl Fn(&mut SharedConfig)) {
    for _ in 0..20 {
        let st = cluster_status(nodes).await;
        let Some(mut cfg) = st.iter().flatten().filter_map(|s| s.config.clone()).max_by_key(|c| c.version) else {
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        };
        let before = cfg.clone();
        change(&mut cfg);
        if cfg == before {
            return;
        }
        cfg.version += 1;
        for n in nodes {
            if let Ok(AdminResp::Ok) = admin(n, AdminReq::SetConfig(cfg.clone())).await {
                break;
            }
        }
        // Wait until every reachable node has applied the new version.
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let st = cluster_status(nodes).await;
            if st.iter().flatten().all(|s| s.config.as_ref().map_or(false, |c| c.version >= cfg.version)) {
                return;
            }
        }
    }
    eprintln!("could not apply the configuration change");
    std::process::exit(1);
}

fn sum<F: Fn(&NodeStatus) -> u64>(st: &[Option<NodeStatus>], f: F) -> u64 {
    st.iter().flatten().map(f).sum()
}

/// Replicated counters are identical on caught-up nodes, so take the largest view.
fn top<F: Fn(&NodeStatus) -> u64>(st: &[Option<NodeStatus>], f: F) -> u64 {
    st.iter().flatten().map(f).max().unwrap_or(0)
}

/// Directory mode: start the listener, add every resource client and user over one heartbeat
/// period (so their heartbeats are spread out), and wait until every server's copy holds them all.
async fn start_directory(p: &Params, d: &DirLoad, run_nonce: u64) -> ClientHost {
    let st = cluster_status(&p.nodes).await;
    if st.iter().flatten().any(|s| s.resource_source != "directory") {
        eprintln!("warning: some nodes plan from the cloud; start every node with --resources directory");
    }
    let cfg = st.iter().flatten().filter_map(|s| s.config.clone()).max_by_key(|c| c.version).unwrap_or_default();
    let servers = Client::connect(&p.nodes, ClientConfig::default());
    let hc = HostConfig { heartbeat_ms: d.heartbeat_ms, lease_ms: cfg.lease_ms, retain_ms: cfg.retain_ms, record_grants: false };
    let host = ClientHost::start(&d.listen, d.advertise.as_deref(), servers, hc).await.unwrap_or_else(|e| {
        eprintln!("cannot listen for claims on {}: {e}", d.listen);
        std::process::exit(1)
    });
    let mut rng = SplitMix64::new(p.seed ^ 0xD1EC);
    let mut rows = Vec::new();
    // Users have the low IDs of the run (as in their requests); resource clients the upper half.
    for i in 0..d.resource_clients {
        let id = run_nonce | 0x8000_0000 | i as u64;
        let spec = gen_resource(&mut rng, id);
        let item = ResourceItem { item: 0, kind: spec.kind, quantity: spec.quantity, available: true };
        rows.push(Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: spec.zone, caps: Caps::kind(spec.kind), addr: String::new(), resources: vec![item], subscribed: vec![] });
    }
    for u in 0..p.users {
        let zone = rng.below(ZONES as u64) as ZoneId;
        rows.push(Row { id: run_nonce | u as u64, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: vec![] });
    }
    const BATCHES: usize = 20;
    for chunk in rows.chunks(rows.len().div_ceil(BATCHES).max(1)) {
        for r in chunk {
            host.add(r.clone());
        }
        tokio::time::sleep(Duration::from_millis(d.heartbeat_ms / BATCHES as u64)).await;
    }
    let want = rows.len() as u64;
    for _ in 0..300 {
        let st = cluster_status(&p.nodes).await;
        let up: Vec<&NodeStatus> = st.iter().flatten().filter(|s| !s.silent).collect();
        if !up.is_empty() && up.iter().all(|s| s.dir_settled && s.dir_rows >= want) {
            return host;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("the directory copies did not reach {want} rows");
    std::process::exit(1);
}

async fn run_once(p: &Params) -> RunSummary {
    wait_for_cluster(&p.nodes).await;
    // With --client-tag, the top byte of every client ID names this machine (the live view reads it).
    let run_nonce = SplitMix64::from_time(p.seed).next_u64() & 0xFFFF_FFFF_0000_0000;
    let run_nonce = if p.client_tag > 0 { (run_nonce & 0x00FF_FFFF_0000_0000) | (p.client_tag << 56) } else { run_nonce };
    let host = match &p.dir {
        Some(d) => Some(Arc::new(start_directory(p, d, run_nonce).await)),
        None => {
            let have = top(&cluster_status(&p.nodes).await, |s| s.resources);
            if have < p.resources {
                seed(&p.nodes, p.resources - have, p.seed ^ now_ms()).await;
            }
            None
        }
    };

    let ccfg = ClientConfig { timeout_ms: p.timeout_ms, max_timeout_ms: p.timeout_ms * 4, deadline_ms: 60_000 };
    let clients: Vec<Client> = (0..p.transports.max(1)).map(|_| Client::connect(&p.nodes, ccfg.clone())).collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The peers register and subscribe before the measured window (design log D152).
    let prepared = match (&p.peers, &host, &p.dir) {
        (Some(pl), Some(h), Some(d)) => Some(peers::register(pl, &p.nodes, h.clone(), d.heartbeat_ms, run_nonce, p.seed).await),
        _ => None,
    };

    let stop = Arc::new(AtomicBool::new(false));
    let issued = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let warmup = Duration::from_secs_f64(p.warmup_s);

    // An external fault controller must anchor to the actual load window, after
    // cluster/directory bootstrap, rather than to the SSH process launch time.
    std::fs::create_dir_all(&p.out).expect("create load output directory");
    let marker_unix_ms = now_ms();
    let load_elapsed_at_marker_ms = t0.elapsed().as_secs_f64() * 1000.0;
    std::fs::write(
        p.out.join("run-start.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "load_started_unix_ms": marker_unix_ms,
            "load_elapsed_at_marker_ms": load_elapsed_at_marker_ms,
            "warmup_ms": p.warmup_s * 1000.0,
            "measured_duration_ms": p.duration_s * 1000.0,
            "users": p.users,
            "seed": p.seed
        }))
        .expect("serialize load start marker"),
    )
    .expect("write load start marker");

    let peer_run = match (prepared, &p.peers) {
        (Some(prep), Some(pl)) => Some(peers::launch(prep, pl, &clients, run_nonce, p.seed, t0, warmup, stop.clone())),
        _ => None,
    };
    let mut tasks = Vec::new();
    for u in 0..p.users {
        let client = clients[u % clients.len()].clone();
        let (stop, issued, p) = (stop.clone(), issued.clone(), p.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SplitMix64::new(p.seed.wrapping_mul(1_000_003) ^ (u as u64) << 20);
            let user = run_nonce | u as u64;
            let mut seq = 0u64;
            let mut out = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                if u >= active_users(&p.ramp, t0.elapsed().as_secs_f64() - p.warmup_s, p.users) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                if let Some(limit) = p.requests {
                    // The request budget counts only measured requests.
                    if t0.elapsed() >= warmup && issued.fetch_add(1, Ordering::Relaxed) >= limit {
                        break;
                    }
                }
                seq += 1;
                let id = RequestId { client: user, seq };
                let incident = rng.next_f64() >= p.offer_ratio;
                let op = if incident { ClientOp::SubmitIncident(gen_incident(&mut rng, user)) } else { ClientOp::OfferResource(gen_resource(&mut rng, user)) };
                let start_ms = t0.elapsed().as_secs_f64() * 1e3 - p.warmup_s * 1e3;
                let started = Instant::now();
                let rec = match client.request(id, op).await {
                    Ok(r) => {
                        let (worker, attempt, unmet) = match &r.result {
                            OpResult::Plan { plan, worker, attempt } => (*worker, *attempt, plan.unmet.len() as u8),
                            _ => (0, 0, 0),
                        };
                        Record { id, start_ms, latency_us: r.latency_us, ok: true, retries: r.retries, worker, attempt, replied_by: r.replied_by, incident, unmet }
                    }
                    Err(_) => {
                        Record { id, start_ms, latency_us: started.elapsed().as_micros() as u64, ok: false, retries: 0, worker: 0, attempt: 0, replied_by: 0, incident, unmet: 0 }
                    }
                };
                out.push(rec);
                if p.think_ms > 0.0 {
                    tokio::time::sleep(Duration::from_secs_f64(rng.exp(p.think_ms) / 1e3)).await;
                }
            }
            out
        }));
    }

    // Cluster counters are read at the end of the warm-up, so their deltas cover the measured window only.
    let baseline = {
        let (nodes, chaos) = (p.nodes.clone(), p.chaos);
        tokio::spawn(async move {
            tokio::time::sleep(warmup).await;
            let before = cluster_status(&nodes).await;
            if chaos.0 > 0.0 || chaos.1 > 0.0 {
                // Lossy links for the rest of the run; a run ends long before this does.
                let req = AdminReq::Chaos { drop_permille: (chaos.0 * 10.0) as u32, dup_permille: (chaos.1 * 10.0) as u32, duration_ms: 3_600_000 };
                for n in &nodes {
                    let _ = admin(n, req.clone()).await;
                }
            }
            before
        })
    };

    // Optional sampler: what each node looks like over time (queue spread, CPU, memory, log growth).
    let sampler = (p.sample_ms > 0).then(|| {
        let (nodes, stop, every) = (p.nodes.clone(), stop.clone(), Duration::from_millis(p.sample_ms));
        tokio::spawn(async move {
            let mut rows: Vec<(f64, NodeStatus)> = Vec::new();
            tokio::time::sleep(warmup).await;
            while !stop.load(Ordering::Relaxed) {
                let t_ms = t0.elapsed().as_secs_f64() * 1e3 - warmup.as_secs_f64() * 1e3;
                for n in &nodes {
                    if let Ok(AdminResp::Status(s)) = admin(n, AdminReq::Sample).await {
                        rows.push((t_ms, *s));
                    }
                }
                tokio::time::sleep(every).await;
            }
            rows
        })
    });

    // Scheduled injections, relative to the end of the warm-up. Each is also written to
    // injections.csv so that figures can mark when it happened.
    let mut injections: Vec<(f64, &str, usize, u64, u64)> = Vec::new();
    let mut fault: Option<(f64, NodeId, u64)> = None;
    let fault_task = p.silence.clone().map(|(at, who, ms)| {
        let nodes = p.nodes.clone();
        let seed = p.seed;
        tokio::spawn(async move {
            tokio::time::sleep(warmup + Duration::from_secs_f64(at)).await;
            let st = cluster_status(&nodes).await;
            let victim: NodeId = match who.as_str() {
                // The node currently holding the most work.
                "worker" => st.iter().flatten().filter(|s| !s.silent).max_by_key(|s| s.queue_len).map_or(1, |s| s.id),
                // A peer drawn from the run's seed: every peer is equally likely over a campaign.
                "any" => 1 + SplitMix64::new(seed ^ 0xA11).below(nodes.len() as u64) as NodeId,
                n => n.parse().unwrap_or(1),
            };
            let at_ms = t0.elapsed().as_secs_f64() * 1e3 - warmup.as_secs_f64() * 1e3;
            let _ = admin(&nodes[victim as usize - 1], AdminReq::Silence { duration_ms: ms }).await;
            (at_ms / 1e3, victim, ms)
        })
    });
    if let Some((at, node, threads, ms)) = p.burn {
        injections.push((at, "burn", node, threads as u64, ms));
        let addr = p.nodes[node - 1].clone();
        tokio::spawn(async move {
            tokio::time::sleep(warmup + Duration::from_secs_f64(at)).await;
            let _ = admin(&addr, AdminReq::Burn { threads, duration_ms: ms }).await;
        });
    }

    for &(at, node, delay_ms, ms) in &p.slow {
        injections.push((at, "slow", node, delay_ms, ms));
        let addr = p.nodes[node - 1].clone();
        tokio::spawn(async move {
            tokio::time::sleep(warmup + Duration::from_secs_f64(at)).await;
            let _ = admin(&addr, AdminReq::Slow { delay_ms, duration_ms: ms }).await;
        });
    }

    for &(at, users) in &p.ramp {
        injections.push((at, "users", 0, users as u64, 0));
    }

    // Client-side faults (design log D144), done by this task at their times, so that they need no
    // handle on the host from another task.
    let mut client_faults: Vec<(Duration, ClientFault)> = Vec::new();
    if let Some((at, ms)) = p.cut {
        injections.push((at, "cut", 0, 0, ms));
        let from = warmup + Duration::from_secs_f64(at);
        client_faults.push((from, ClientFault::Cut(true)));
        client_faults.push((from + Duration::from_millis(ms), ClientFault::Cut(false)));
    }
    let mut offline_ids = Vec::new();
    if let (Some((at, ms, share)), Some(h)) = (p.offline, &host) {
        // A share of the hosted clients, drawn from the run's seed.
        offline_ids = h.ids().into_iter().filter(|id| rescuemesh::util::mix(id ^ p.seed ^ 0x0FF1) % 10_000 < (share * 10_000.0) as u64).collect();
        injections.push((at, "offline", 0, offline_ids.len() as u64, ms));
        let from = warmup + Duration::from_secs_f64(at);
        client_faults.push((from, ClientFault::Offline(true)));
        client_faults.push((from + Duration::from_millis(ms), ClientFault::Offline(false)));
    }
    client_faults.sort_by_key(|f| f.0);
    let mut next_fault = 0;
    let mut do_faults = |upto: Duration| {
        while next_fault < client_faults.len() && client_faults[next_fault].0 <= upto {
            match client_faults[next_fault].1 {
                ClientFault::Cut(cut) => {
                    for c in &clients {
                        c.set_cut(cut);
                    }
                    if let Some(h) = &host {
                        h.set_cut(cut);
                    }
                }
                ClientFault::Offline(off) => {
                    if let Some(h) = &host {
                        for id in &offline_ids {
                            if off {
                                h.disconnect(*id);
                            } else {
                                h.reconnect(*id);
                            }
                        }
                    }
                }
            }
            next_fault += 1;
        }
    };

    if p.requests.is_some() {
        // Stop when the users have used the budget (or after a generous time limit).
        let limit = warmup + Duration::from_secs_f64(p.duration_s.max(600.0));
        while t0.elapsed() < limit && tasks.iter().any(|t| !t.is_finished()) {
            do_faults(t0.elapsed());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    } else {
        let end = warmup + Duration::from_secs_f64(p.duration_s);
        while t0.elapsed() < end {
            do_faults(t0.elapsed());
            tokio::time::sleep(Duration::from_millis(20).min(end.saturating_sub(t0.elapsed()))).await;
        }
    }
    // A fault still in place at the end is ended, so the run leaves every client connected.
    do_faults(Duration::MAX);
    let measured_s = t0.elapsed().as_secs_f64() - p.warmup_s;
    stop.store(true, Ordering::Relaxed);
    let mut records = Vec::new();
    for t in tasks {
        if let Ok(v) = t.await {
            records.extend(v);
        }
    }
    if let Some(t) = fault_task {
        fault = t.await.ok();
    }
    let duplicates: u64 = clients.iter().map(|c| c.duplicates()).sum();
    let client_count = |f: &dyn Fn(&Client) -> u64| clients.iter().map(f).sum::<u64>();
    let (not_taken, take_resends, take_unacked) = (client_count(&|c| c.not_taken()), client_count(&|c| c.take_resends()), client_count(&|c| c.take_unacked()));
    let before = baseline.await.unwrap_or_default();
    let after = cluster_status(&p.nodes).await;
    let peer_summary = match peer_run {
        Some(r) => Some(peers::finish(r, &p.out, measured_s).await),
        None => None,
    };
    if p.chaos.0 > 0.0 || p.chaos.1 > 0.0 {
        for n in &p.nodes {
            let _ = admin(n, AdminReq::Chaos { drop_permille: 0, dup_permille: 0, duration_ms: 0 }).await;
        }
    }
    let samples = match sampler {
        Some(t) => t.await.unwrap_or_default(),
        None => Vec::new(),
    };

    // ----- raw data -----
    std::fs::create_dir_all(&p.out).expect("create output directory");
    let mut f = std::io::BufWriter::new(std::fs::File::create(p.out.join("requests.csv")).unwrap());
    // `request` last: older readers find their columns where they were. It is the ID the servers' event logs use.
    writeln!(f, "start_ms,latency_us,ok,retries,worker,attempt,replied_by,kind,unmet,request").unwrap();
    for r in &records {
        writeln!(
            f,
            "{:.3},{},{},{},{},{},{},{},{},{}",
            r.start_ms,
            r.latency_us,
            r.ok as u8,
            r.retries,
            r.worker,
            r.attempt,
            r.replied_by,
            if r.incident { "incident" } else { "offer" },
            r.unmet,
            r.id
        )
        .unwrap();
    }
    drop(f);
    let mut f = std::io::BufWriter::new(std::fs::File::create(p.out.join("injections.csv")).unwrap());
    writeln!(f, "t_s,kind,node,value,ms").unwrap();
    if let Some((at, node, ms)) = fault {
        // The silenced node is chosen at the moment of the injection, so it is known only now.
        injections.push((at, "silence", node as usize, 0, ms));
    }
    injections.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    for (t, kind, node, value, ms) in &injections {
        writeln!(f, "{t:.3},{kind},{node},{value},{ms}").unwrap();
    }
    drop(f);

    // ----- summary over the measured window -----
    let end_ms = measured_s * 1e3;
    let measured: Vec<&Record> = records.iter().filter(|r| r.start_ms >= 0.0 && r.start_ms + r.latency_us as f64 / 1e3 <= end_ms + 1.0).collect();
    let ok: Vec<&&Record> = measured.iter().filter(|r| r.ok).collect();
    let lat = |v: &[&&Record]| -> Vec<f64> { v.iter().map(|r| r.latency_us as f64 / 1e3).collect() };
    let incidents: Vec<&&Record> = ok.iter().copied().filter(|r| r.incident).collect();
    let mut by_worker: BTreeMap<NodeId, u64> = BTreeMap::new();
    for r in &incidents {
        *by_worker.entry(r.worker).or_default() += 1;
    }
    let total_inc = incidents.len().max(1) as f64;
    let shares: Vec<f64> = (1..=p.nodes.len() as NodeId).map(|n| *by_worker.get(&n).unwrap_or(&0) as f64 / total_inc).collect();
    let cfg = after.iter().flatten().filter_map(|s| s.config.clone()).max_by_key(|c| c.version).unwrap_or_default();
    let delta_sum = |f: &dyn Fn(&NodeStatus) -> u64| sum(&after, f).saturating_sub(sum(&before, f));
    let delta_top = |f: &dyn Fn(&NodeStatus) -> u64| top(&after, f).saturating_sub(top(&before, f));

    let mut s = RunSummary {
        label: p.label.clone(),
        users: p.users,
        seed: p.seed,
        policy: format!("{:?}", cfg.policy),
        plan_effort: cfg.plan_effort,
        measured_s,
        completed: ok.len() as u64,
        // A request that fails does so after its 60 s deadline, usually after the window has
        // closed, so failures are counted over every request that started in the window.
        failed: records.iter().filter(|r| r.start_ms >= 0.0 && !r.ok).count() as u64,
        answered_late: records.iter().filter(|r| r.start_ms >= 0.0 && r.ok && r.start_ms + r.latency_us as f64 / 1e3 > end_ms + 1.0).count() as u64,
        throughput: ok.len() as f64 / measured_s.max(1e-9),
        latency_ms: summarize(&lat(&ok)),
        incident_latency_ms: summarize(&lat(&incidents)),
        retried: ok.iter().filter(|r| r.retries > 0).count() as u64,
        reassigned: ok.iter().filter(|r| r.attempt > 1).count() as u64,
        duplicate_replies: duplicates,
        unmet_plans: incidents.iter().filter(|r| r.unmet > 0).count() as u64,
        share_by_worker: shares.iter().enumerate().map(|(i, x)| (format!("node{}", i + 1), *x)).collect(),
        fairness: jain(&shares),
        vote_msgs: delta_sum(&|s| s.sent.vote.0),
        vote_bytes: delta_sum(&|s| s.sent.vote.1),
        append_msgs: delta_sum(&|s| s.sent.append.0),
        append_bytes: delta_sum(&|s| s.sent.append.1),
        bid_msgs: delta_sum(&|s| s.sent.bid.0),
        bid_bytes: delta_sum(&|s| s.sent.bid.1),
        forward_msgs: delta_sum(&|s| s.sent.forward.0),
        snapshot_msgs: delta_sum(&|s| s.sent.snapshot.0),
        snapshot_bytes: delta_sum(&|s| s.sent.snapshot.1),
        reassignments: delta_top(&|s| s.reassignments),
        conflicts: delta_top(&|s| s.conflicts),
        stale_completions: delta_top(&|s| s.stale_completions),
        rejected_commands: delta_top(&|s| s.rejected),
        bid_rounds: delta_sum(&|s| s.bid_rounds),
        bid_retries: delta_sum(&|s| s.bid_retries),
        recoveries: delta_sum(&|s| s.recoveries),
        last_recovery_ms: 0,
        slow_fsyncs: delta_sum(&|s| s.slow_fsyncs),
        fsync_ms: {
            let v: Vec<f64> = after.iter().flatten().map(|x| x.fsync_us as f64 / 1e3).collect();
            if v.is_empty() {
                0.0
            } else {
                v.iter().sum::<f64>() / v.len() as f64
            }
        },
        bid_age_ms: delta_sum(&|s| s.bid_age_us) as f64 / 1e3 / delta_sum(&|s| s.bid_age_n).max(1) as f64,
        cpu_cores: delta_sum(&|s| s.cpu_centis) as f64 / 100.0 / measured_s.max(1e-9),
        rss_mb: top(&after, |s| s.rss_kb) as f64 / 1024.0,
        queue_spread: queue_spread(&samples),
        chaos_dropped: delta_sum(&|s| s.chaos_dropped),
        chaos_duplicated: delta_sum(&|s| s.chaos_duplicated),
        proposals: delta_sum(&|s| s.proposals),
        slots_lost: delta_sum(&|s| s.slots_lost),
        paxos_rejects: delta_sum(&|s| s.paxos_rejects),
        gap_fills: delta_sum(&|s| s.gap_fills),
        catchup_slots: delta_sum(&|s| s.catchup_slots),
        catchup_snapshots: delta_sum(&|s| s.catchup_snapshots),
        late_bids: delta_sum(&|s| s.late_bids),
        late_bid_stops: delta_sum(&|s| s.late_bid_stops),
        already_taken: delta_sum(&|s| s.already_taken_replies),
        rebids_suspicion: delta_sum(&|s| s.rebids_after_suspicion),
        wrong_suspicions: delta_sum(&|s| s.wrong_suspicions),
        jobs_cancelled: delta_sum(&|s| s.jobs_cancelled),
        accept_conflicts: delta_sum(&|s| s.accept_conflicts),
        not_taken,
        take_resends,
        take_unacked,
        log_lag_ms: samples.iter().map(|(_, s)| s.log_lag_ms).chain(after.iter().flatten().map(|s| s.log_lag_ms)).max().unwrap_or(0),
        presumed_aborts: delta_sum(&|s| s.presumed_aborts),
        aborts_released: delta_sum(&|s| s.aborts_released),
        aborts_overruled: delta_sum(&|s| s.aborts_overruled),
        takes_refused: delta_sum(&|s| s.takes_refused),
        retries_after_abort: delta_sum(&|s| s.retries_after_abort),
        peers: peer_summary,
        ..RunSummary::default()
    };
    if let Some(host) = host {
        let (h, claims) = (host.claim_stats(), |f: &dyn Fn(&ClaimCounters) -> u64| delta_sum(&|s| f(&s.claims)));
        s.dir_clients = host.len() as u64;
        s.claim_rounds = claims(&|c| c.rounds);
        s.claim_held = claims(&|c| c.held);
        s.claim_failed = claims(&|c| c.failed);
        s.refused_stale = claims(&|c| c.refused_stale);
        s.refused_contest = claims(&|c| c.refused_contest);
        s.claim_replans = claims(&|c| c.replans);
        s.claim_escalations = claims(&|c| c.escalations);
        s.claim_not_accepted = claims(&|c| c.not_accepted);
        s.claim_too_late = claims(&|c| c.too_late);
        s.late_acceptances = claims(&|c| c.late_acceptances);
        s.claim_ms = claims(&|c| c.claim_us) as f64 / 1e3 / s.claim_held.max(1) as f64;
        s.directory = Some(format!(
            "directory: {} clients; resources granted {} (repeated {}), refused {} held / {} same request / {} superseded, released {}, expired {}; workers: {} rounds, {} held ({:.2} ms), {} failed ({} stale, {} contest), {} too late, {} replans, {} escalated, {} not accepted, {} late acceptances",
            host.len(),
            h.granted,
            h.repeated,
            h.refused_held,
            h.refused_same_request,
            h.refused_superseded,
            h.released,
            h.expired,
            claims(&|c| c.rounds),
            claims(&|c| c.held),
            s.claim_ms,
            claims(&|c| c.failed),
            s.refused_stale,
            s.refused_contest,
            claims(&|c| c.too_late),
            claims(&|c| c.replans),
            claims(&|c| c.escalations),
            claims(&|c| c.not_accepted),
            claims(&|c| c.late_acceptances)
        ));
        if p.cut.is_some() || p.offline.is_some() {
            let dropped: u64 = clients.iter().map(|c| c.cut_dropped()).sum::<u64>() + host.cut_dropped();
            let line = format!("; client faults: {} frames dropped while cut, {} clients disconnected", dropped, offline_ids.len());
            s.directory.as_mut().expect("set above").push_str(&line);
        }
        // The peers' tasks have ended, so this is the last handle.
        if let Ok(host) = Arc::try_unwrap(host) {
            host.shutdown();
        }
    }

    if let Some((at_s, node, ms)) = fault {
        let (a, b) = (at_s * 1e3, at_s * 1e3 + ms as f64);
        // A request belongs to the fault if it was open at any moment of it. Classifying by start
        // time alone would put requests caught mid-flight by the fault into "before".
        let phase = |r: &Record| fault_phase(r.start_ms, r.start_ms + r.latency_us as f64 / 1e3, a, b);
        let pick = |want: u8| -> Vec<f64> { ok.iter().filter(|r| phase(r) == want).map(|r| r.latency_us as f64 / 1e3).collect() };
        // Recovery time of the node that was silenced, not of whichever node recovered last.
        // The node reports its latest recovery, which is from an earlier run if it has not
        // finished one in this run.
        let recoveries = |st: &[Option<NodeStatus>]| st.iter().flatten().find(|x| x.id == node).map(|x| x.recoveries);
        s.recovered = matches!((recoveries(&before), recoveries(&after)), (Some(b), Some(a)) if a > b);
        if s.recovered {
            s.last_recovery_ms = after.iter().flatten().find(|x| x.id == node).map_or(0, |x| x.last_recovery_ms);
            s.last_recovery_entries = after.iter().flatten().find(|x| x.id == node).map_or(0, |x| x.last_recovery_entries);
        }
        s.fault_at_s = Some(at_s);
        s.fault_node = Some(node);
        s.fault_ms = Some(ms);
        s.before_fault_ms = Some(summarize(&pick(0)));
        s.during_fault_ms = Some(summarize(&pick(1)));
        s.after_fault_ms = Some(summarize(&pick(2)));
        // Completion times after the fault began; the widest hole is the visible service interruption.
        let mut done: Vec<f64> = ok.iter().map(|r| r.start_ms + r.latency_us as f64 / 1e3).filter(|t| *t >= a).collect();
        done.sort_by(|x, y| x.partial_cmp(y).unwrap());
        // From the start of the fault to the end of the window: an outage that lasts until the
        // run ends is an interruption too (and with no completion at all the gap is the whole rest).
        s.max_gap_ms = Some(longest_gap(a, end_ms, &done));
        s.first_reassigned_done_ms = first_reassigned_done(ok.iter().map(|r| (r.start_ms, r.start_ms + r.latency_us as f64 / 1e3, r.attempt)), a);
    }

    if fault.is_none() {
        // No fault injected from here (the peers may still inject their own): the longest gap
        // over the whole window.
        let mut done: Vec<f64> = ok.iter().map(|r| r.start_ms + r.latency_us as f64 / 1e3).collect();
        done.sort_by(|x, y| x.partial_cmp(y).unwrap());
        s.max_gap_ms = Some(longest_gap(0.0, end_ms, &done));
    }

    // ----- per-second timeline -----
    let mut f = std::io::BufWriter::new(std::fs::File::create(p.out.join("timeline.csv")).unwrap());
    writeln!(f, "second,completed,mean_ms,p99_ms,node1,node2,node3,retried").unwrap();
    let secs = measured_s.ceil() as i64;
    for sec in 0..secs {
        let (lo, hi) = (sec as f64 * 1e3, (sec + 1) as f64 * 1e3);
        let done: Vec<&&&Record> = ok.iter().filter(|r| (r.start_ms + r.latency_us as f64 / 1e3) >= lo && (r.start_ms + r.latency_us as f64 / 1e3) < hi).collect();
        let l: Vec<f64> = done.iter().map(|r| r.latency_us as f64 / 1e3).collect();
        let sm = summarize(&l);
        let w = |n: NodeId| done.iter().filter(|r| r.worker == n).count();
        writeln!(f, "{sec},{},{:.3},{:.3},{},{},{},{}", done.len(), sm.mean, sm.p99, w(1), w(2), w(3), done.iter().filter(|r| r.retries > 0).count()).unwrap();
    }
    drop(f);

    // After the load stops the replicas must agree.
    (s.consistent, s.consistent_nodes) = check_consistent(&p.nodes).await;
    std::fs::write(p.out.join("summary.json"), serde_json::to_string_pretty(&s).unwrap()).unwrap();
    std::fs::write(p.out.join("nodes_after.json"), serde_json::to_string_pretty(&after).unwrap()).unwrap();
    if !samples.is_empty() {
        let mut f = std::io::BufWriter::new(std::fs::File::create(p.out.join("nodes_timeline.csv")).unwrap());
        // `state` replaces Raft's `role` column: silent, syncing (not caught up) or ready.
        writeln!(f, "t_ms,node,state,queue,cost,cpu_centis,rss_kb,log_bytes,applied,base_index,requests_kept,requests_open,incidents,resources,chosen_upto,silent,ready,eligible").unwrap();
        for (t, n) in &samples {
            writeln!(
                f,
                "{t:.0},{},{},{},{:.4},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                n.id,
                if n.silent {
                    "silent"
                } else if !n.ready {
                    "syncing"
                } else {
                    "ready"
                },
                n.queue_len,
                n.cost as f64 / 1e6,
                n.cpu_centis,
                n.rss_kb,
                n.log_bytes,
                n.applied,
                n.base_index,
                n.requests_kept,
                n.requests_open,
                n.incidents,
                n.resources,
                n.chosen_upto,
                n.silent as u8,
                n.ready as u8,
                // The nodes this node's replica lets bid, e.g. "13"; a silent node's view is stale,
                // so read another peer's row to see when a returning node is eligible again.
                n.eligible.iter().map(|e| e.to_string()).collect::<String>()
            )
            .unwrap();
        }
    }
    s
}

/// Users allowed to send at `t` seconds after the warm-up under a ramp (the first step also
/// applies to the warm-up).
fn active_users(ramp: &[(f64, usize)], t: f64, all: usize) -> usize {
    match ramp.iter().rev().find(|(at, _)| *at <= t).or(ramp.first()) {
        Some((_, n)) => (*n).min(all),
        None => all,
    }
}

/// `S:N:X:MS,...` as (at, node, delay_ms, duration_ms).
fn parse_slow_plan(items: &[String], nodes: usize) -> Vec<(f64, usize, u64, u64)> {
    items
        .iter()
        .map(|item| {
            let f: Vec<&str> = item.split(':').collect();
            let parsed = (f.len() == 4).then(|| Some((f[0].parse().ok()?, f[1].parse().ok()?, f[2].parse().ok()?, f[3].parse().ok()?))).flatten();
            match parsed {
                Some(x) if (1..=nodes).contains(&x.1) => x,
                _ => {
                    eprintln!("--slow-plan entries are AT:NODE:DELAY_MS:DURATION_MS with a node between 1 and {nodes}; got {item}");
                    std::process::exit(2)
                }
            }
        })
        .collect()
}

/// `S:U,...` as (at, users), sorted by time.
fn parse_ramp(items: &[String]) -> Vec<(f64, usize)> {
    let mut ramp: Vec<(f64, usize)> = items
        .iter()
        .map(|item| {
            item.split_once(':').and_then(|(a, u)| Some((a.parse().ok()?, u.parse().ok()?))).unwrap_or_else(|| {
                eprintln!("--ramp entries are SECONDS:USERS; got {item}");
                std::process::exit(2)
            })
        })
        .collect();
    ramp.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    ramp
}

/// 0 = finished before the fault began, 1 = open at some moment of it, 2 = started after it ended.
fn fault_phase(start: f64, end: f64, fault_from: f64, fault_to: f64) -> u8 {
    if end < fault_from {
        0
    } else if start >= fault_to {
        2
    } else {
        1
    }
}

/// Time from the start of the fault to the first answer for a request that was open at that
/// moment and was answered as a later attempt (it had to be given to another worker).
fn first_reassigned_done(requests: impl Iterator<Item = (f64, f64, u32)>, fault_from: f64) -> Option<f64> {
    requests.filter(|(start, end, attempt)| *attempt > 1 && *start <= fault_from && *end >= fault_from).map(|(_, end, _)| end - fault_from).min_by(|a, b| a.partial_cmp(b).unwrap())
}

/// Mean over the samples of (longest queue - shortest queue) among the nodes sampled together.
fn queue_spread(samples: &[(f64, NodeStatus)]) -> f64 {
    let mut spreads = Vec::new();
    let mut i = 0;
    while i < samples.len() {
        let group: Vec<u32> = samples[i..].iter().take_while(|s| s.0 == samples[i].0).map(|s| s.1.queue_len).collect();
        spreads.push((group.iter().max().unwrap() - group.iter().min().unwrap()) as f64);
        i += group.len();
    }
    if spreads.is_empty() {
        0.0
    } else {
        spreads.iter().sum::<f64>() / spreads.len() as f64
    }
}

/// Longest time without a completion between `from` and `to`, given sorted completion times.
fn longest_gap(from: f64, to: f64, done: &[f64]) -> f64 {
    let mut gap = 0.0f64;
    let mut last = from;
    for t in done.iter().copied().filter(|t| *t >= from).chain(std::iter::once(to.max(from))) {
        gap = gap.max(t - last);
        last = t;
    }
    gap
}

/// Whether the replicas hold identical state, and how many were compared. All nodes are given a
/// few seconds to become ready; after that, two that agree are accepted and the count shows it.
async fn check_consistent(nodes: &[String]) -> (Option<bool>, usize) {
    for i in 0..150 {
        let st: Vec<NodeStatus> = cluster_status(nodes).await.into_iter().flatten().filter(|s| !s.silent && s.ready).collect();
        let enough = st.len() == nodes.len() || (i >= 50 && st.len() >= 2);
        if enough && st.iter().all(|s| s.applied == st[0].applied) {
            return (Some(st.iter().all(|s| s.state_hash == st[0].state_hash)), st.len());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (None, 0)
}

fn print_summary(s: &RunSummary) {
    println!(
        "{:<22} users={:<4} {:>8.1} req/s  mean {:>7.2} ms  p50 {:>7.2}  p95 {:>7.2}  p99 {:>7.2}  fail {}  shares {}  fairness {:.3}",
        s.label,
        s.users,
        s.throughput,
        s.latency_ms.mean,
        s.latency_ms.p50,
        s.latency_ms.p95,
        s.latency_ms.p99,
        s.failed,
        s.share_by_worker.values().map(|x| format!("{:.2}", x)).collect::<Vec<_>>().join("/"),
        s.fairness
    );
    if let (Some(node), Some(gap)) = (s.fault_node, s.max_gap_ms) {
        println!(
            "    fault: node {node} silent {} ms; longest gap {:.0} ms; p99 before/during/after {:.1}/{:.1}/{:.1} ms; reassigned {}; recovery {} ms",
            s.fault_ms.unwrap_or(0),
            gap,
            s.before_fault_ms.as_ref().map_or(0.0, |x| x.p99),
            s.during_fault_ms.as_ref().map_or(0.0, |x| x.p99),
            s.after_fault_ms.as_ref().map_or(0.0, |x| x.p99),
            s.reassignments,
            s.last_recovery_ms
        );
    }
    if s.consistent == Some(false) {
        println!("    WARNING: replicas diverged");
    }
    if let Some(d) = &s.directory {
        println!("    {d}");
    }
    if s.late_bids + s.not_taken + s.rebids_suspicion + s.take_resends > 0 || s.dir_clients > 0 {
        println!(
            "    direct: late bids {} (stopped {}), already taken {}, rebids on suspicion {} (wrong suspicions {}), cancelled {}; client: not taken {}, Take re-sent {}, unacknowledged {}; log lag up to {} ms, conflicts {}",
            s.late_bids,
            s.late_bid_stops,
            s.already_taken,
            s.rebids_suspicion,
            s.wrong_suspicions,
            s.jobs_cancelled,
            s.not_taken,
            s.take_resends,
            s.take_unacked,
            s.log_lag_ms,
            s.accept_conflicts
        );
    }
    if s.presumed_aborts + s.takes_refused > 0 {
        println!(
            "    presumed abort: {} plans given up ({} released, {} taken first), {} Takes refused, {} retries started a new attempt",
            s.presumed_aborts, s.aborts_released, s.aborts_overruled, s.takes_refused, s.retries_after_abort
        );
    }
    if let Some(p) = &s.peers {
        print!("    ");
        peers::print(p);
    }
}

/// Whether `--silence-node`, `--burn-node` or `--slow-node` names something that exists.
fn node_target_ok(value: &str, nodes: usize, names: &[&str]) -> bool {
    names.contains(&value) || value.parse::<usize>().map_or(false, |n| (1..=nodes).contains(&n))
}

fn params(args: &Args, nodes: Vec<String>) -> Params {
    let label = args.string("label", "run");
    // A node number that does not exist would otherwise stop the run at the moment of the injection.
    if args.get("silence-node") == Some("leader") {
        eprintln!("--silence-node leader: this build has no coordinator (the shared log has no leader); use a node number, worker or any");
        std::process::exit(2);
    }
    if args.has("transfer-at") {
        eprintln!("--transfer-at belongs to the Raft build (tag raft-final): the shared log has no coordinator to hand over");
        std::process::exit(2);
    }
    for (key, names) in [("silence-node", &["worker", "any"][..]), ("burn-node", &[]), ("slow-node", &[])] {
        if let Some(v) = args.get(key) {
            if !node_target_ok(v, nodes.len(), names) {
                eprintln!("--{key} must be a node number between 1 and {}{}", nodes.len(), if names.is_empty() { "" } else { ", or worker or any" });
                std::process::exit(2);
            }
        }
    }
    let silence = args.get("silence-at").map(|at| (at.parse().expect("silence-at"), args.string("silence-node", "worker"), args.num("silence-ms", 10_000)));
    let burn = args.get("burn-at").map(|at| (at.parse().expect("burn-at"), args.num("burn-node", 1usize), args.num("burn-threads", 4u32), args.num("burn-ms", 20_000u64)));
    let mut slow: Vec<_> = args.get("slow-at").map(|at| (at.parse().expect("slow-at"), args.num("slow-node", 1usize), args.num("slow-delay-ms", 50u64), args.num("slow-ms", 20_000u64))).into_iter().collect();
    slow.extend(parse_slow_plan(&args.list("slow-plan"), nodes.len()));
    let ramp = parse_ramp(&args.list("ramp"));
    // Under a ramp the run starts as many users as its largest step needs.
    let users = ramp.iter().map(|r| r.1).max().unwrap_or(0).max(args.num("users", if ramp.is_empty() { 20 } else { 0 }));
    let dir = (args.num::<usize>("resource-clients", 0) > 0).then(|| DirLoad {
        resource_clients: args.num("resource-clients", 0),
        listen: args.string("claims-listen", "127.0.0.1:0"),
        advertise: args.get("claims-advertise").map(|a| a.to_string()),
        heartbeat_ms: args.num("dir-heartbeat-ms", 2_000),
    });
    // In directory mode resources come from resource clients, so users offer none to the cloud.
    let offer_ratio = if dir.is_some() { 0.0 } else { args.num("offer-ratio", 0.05) };
    Params {
        nodes,
        users,
        duration_s: args.num("duration", 20.0),
        requests: args.get("requests").map(|v| v.parse().expect("requests")),
        warmup_s: args.num("warmup", 2.0),
        think_ms: args.num("think-ms", 0.0),
        offer_ratio,
        resources: args.num("resources", 4_000),
        transports: args.num("transports", 8),
        client_tag: args.num("client-tag", 0),
        seed: args.num("seed", 1),
        timeout_ms: args.num("timeout-ms", 1_000),
        out: PathBuf::from(args.string("out", &format!("results/{label}"))),
        label,
        silence,
        burn,
        slow,
        ramp,
        chaos: (args.num::<f64>("chaos-drop", 0.0).clamp(0.0, 100.0), args.num::<f64>("chaos-dup", 0.0).clamp(0.0, 100.0)),
        sample_ms: args.num("sample-ms", 0),
        cut: args.get("cut-at").map(|at| (at.parse().expect("cut-at"), args.num("cut-ms", 5_000u64))),
        offline: args.get("offline-at").map(|at| {
            if dir.is_none() {
                eprintln!("--offline-at needs directory mode (--resource-clients N)");
                std::process::exit(2);
            }
            (at.parse().expect("offline-at"), args.num("offline-ms", 10_000u64), args.num::<f64>("offline-share", 0.1).clamp(0.0, 1.0))
        }),
        peers: peers::PeerLoad::from_args(args).map(|pl| {
            if dir.is_none() {
                eprintln!("--peers needs directory mode (--resource-clients N)");
                std::process::exit(2);
            }
            pl
        }),
        dir,
    }
}

async fn configure(args: &Args, nodes: &[String]) {
    let policy = args.get("policy").map(|p| p.parse::<Policy>().expect("policy"));
    let effort = args.get("effort").map(|e| e.parse::<u32>().expect("effort"));
    if policy.is_some() || effort.is_some() {
        wait_for_cluster(nodes).await;
        set_config(nodes, |c| {
            if let Some(p) = policy {
                c.policy = p;
            }
            if let Some(e) = effort {
                c.plan_effort = e;
            }
        })
        .await;
    }
}

fn append_csv(path: &Path, header: &str, line: &str) {
    let new = !path.exists();
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
    if new {
        writeln!(f, "{header}").unwrap();
    }
    writeln!(f, "{line}").unwrap();
}

/// The columns both designs share keep their names and places; the Raft-only `elections`,
/// `leader_changes` and `coordinator_gap_ms` are gone, and the shared log's counters are at the end.
/// `vote_msgs` counts Paxos phase 1 and `append_msgs` phase 2, learning and catch-up (D74). The
/// directory's claim counters come last (D82); they are 0 in cloud mode.
const RUN_HEADER: &str = "label,policy,effort,users,run,seed,throughput,mean_ms,p50_ms,p95_ms,p99_ms,failed,share1,share2,share3,fairness,vote_msgs,append_msgs,bid_msgs,reassignments,conflicts,retried,duplicates,max_gap_ms,recovery_ms,consistent,bid_bytes,vote_bytes,append_bytes,fault_ms,p99_during_fault_ms,completed,slow_fsyncs,fsync_ms,recovery_entries,recovered,consistent_nodes,answered_late,unmet_plans,bid_age_ms,first_reassigned_done_ms,cpu_cores,rss_mb,queue_spread,chaos_dropped,chaos_duplicated,proposals,slots_lost,paxos_rejects,gap_fills,catchup_slots,catchup_snapshots,dir_clients,claim_rounds,claim_held,claim_failed,refused_stale,refused_contest,claim_replans,claim_escalations,claim_not_accepted,claim_too_late,late_acceptances,claim_ms,late_bids,late_bid_stops,already_taken,rebids_suspicion,wrong_suspicions,jobs_cancelled,accept_conflicts,not_taken,take_resends,take_unacked,log_lag_ms";

fn run_line(s: &RunSummary, run: usize) -> String {
    let sh: Vec<f64> = s.share_by_worker.values().copied().collect();
    format!(
        "{},{},{},{},{},{},{:.2},{:.3},{:.3},{:.3},{:.3},{},{:.4},{:.4},{:.4},{:.4},{},{},{},{},{},{},{},{:.1},{},{},{},{},{},{},{:.3},{},{},{:.2},{},{},{},{},{},{:.3},{:.1},{:.3},{:.1},{:.3},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{:.3},{},{},{},{},{},{},{},{},{},{},{}",
        s.label,
        s.policy,
        s.plan_effort,
        s.users,
        run,
        s.seed,
        s.throughput,
        s.latency_ms.mean,
        s.latency_ms.p50,
        s.latency_ms.p95,
        s.latency_ms.p99,
        s.failed,
        sh.first().copied().unwrap_or(0.0),
        sh.get(1).copied().unwrap_or(0.0),
        sh.get(2).copied().unwrap_or(0.0),
        s.fairness,
        s.vote_msgs,
        s.append_msgs,
        s.bid_msgs,
        s.reassignments,
        s.conflicts,
        s.retried,
        s.duplicate_replies,
        s.max_gap_ms.unwrap_or(0.0),
        s.last_recovery_ms,
        s.consistent.map_or("unknown", |c| if c { "yes" } else { "NO" }),
        s.bid_bytes,
        s.vote_bytes,
        s.append_bytes,
        s.fault_ms.unwrap_or(0),
        s.during_fault_ms.as_ref().map_or(0.0, |x| x.p99),
        s.completed,
        s.slow_fsyncs,
        s.fsync_ms,
        s.last_recovery_entries,
        s.recovered as u8,
        s.consistent_nodes,
        s.answered_late,
        s.unmet_plans,
        s.bid_age_ms,
        s.first_reassigned_done_ms.unwrap_or(0.0),
        s.cpu_cores,
        s.rss_mb,
        s.queue_spread,
        s.chaos_dropped,
        s.chaos_duplicated,
        s.proposals,
        s.slots_lost,
        s.paxos_rejects,
        s.gap_fills,
        s.catchup_slots,
        s.catchup_snapshots,
        s.dir_clients,
        s.claim_rounds,
        s.claim_held,
        s.claim_failed,
        s.refused_stale,
        s.refused_contest,
        s.claim_replans,
        s.claim_escalations,
        s.claim_not_accepted,
        s.claim_too_late,
        s.late_acceptances,
        s.claim_ms,
        s.late_bids,
        s.late_bid_stops,
        s.already_taken,
        s.rebids_suspicion,
        s.wrong_suspicions,
        s.jobs_cancelled,
        s.accept_conflicts,
        s.not_taken,
        s.take_resends,
        s.take_unacked,
        s.log_lag_ms
    ) + &format!(",{},{},{},{},{}", s.presumed_aborts, s.aborts_released, s.aborts_overruled, s.takes_refused, s.retries_after_abort)
        + &peers::run_columns(s.peers.as_ref())
}

/// `RUN_HEADER`, then the columns of presumed abort (design log D150) and of the Phase 2 workload
/// (D152), last, so that the columns before keep their places.
fn run_header() -> String {
    format!("{RUN_HEADER},presumed_aborts,aborts_released,aborts_overruled,takes_refused,retries_after_abort,{}", peers::RUN_COLUMNS)
}

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    let mut nodes = args.list("nodes");
    if nodes.is_empty() {
        nodes = vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into(), "127.0.0.1:7003".into()];
    }
    match args.positional.first().map(|s| s.as_str()) {
        Some("seed") => {
            wait_for_cluster(&nodes).await;
            let n = args.num("resources", 2_000u64);
            seed(&nodes, n, args.num("seed", 1)).await;
            println!("offered {n} resources");
        }
        Some("run") => {
            configure(&args, &nodes).await;
            let p = params(&args, nodes);
            let s = run_once(&p).await;
            print_summary(&s);
            // One line per run in a shared file makes repeated runs easy to aggregate.
            if let Some(parent) = p.out.parent() {
                append_csv(&parent.join("runs.csv"), &run_header(), &run_line(&s, args.num("run", 1)));
            }
        }
        Some("worlds") => match peers::merge(&args.positional[1..]) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        },
        Some("aggregate") => aggregate(&PathBuf::from(args.string("in", "results/runs.csv"))),
        Some("crash") => {
            wait_for_cluster(&nodes).await;
            let listen = args.string("claims-listen", "127.0.0.1:0");
            let ok = crash::run(&nodes, args.num("resource-clients", 30), args.flag("late-take"), args.num("zone", 5), &listen, args.get("claims-advertise")).await;
            if !ok {
                std::process::exit(1);
            }
        }
        Some("sweep") => {
            configure(&args, &nodes).await;
            let base = params(&args, nodes);
            let runs: usize = args.num("runs", 5);
            let users: Vec<usize> = args.list("users").iter().map(|u| u.parse().expect("users")).collect();
            std::fs::create_dir_all(&base.out).unwrap();
            let mut agg = std::fs::File::create(base.out.join("sweep_summary.csv")).unwrap();
            writeln!(agg, "label,users,runs,throughput,throughput_ci,mean_ms,mean_ci,p50_ms,p50_ci,p95_ms,p95_ci,p99_ms,p99_ci,fairness,fairness_ci,failed").unwrap();
            for u in users {
                let mut all = Vec::new();
                for r in 1..=runs {
                    let mut p = base.clone();
                    p.users = u;
                    p.seed = base.seed + r as u64;
                    p.out = base.out.join(format!("u{u}_r{r}"));
                    let s = run_once(&p).await;
                    print_summary(&s);
                    append_csv(&base.out.join("runs.csv"), &run_header(), &run_line(&s, r));
                    all.push(s);
                }
                let col = |f: &dyn Fn(&RunSummary) -> f64| ci95(&all.iter().map(f).collect::<Vec<f64>>());
                let (t, tc) = col(&|s| s.throughput);
                let (m, mc) = col(&|s| s.latency_ms.mean);
                let (p50, p50c) = col(&|s| s.latency_ms.p50);
                let (p95, p95c) = col(&|s| s.latency_ms.p95);
                let (p99, p99c) = col(&|s| s.latency_ms.p99);
                let (fa, fac) = col(&|s| s.fairness);
                let failed: u64 = all.iter().map(|s| s.failed).sum();
                writeln!(agg, "{},{u},{runs},{t:.2},{tc:.2},{m:.3},{mc:.3},{p50:.3},{p50c:.3},{p95:.3},{p95c:.3},{p99:.3},{p99c:.3},{fa:.4},{fac:.4},{failed}", base.label)
                    .unwrap();
                println!("  => users={u}: {t:.1} ± {tc:.1} req/s, p99 {p99:.2} ± {p99c:.2} ms (95% CI over {runs} runs)");
            }
        }
        _ => {
            eprint!("{USAGE}{}{}", crash::USAGE, peers::PeerLoad::usage());
            std::process::exit(2);
        }
    }
    if !rescuemesh::trace::flush(Duration::from_secs(2)) { eprintln!("request trace flush timed out; retained trace may be incomplete"); }
}

/// Group the runs in a `runs.csv` by (label, users) and report mean and 95%
/// confidence half-width of every numeric column. Each run is one sample.
fn aggregate(path: &Path) {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| {
        eprintln!("cannot read {}: {e}", path.display());
        std::process::exit(1)
    });
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap_or("").split(',').collect();
    let col = |name: &str| header.iter().position(|h| *h == name).expect("column");
    let (c_label, c_users) = (col("label"), col("users"));
    let skip = ["label", "policy", "effort", "users", "run", "seed", "consistent"];
    let metrics: Vec<usize> = (0..header.len()).filter(|i| !skip.contains(&header[*i])).collect();
    let mut groups: BTreeMap<(String, u64), Vec<Vec<f64>>> = BTreeMap::new();
    let mut inconsistent = 0;
    let mut skipped = 0;
    for line in lines {
        let f: Vec<&str> = line.split(',').collect();
        if f.len() != header.len() {
            // Written by a version with different columns.
            skipped += 1;
            continue;
        }
        if f[col("consistent")] == "NO" {
            inconsistent += 1;
        }
        let key = (f[c_label].to_string(), f[c_users].parse().unwrap_or(0));
        groups.entry(key).or_default().push(metrics.iter().map(|i| f[*i].parse().unwrap_or(0.0)).collect());
    }
    let out = path.with_file_name("aggregate.csv");
    let mut w = std::fs::File::create(&out).unwrap();
    let mut head = vec!["label".to_string(), "users".to_string(), "runs".to_string()];
    for i in &metrics {
        head.push(header[*i].to_string());
        head.push(format!("{}_ci", header[*i]));
    }
    writeln!(w, "{}", head.join(",")).unwrap();
    for ((label, users), rows) in &groups {
        let mut line = vec![label.clone(), users.to_string(), rows.len().to_string()];
        for m in 0..metrics.len() {
            let (mean, half) = ci95(&rows.iter().map(|r| r[m]).collect::<Vec<f64>>());
            line.push(format!("{mean:.4}"));
            line.push(format!("{half:.4}"));
        }
        writeln!(w, "{}", line.join(",")).unwrap();
    }
    println!("{} groups written to {}", groups.len(), out.display());
    if inconsistent > 0 {
        println!("WARNING: {inconsistent} runs ended with diverged replicas");
    }
    if skipped > 0 {
        println!("WARNING: {skipped} lines did not match the header and were left out");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longest_gap_covers_the_whole_window() {
        // Steady completions: the gap is the widest spacing.
        assert_eq!(longest_gap(1_000.0, 2_000.0, &[1_100.0, 1_200.0, 1_500.0, 1_900.0]), 400.0);
        // The wait for the first completion after the fault counts.
        assert_eq!(longest_gap(1_000.0, 2_000.0, &[1_700.0, 1_800.0, 1_950.0]), 700.0);
        // So does an outage that lasts to the end of the run...
        assert_eq!(longest_gap(1_000.0, 5_000.0, &[1_100.0, 1_200.0]), 3_800.0);
        // ...and one with no completion at all.
        assert_eq!(longest_gap(1_000.0, 5_000.0, &[]), 4_000.0);
        // Completions before the fault are not part of it.
        assert_eq!(longest_gap(1_000.0, 2_000.0, &[100.0, 900.0, 1_400.0]), 600.0);
    }

    #[test]
    fn a_request_caught_by_the_fault_belongs_to_it() {
        let (from, to) = (4_000.0, 12_000.0);
        assert_eq!(fault_phase(1_000.0, 1_050.0, from, to), 0);
        assert_eq!(fault_phase(3_990.0, 4_300.0, from, to), 1, "started just before, answered after failover");
        assert_eq!(fault_phase(5_000.0, 5_040.0, from, to), 1);
        assert_eq!(fault_phase(11_990.0, 12_500.0, from, to), 1, "still open when the node returns");
        assert_eq!(fault_phase(12_000.0, 12_030.0, from, to), 2);
    }

    #[test]
    fn a_node_to_inject_into_must_exist() {
        assert!(node_target_ok("worker", 3, &["worker", "any"]));
        assert!(node_target_ok("any", 3, &["worker", "any"]));
        assert!(!node_target_ok("leader", 3, &["worker", "any"]), "there is no coordinator to silence");
        assert!(node_target_ok("3", 3, &[]));
        for bad in ["0", "4", "leader", "-1", "x"] {
            assert!(!node_target_ok(bad, 3, &[]), "{bad}");
        }
    }

    #[test]
    fn the_first_reassigned_completion_is_measured_from_the_fault() {
        let fault = 4_000.0;
        let requests = vec![
            (3_900.0, 3_950.0, 1), // finished before the fault
            (3_990.0, 4_020.0, 1), // open at the fault, answered by its first worker
            (3_980.0, 4_700.0, 2), // open at the fault, reassigned
            (3_995.0, 4_450.0, 2), // open at the fault, reassigned, answered first
            (4_100.0, 4_200.0, 2), // started after the fault began: not "in flight" at the fault
        ];
        assert_eq!(first_reassigned_done(requests.into_iter(), fault), Some(450.0));
        assert_eq!(first_reassigned_done(vec![(3_990.0, 4_020.0, 1)].into_iter(), fault), None, "nothing had to be reassigned");
    }

    #[test]
    fn queue_spread_compares_nodes_sampled_together() {
        let at = |t: f64, queue_len: u32| (t, NodeStatus { queue_len, ..NodeStatus::default() });
        // First sample: queues 0, 4, 1 (spread 4). Second: 2, 2, 2 (spread 0).
        let samples = vec![at(0.0, 0), at(0.0, 4), at(0.0, 1), at(1_000.0, 2), at(1_000.0, 2), at(1_000.0, 2)];
        assert_eq!(queue_spread(&samples), 2.0);
        assert_eq!(queue_spread(&[]), 0.0);
    }

    #[test]
    fn a_ramp_sets_the_active_users_by_time() {
        let ramp = parse_ramp(&["10:32".into(), "0:4".into(), "20:8".into()]);
        assert_eq!(ramp, vec![(0.0, 4), (10.0, 32), (20.0, 8)]);
        assert_eq!(active_users(&ramp, -1.0, 32), 4, "the first step covers the warm-up");
        assert_eq!(active_users(&ramp, 9.9, 32), 4);
        assert_eq!(active_users(&ramp, 10.0, 32), 32);
        assert_eq!(active_users(&ramp, 25.0, 32), 8);
        assert_eq!(active_users(&[], 5.0, 16), 16, "no ramp: everyone");
    }

    #[test]
    fn a_slow_plan_lists_each_period() {
        let plan = parse_slow_plan(&["2:1:60:8000".into(), "12:3:30:5000".into()], 3);
        assert_eq!(plan, vec![(2.0, 1, 60, 8000), (12.0, 3, 30, 5000)]);
    }

    #[test]
    fn a_run_line_has_one_value_per_column() {
        let s = RunSummary { label: "x".into(), policy: "Metric".into(), ..RunSummary::default() };
        assert_eq!(run_line(&s, 1).split(',').count(), run_header().split(',').count());
        // With the Phase 2 workload too, and the columns before it keep their places.
        let with = RunSummary { peers: Some(peers::PeerSummary::default()), ..s };
        assert_eq!(run_line(&with, 1).split(',').count(), run_header().split(',').count());
        assert!(run_header().starts_with(RUN_HEADER));
    }

    #[test]
    fn the_workload_is_reproducible_from_its_seed() {
        let gen = |seed| {
            let mut rng = SplitMix64::new(seed);
            (0..50)
                .map(|_| {
                    let i = gen_incident(&mut rng, 1);
                    (i.category, i.zone, i.severity)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(gen(7), gen(7));
        assert_ne!(gen(7), gen(8));
        let mut rng = SplitMix64::new(1);
        assert!((0..200).all(|_| {
            let i = gen_incident(&mut rng, 1);
            (1..=5).contains(&i.severity) && i.zone < ZONES
        }));
    }
}
