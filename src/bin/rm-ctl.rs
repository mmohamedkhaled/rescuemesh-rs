//! Control tool for a running cluster: inspect state, inject faults and load,
//! and change the shared configuration.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rescuemesh::client::{admin, dir_query_at, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, Filter, Query, Row};
use rescuemesh::directory::watch::SubEvent;
use rescuemesh::types::*;
use rescuemesh::util::Args;

const USAGE: &str = "\
rm-ctl [--nodes a:p,b:p,c:p] <command>

  status                         one line per node
  watch [--interval MS]          repeat status
  check                          verify that caught-up nodes hold identical state, and in directory
                                 mode that their records of which plan was taken agree
  direct                         directory mode without the log: candidates, suspicions, late bids,
                                 Take messages, outcomes known, and the log's backlog, per node
  json                           full status of every node as JSON
  silence --node N --ms D        node N ignores all traffic for D ms
  burn --node N --threads T --ms D   artificial CPU load on node N
  slow --node N --delay-ms X --ms D  node N takes X ms longer per plan for D ms
  fault [--victim N] [--ms D]    ask the peers to agree on a node to silence
  chaos --drop PCT --dup PCT --ms D  every node drops / duplicates that share of its peer messages for D ms
  config [--policy metric|static|random] [--effort N] [--bucket F] [--lease-ms N]
         [--weights q,c,d,s,b,r] [--work-timeout MS] [--max-queue N]
         [--fault-period MS] [--fault-max MS] [--retain-ms MS]
  dir status                     each node's directory copy and its workers' claims
  dir query [--zone Z] [--kind K] [--listening Z] [--node N]
                                 who is online (in zone Z, providing kind K, subscribed to zone Z)
  dir check                      verify that the directory copies hold the same rows (same hash)
  dir subs                       each node's client subscriptions, lists and pushes, changes-since reads
  dir watch [--zone Z] [--kind K] [--listening Z] [--secs S]
                                 subscribe on every node and print each change once, as it arrives
  changes [--since N] [--zone Z,...] [--client C]
                                 incidents changed in the shared log after index N, with their plans
  reconciling                    each node's open contests (items Reconciling), the incidents they name,
                                 and whether the nodes agree (design log D133)
";

fn nodes(args: &Args) -> Vec<String> {
    let n = args.list("nodes");
    if n.is_empty() {
        vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into(), "127.0.0.1:7003".into()]
    } else {
        n
    }
}

fn pct(x: u32) -> String {
    format!("{:.2}", x as f64 / 1e6)
}

async fn print_status(addrs: &[String]) -> Vec<Option<NodeStatus>> {
    println!(
        "{:<4} {:>9} {:>9} {:>6} {:<7} {:>5} {:>6}  {:<9} {:>9} {:>9} {:>6} {:>5}",
        "node", "chosen", "applied", "queue", "state", "cost", "cpu", "eligible", "assigned", "done", "lost", "gaps"
    );
    let mut all = Vec::new();
    for (i, a) in addrs.iter().enumerate() {
        let s = status(a).await;
        match &s {
            None => println!("{:<4} unreachable ({a})", i + 1),
            Some(s) => {
                let state = if s.silent {
                    "SILENT"
                } else if s.amnesic {
                    "amnesic"
                } else if !s.ready {
                    "syncing"
                } else {
                    "ready"
                };
                let assigned = s.assigned_by_node.iter().find(|x| x.0 == s.id).map_or(0, |x| x.1);
                let done = s.completed_by_node.iter().find(|x| x.0 == s.id).map_or(0, |x| x.1);
                println!(
                    "{:<4} {:>9} {:>9} {:>6} {:<7} {:>5} {:>6}  {:<9} {:>9} {:>9} {:>6} {:>5}",
                    s.id,
                    s.chosen_upto,
                    s.applied,
                    s.queue_len,
                    state,
                    pct(s.cost),
                    pct(s.components[W_CPU]),
                    format!("{:?}", s.eligible),
                    assigned,
                    done,
                    s.slots_lost,
                    s.gap_fills
                );
            }
        }
        all.push(s);
    }
    // Every frame each server read and wrote, and the P2P frames that reached it, which should stay
    // 0 (design log D104).
    for s in all.iter().flatten() {
        let ((ni, bi), (no, bo), (np, _)) = (s.sent.wire_in, s.sent.wire_out, s.sent.p2p_in);
        println!("node {}: wire in {ni} frames / {bi} B, wire out {no} frames / {bo} B, P2P frames received {np}", s.id);
    }
    all
}

fn target(args: &Args, addrs: &[String]) -> String {
    let n: usize = args.num("node", 0);
    if n == 0 || n > addrs.len() {
        eprintln!("--node must be between 1 and {}", addrs.len());
        std::process::exit(2);
    }
    addrs[n - 1].clone()
}

async fn send(addr: &str, req: AdminReq) {
    match admin(addr, req).await {
        Ok(AdminResp::Ok) => println!("ok"),
        Ok(AdminResp::Err(e)) => {
            eprintln!("refused: {e}");
            std::process::exit(1);
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("cannot reach {addr}: {e}");
            std::process::exit(1);
        }
    }
}

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    let addrs = nodes(&args);
    match args.positional.first().map(|s| s.as_str()) {
        Some("status") => {
            print_status(&addrs).await;
        }
        Some("watch") => loop {
            print_status(&addrs).await;
            println!();
            tokio::time::sleep(Duration::from_millis(args.num("interval", 1000))).await;
        },
        Some("json") => {
            let mut all = Vec::new();
            for a in &addrs {
                all.push(status(a).await);
            }
            println!("{}", serde_json::to_string_pretty(&all).unwrap());
        }
        Some("check") => {
            // Hashes are comparable only at the same applied index, so poll until the nodes line up.
            for _ in 0..50 {
                let mut st = Vec::new();
                for a in &addrs {
                    if let Some(s) = status(a).await {
                        if !s.silent {
                            st.push(s);
                        }
                    }
                }
                if st.len() >= 2 && st.len() == addrs.len() && st.iter().all(|s| s.applied == st[0].applied) {
                    let same = st.iter().all(|s| s.state_hash == st[0].state_hash);
                    for s in &st {
                        println!("node {} applied {} hash {:016x}", s.id, s.applied, s.state_hash);
                    }
                    println!("{}", if same { "CONSISTENT" } else { "DIVERGED" });
                    // Directory mode: each server's own record of the plan the client took (design
                    // log D90). Requests not yet confirmed everywhere may differ; confirmed ones may not.
                    let outcomes_agree = if st.iter().any(|s| s.resource_source == "directory") { check_outcomes(&addrs).await } else { true };
                    std::process::exit(if same && outcomes_agree { 0 } else { 1 });
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            eprintln!("nodes did not reach a common applied index (still under load?)");
            std::process::exit(1);
        }
        Some("silence") => send(&target(&args, &addrs), AdminReq::Silence { duration_ms: args.num("ms", 10_000) }).await,
        Some("burn") => send(&target(&args, &addrs), AdminReq::Burn { threads: args.num("threads", 4), duration_ms: args.num("ms", 20_000) }).await,
        Some("slow") => send(&target(&args, &addrs), AdminReq::Slow { delay_ms: args.num("delay-ms", 50), duration_ms: args.num("ms", 20_000) }).await,
        Some("chaos") => {
            let permille = |key: &str| (args.num::<f64>(key, 0.0).clamp(0.0, 100.0) * 10.0) as u32;
            for a in &addrs {
                send(a, AdminReq::Chaos { drop_permille: permille("drop"), dup_permille: permille("dup"), duration_ms: args.num("ms", 10_000) }).await;
            }
        }
        Some("fault") => {
            let victim = args.get("victim").map(|v| v.parse::<NodeId>().expect("victim id"));
            let duration_ms = args.get("ms").map(|v| v.parse::<u64>().expect("ms"));
            // Any peer can propose the fault, but a silent one cannot pass it on, so ask one that
            // is caught up and not silent.
            let mut to = addrs[0].clone();
            for a in &addrs {
                if status(a).await.map_or(false, |s| !s.silent && s.ready) {
                    to = a.clone();
                    break;
                }
            }
            send(&to, AdminReq::Fault { victim, duration_ms }).await
        }
        Some("dir") => directory(&args, &addrs).await,
        Some("changes") => changes(&args, &addrs).await,
        Some("reconciling") => reconciling(&addrs).await,
        Some("direct") => print_direct(&addrs).await,
        Some("transfer") => {
            eprintln!("transfer belongs to the Raft build (tag raft-final): the shared log has no coordinator to hand over");
            std::process::exit(2);
        }
        Some("config") => {
            let Some(current) = first_config(&addrs).await else {
                eprintln!("no node reachable");
                std::process::exit(1)
            };
            let cfg = apply_config_args(&args, current);
            println!("{}", serde_json::to_string_pretty(&cfg).unwrap());
            for a in &addrs {
                if let Ok(AdminResp::Ok) = admin(a, AdminReq::SetConfig(cfg.clone())).await {
                    println!("ok");
                    return;
                }
            }
            eprintln!("no node accepted the change");
            std::process::exit(1);
        }
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    }
}

async fn directory(args: &Args, addrs: &[String]) {
    match args.positional.get(1).map(|s| s.as_str()) {
        Some("status") => {
            println!(
                "{:<4} {:<9} {:>6} {:<8} {:>16} {:>7} {:>7} {:>7} {:>6} {:>6} {:>8}  {:>6} {:>5} {:>6} {:>7} {:>5} {:>5}",
                "node", "source", "rows", "settled", "hash", "added", "changed", "expired", "left", "old", "restores", "rounds", "held", "failed", "refused", "late", "freed"
            );
            for (i, a) in addrs.iter().enumerate() {
                let Some(s) = status(a).await else {
                    println!("{:<4} unreachable ({a})", i + 1);
                    continue;
                };
                let (d, c) = (&s.dir, &s.claims);
                println!(
                    "{:<4} {:<9} {:>6} {:<8} {:016x} {:>7} {:>7} {:>7} {:>6} {:>6} {:>8}  {:>6} {:>5} {:>6} {:>7} {:>5} {:>5}",
                    s.id,
                    s.resource_source,
                    s.dir_rows,
                    if s.silent {
                        "SILENT"
                    } else if s.dir_settled {
                        "yes"
                    } else {
                        "no"
                    },
                    s.dir_hash,
                    d.added,
                    d.changed,
                    d.expired,
                    d.left,
                    d.old,
                    d.restores,
                    c.rounds,
                    c.held,
                    c.failed,
                    c.refused_held + c.refused_superseded + c.refused_unknown,
                    c.late_acceptances,
                    c.not_accepted
                );
            }
        }
        Some("query") => {
            let zone = args.get("zone").map(|z| z.parse().expect("zone"));
            let query = if let Some(z) = args.get("listening") {
                Query::Listening(z.parse().expect("listening zone"))
            } else {
                match args.get("kind") {
                    Some(k) => Query::WithCaps { caps: Caps::kind(kind_arg(k)), zone },
                    None => zone.map_or(Query::Online, Query::InZone),
                }
            };
            // One node's copy, or every node's, to compare them.
            let n: usize = args.num("node", 0);
            let asked: Vec<(usize, &String)> = addrs.iter().enumerate().filter(|(i, _)| n == 0 || *i + 1 == n).collect();
            let mut shown = false;
            for (i, a) in asked {
                match dir_query_at(a, query.clone()).await {
                    Ok(rows) => {
                        println!("node {}: {} rows", i + 1, rows.len());
                        if !shown {
                            shown = true;
                            for r in rows.iter().take(args.num("limit", 20)) {
                                let free: Vec<String> = r.resources.iter().map(|it| format!("{}:{:?}{}", it.item, it.kind, if it.available { "" } else { "(held)" })).collect();
                                println!("  {:>20} {:?} zone {:>3} v{}.{} {} {}", r.id, r.role, r.zone, r.incarnation, r.version, r.addr, free.join(" "));
                            }
                        }
                    }
                    Err(e) => println!("node {}: {e}", i + 1),
                }
            }
        }
        Some("check") => {
            // The copies agree once every update has reached all three; poll for a moment in which they do.
            let mut last = Vec::new();
            for _ in 0..50 {
                last = Vec::new();
                for a in addrs {
                    if let Some(s) = status(a).await {
                        if !s.silent {
                            last.push(s);
                        }
                    }
                }
                if last.len() >= 2 && last.iter().all(|s| s.dir_settled && s.dir_hash == last[0].dir_hash) {
                    for s in &last {
                        println!("node {} rows {} hash {:016x}", s.id, s.dir_rows, s.dir_hash);
                    }
                    println!("CONSISTENT");
                    std::process::exit(0);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            for s in &last {
                println!("node {} rows {} hash {:016x} settled {}", s.id, s.dir_rows, s.dir_hash, s.dir_settled);
            }
            println!("DIVERGED (or still changing)");
            std::process::exit(1);
        }
        Some("subs") => {
            println!("{:<4} {:<8} {:>6} {:>13} {:>8} {:>9} {:>8}", "node", "settled", "rows", "subscriptions", "lists", "notifies", "changes");
            for (i, a) in addrs.iter().enumerate() {
                match status(a).await {
                    Some(s) => println!(
                        "{:<4} {:<8} {:>6} {:>13} {:>8} {:>9} {:>8}",
                        s.id,
                        if s.silent { "SILENT" } else if s.dir_settled { "yes" } else { "no" },
                        s.dir_rows,
                        s.dir_subscribers,
                        s.dir_lists_sent,
                        s.dir_notifies_sent,
                        s.changes_answered
                    ),
                    None => println!("{:<4} unreachable ({a})", i + 1),
                }
            }
        }
        Some("watch") => watch_dir(args, addrs).await,
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    }
}

fn kind_arg(k: &str) -> ResourceKind {
    match ResourceKind::ALL.iter().find(|x| format!("{x:?}").eq_ignore_ascii_case(k)) {
        Some(kind) => *kind,
        None => {
            eprintln!("unknown kind {k}: one of {:?}", ResourceKind::ALL);
            std::process::exit(2)
        }
    }
}

fn row_line(r: &Row) -> String {
    let subs = if r.subscribed.is_empty() { String::new() } else { format!(" listens {:?}", r.subscribed) };
    format!("{} {:?} zone {} v{}.{} {}{}", r.id, r.role, r.zone, r.incarnation, r.version, r.addr, subs)
}

/// Subscribe on every node (design log D140) and print each change once, with the time since start.
async fn watch_dir(args: &Args, addrs: &[String]) {
    let filter = Filter {
        zone: args.get("zone").map(|z| z.parse().expect("zone")),
        caps: args.get("kind").map_or(Caps::NONE, |k| Caps::kind(kind_arg(k))),
        listening: args.get("listening").map(|z| z.parse().expect("listening zone")),
    };
    let client = Client::connect(addrs, ClientConfig::default());
    let mut sub = client.dir_subscribe(filter);
    let secs: u64 = args.num("secs", 0);
    let started = std::time::Instant::now();
    println!("watching {filter:?} on {} nodes{}", addrs.len(), if secs > 0 { format!(" for {secs} s") } else { String::new() });
    loop {
        let left = if secs > 0 { Duration::from_secs(secs).saturating_sub(started.elapsed()) } else { Duration::from_secs(3600) };
        if left.is_zero() {
            break;
        }
        let Ok(ev) = tokio::time::timeout(left, sub.recv()).await else { continue };
        let Some(ev) = ev else { break };
        let t = started.elapsed().as_secs_f64();
        match ev {
            SubEvent::Up(r) => println!("{t:>9.3}s  UP    {}", row_line(&r)),
            SubEvent::Down { id, key, why } => println!("{t:>9.3}s  DOWN  {id} v{}.{} {why:?}", key.0, key.1),
        }
    }
    let s = sub.stats();
    println!("view {} rows; lists {}, received {}, duplicates {}, up {}, down {}", sub.rows().len(), s.lists, s.received, s.duplicates, s.ups, s.downs);
}

/// The incidents changed in the shared log after an index (design log D142).
fn item_name(item: &Contested) -> String {
    match item {
        Contested::Resource(r) => format!("resource {}/{}", r.owner, r.item),
        Contested::Task(t) => format!("task {}#{}", t.incident, t.index),
    }
}

fn party_name(p: &Party) -> String {
    match p.claimer {
        rescuemesh::directory::msg::Claimer::Client(c) => format!("{} (client {c})", p.request),
        rescuemesh::directory::msg::Claimer::Server(n) => format!("{} (server {n})", p.request),
    }
}

/// Every node's open contests, and whether the nodes at the same applied index agree (design log D133).
async fn reconciling(addrs: &[String]) {
    let mut views = Vec::new();
    for (i, a) in addrs.iter().enumerate() {
        let Ok(AdminResp::Reconciling(v)) = admin(a, AdminReq::Reconciling).await else {
            println!("node {} unreachable ({a})", i + 1);
            continue;
        };
        println!("node {} applied {}: {} Reconciling, {} opened, {} closed, {} tasks held", i + 1, v.applied, v.open.len(), v.opened, v.closed, v.tasks_held);
        for r in &v.open {
            let losers: Vec<String> = r.losers.iter().map(party_name).collect();
            println!("  {:<22} contest {}.{}  held by {}  lost by {}", item_name(&r.item), r.id.epoch, r.id.n, party_name(&r.holder), losers.join(", "));
        }
        if !v.incidents.is_empty() {
            let ids: Vec<String> = v.incidents.iter().map(|id| id.to_string()).collect();
            println!("  incidents Reconciling: {}", ids.join(", "));
        }
        views.push(v);
    }
    let same_index = views.len() > 1 && views.iter().all(|v| v.applied == views[0].applied);
    if same_index {
        let agree = views.iter().all(|v| v.open == views[0].open && v.incidents == views[0].incidents);
        println!("{}", if agree { "AGREE" } else { "DIFFERENT" });
        std::process::exit(if agree { 0 } else { 1 });
    } else if views.len() > 1 {
        println!("nodes are at different applied indexes; run again to compare");
    }
}

async fn changes(args: &Args, addrs: &[String]) {
    let since: Index = args.num("since", 0);
    let zones: Vec<ZoneId> = args.list("zone").iter().map(|z| z.parse().expect("zone")).collect();
    let client = Client::connect(addrs, ClientConfig { timeout_ms: 500, max_timeout_ms: 2_000, deadline_ms: 10_000 });
    let seq = std::sync::atomic::AtomicU64::new(rescuemesh::util::now_us());
    match client.changes_since(args.num("client", 0xC7_1000), &seq, since, &zones).await {
        Ok(a) => {
            println!("{} incidents changed after index {since}; continue from {} (answered by node {} in {:.1} ms)", a.changes.len(), a.upto, a.replied_by, a.latency_us as f64 / 1000.0);
            for ch in a.changes.iter().take(args.num("limit", 50)) {
                let s = &ch.incident.spec;
                let outcome = ch.outcome.as_ref().map_or("no plan taken yet".to_string(), |o| format!("worker {} attempt {}, {} items", o.worker, o.attempt, o.plan.items.len()));
                println!("  at {:>7}  {}  {:?} zone {} severity {}  {:?}  {}", ch.changed_at, ch.incident.id, s.category, s.zone, s.severity, ch.incident.status, outcome);
            }
        }
        Err(e) => {
            eprintln!("no answer: {e:?}");
            std::process::exit(1);
        }
    }
}

/// Require every requested server and a complete matching retained inventory.
/// An agreeing intersection alone is insufficient after a crash or snapshot.
fn outcome_verdict(expected: usize, responded: usize, union: usize, everywhere: usize, different: usize) -> &'static str {
    if different != 0 {
        "OUTCOMES DIFFER"
    } else if responded != expected || everywhere != union {
        "OUTCOMES INCOMPLETE"
    } else {
        "OUTCOMES AGREE"
    }
}

async fn check_outcomes(addrs: &[String]) -> bool {
    let mut held: Vec<(usize, BTreeMap<RequestId, ConfirmedRow>)> = Vec::new();
    for (i, a) in addrs.iter().enumerate() {
        if let Ok(AdminResp::Confirmed(rows)) = admin(a, AdminReq::Confirmed).await {
            held.push((i + 1, rows.into_iter().map(|r| (r.request, r)).collect()));
        }
    }
    let mut differ = 0;
    let all: BTreeSet<RequestId> = held.iter().flat_map(|(_, m)| m.keys().copied()).collect();
    let mut everywhere = 0;
    for id in &all {
        let rows: Vec<&ConfirmedRow> = held.iter().filter_map(|(_, m)| m.get(id)).collect();
        if rows.len() == held.len() {
            everywhere += 1;
        }
        if rows.iter().any(|r| (r.worker, r.attempt, r.plan_hash) != (rows[0].worker, rows[0].attempt, rows[0].plan_hash)) {
            differ += 1;
            if differ <= 10 {
                println!("  {id}: {:?}", rows.iter().map(|r| (r.worker, r.attempt, format!("{:016x}", r.plan_hash))).collect::<Vec<_>>());
            }
        }
    }
    let counts: Vec<String> = held.iter().map(|(n, m)| format!("node {n} {}", m.len())).collect();
    println!("outcomes known: {}; on every node {everywhere}; recorded differently {differ}", counts.join(", "));
    let verdict = outcome_verdict(addrs.len(), held.len(), all.len(), everywhere, differ);
    println!("{verdict}");
    verdict == "OUTCOMES AGREE"
}

/// A list of node IDs as `1,2,3`, or `-` if empty (one field for awk).
fn ids(v: &[NodeId]) -> String {
    if v.is_empty() {
        "-".into()
    } else {
        v.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(",")
    }
}

async fn print_direct(addrs: &[String]) {
    println!(
        "{:<4} {:<10} {:<10} {:<6} {:>9} {:>6} {:>6} {:>6} {:>7} {:>6} {:>6} {:>7} {:>7} {:>6} {:>8} {:>7}",
        "node", "working", "suspects", "record", "confirmed", "late", "stops", "known", "rebids", "wrong", "cancel", "takes", "nottkn", "confl", "backlog", "lag_ms"
    );
    for (i, a) in addrs.iter().enumerate() {
        let Some(s) = status(a).await else {
            println!("{:<4} unreachable ({a})", i + 1);
            continue;
        };
        println!(
            "{:<4} {:<10} {:<10} {:<6} {:>9} {:>6} {:>6} {:>6} {:>7} {:>6} {:>6} {:>7} {:>7} {:>6} {:>8} {:>7}",
            s.id,
            ids(&s.working),
            ids(&s.suspected),
            s.record,
            s.confirmed,
            s.late_bids,
            s.late_bid_stops,
            s.already_taken_replies,
            s.rebids_after_suspicion,
            s.wrong_suspicions,
            s.jobs_cancelled,
            s.takes,
            s.not_taken_in,
            s.accept_conflicts,
            s.log_backlog,
            s.log_lag_ms
        );
    }
}

async fn first_config(addrs: &[String]) -> Option<SharedConfig> {
    let mut best: Option<SharedConfig> = None;
    for a in addrs {
        if let Some(c) = status(a).await.and_then(|s| s.config) {
            if best.as_ref().map_or(true, |b| c.version > b.version) {
                best = Some(c);
            }
        }
    }
    best
}

fn apply_config_args(args: &Args, mut c: SharedConfig) -> SharedConfig {
    c.version += 1;
    if let Some(p) = args.get("policy") {
        c.policy = p.parse().unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(2)
        });
    }
    c.plan_effort = args.num("effort", c.plan_effort);
    if let Some(b) = args.get("bucket") {
        c.bucket_micros = (b.parse::<f64>().expect("bucket") * 1e6) as u32;
    }
    c.lease_ms = args.num("lease-ms", c.lease_ms);
    c.work_timeout_ms = args.num("work-timeout", c.work_timeout_ms);
    c.max_queue = args.num("max-queue", c.max_queue);
    c.fault_period_ms = args.num("fault-period", c.fault_period_ms);
    c.fault_max_ms = args.num("fault-max", c.fault_max_ms);
    c.retain_ms = args.num("retain-ms", c.retain_ms);
    let w = args.list("weights");
    if !w.is_empty() {
        if w.len() != 6 {
            eprintln!("--weights needs six values: queue,cpu,delay,service,io,reliability");
            std::process::exit(2);
        }
        for (i, x) in w.iter().enumerate() {
            c.weights[i] = x.parse().expect("weight");
        }
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Args {
        Args::parse(list.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn config_arguments_change_only_what_they_name() {
        let old = SharedConfig::default();
        let new = apply_config_args(&args(&["config", "--policy", "random", "--bucket", "0.1", "--weights", "250,100,50,500,50,50", "--fault-period", "30000"]), old.clone());
        assert_eq!(new.version, old.version + 1, "the cluster accepts only a higher version");
        assert_eq!((new.policy, new.bucket_micros, new.fault_period_ms), (Policy::Random, 100_000, 30_000));
        assert_eq!(new.weights, [250, 100, 50, 500, 50, 50]);
        assert!(new.validate().is_ok());
        // Everything not named keeps its value.
        let untouched =
            SharedConfig { version: old.version, policy: old.policy, bucket_micros: old.bucket_micros, weights: old.weights, fault_period_ms: old.fault_period_ms, ..new };
        assert_eq!(untouched, old);
        // With no option at all only the version moves.
        assert_eq!(apply_config_args(&args(&["config"]), old.clone()), SharedConfig { version: old.version + 1, ..old });
    }

    #[test]
    fn outcome_check_requires_every_peer_and_every_retained_record() {
        assert_eq!(outcome_verdict(3, 3, 100, 100, 0), "OUTCOMES AGREE");
        assert_eq!(outcome_verdict(3, 2, 100, 100, 0), "OUTCOMES INCOMPLETE");
        assert_eq!(outcome_verdict(3, 0, 0, 0, 0), "OUTCOMES INCOMPLETE");
        assert_eq!(outcome_verdict(3, 3, 100, 99, 0), "OUTCOMES INCOMPLETE");
        assert_eq!(outcome_verdict(3, 3, 100, 100, 1), "OUTCOMES DIFFER");
    }
}
