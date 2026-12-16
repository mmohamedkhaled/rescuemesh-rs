//! The demonstration scenario "conflicting claim" (design log D131-D134), step by step, against a running
//! cluster in directory mode. Run `rm-ctl reconciling` in another terminal at each pause.

use std::time::Duration;

use rescuemesh::client::{admin, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::peer::offline::{FileStore, OfflineClient, ReconnectConfig};
use rescuemesh::peer::reconcile::{Effect, OfflineClaim, OwnerLinks, ReconcileConfig, Reconciler};
use rescuemesh::peer::replace::{replace_lost, ReplaceConfig, Replaced};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args};

const USAGE: &str = "\
rm-conflict [--nodes a:p,b:p,c:p] [--listen 0.0.0.0:0] [--advertise host:port] [--pause-ms 5000] [--task] [--check]
            [--replace] [--state-dir DIR]

Two peers claim the same pump while offline, both act on it, and reconnect: the pump is Reconciling on
all three servers until the loser withdraws. With --task, three volunteers claim one response task.
The cluster must run in directory mode (rm-node --resources directory). At each pause, run
`rm-ctl reconciling` elsewhere to see every server's view. With --check, it waits until all three servers
show the contest and then until all three have closed it, prints how long each took (a RESULT line),
and exits with status 1 if a server does not within 10 s. The RESULT line's times run from the loser's
claim leaving to all three showing the contest, and from its Withdraw to all three closing it.
With --replace, a second owner offers pump B in zone 4, next to the incidents' zone 3; after withdrawing,
the loser asks for another pump (design log D176) and is granted B, the nearest free one (A is still held
by the winner); --check fails if it is not, and the RESULT line adds replaced_ms. With --state-dir, the
owner saves its claims and contests in DIR (a saving owner keeps its contests across a restart, D137).
";

fn nodes(args: &Args) -> Vec<String> {
    let n = args.list("nodes");
    if n.is_empty() {
        vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into(), "127.0.0.1:7003".into()]
    } else {
        n
    }
}

async fn views(addrs: &[String]) {
    for (i, a) in addrs.iter().enumerate() {
        match admin(a, AdminReq::Reconciling).await {
            Ok(AdminResp::Reconciling(v)) => println!("    server {}: {} Reconciling {:?}, incidents Reconciling {:?}", i + 1, v.open.len(), v.open.iter().map(|r| r.item).collect::<Vec<_>>(), v.incidents),
            _ => println!("    server {}: unreachable", i + 1),
        }
    }
}

/// `--check`: wait until every server's view satisfies `cond`, for up to 10 s. Returns how long that
/// took, or exits with status 1, so that a lab run can tell a pass from a fail (design log D139).
async fn every_server(addrs: &[String], what: &str, cond: impl Fn(&ReconcileView) -> bool) -> u64 {
    let start = std::time::Instant::now();
    loop {
        let mut ok = 0;
        for a in addrs {
            if let Ok(AdminResp::Reconciling(v)) = admin(a, AdminReq::Reconciling).await {
                if cond(&v) {
                    ok += 1;
                }
            }
        }
        if ok == addrs.len() {
            let ms = start.elapsed().as_millis() as u64;
            println!("CHECK PASS: {what} on all {} servers after {ms} ms", addrs.len());
            return ms;
        }
        if start.elapsed() > Duration::from_secs(10) {
            println!("CHECK FAIL: {what}: only {ok} of {} servers within 10 s", addrs.len());
            views(addrs).await;
            std::process::exit(1);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn pause(ms: u64, what: &str) {
    println!("--- pause {ms} ms: {what}");
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

async fn incident(client: &Client, id: RequestId, category: Category) -> Plan {
    let spec = IncidentSpec { reporter: id.client, category, zone: 3, severity: 4, created_ms: now_ms(), ttl_ms: 3_600_000 };
    match client.request(id, ClientOp::SubmitIncident(spec)).await.expect("no plan: is the cluster up, in directory mode?").result {
        OpResult::Plan { plan, .. } => plan,
        other => panic!("not a plan: {other:?}"),
    }
}

/// Send `msgs` to the owner and take its answers: up to 500 ms, and no longer than until every claim
/// has its answer (a `Withdraw` has none).
async fn exchange(rec: &mut Reconciler, links: &mut OwnerLinks, owner: &str, msgs: Vec<ClaimMsg>) {
    let addr = owner.to_string();
    let mut waiting = msgs.iter().filter(|m| matches!(m, ClaimMsg::Speculative { .. })).count();
    links.send_all(msgs, |_| Some(addr.clone())).await;
    let until = tokio::time::Instant::now() + Duration::from_millis(500);
    while waiting > 0 {
        let Ok(Some(m)) = tokio::time::timeout_at(until, links.answers.recv()).await else { break };
        rec.on_answer(&m, now_ms());
        waiting -= 1;
    }
}

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    if args.flag("help") {
        print!("{USAGE}");
        return;
    }
    let addrs = nodes(&args);
    let pause_ms = args.num("pause-ms", 5_000);
    let check = args.flag("check");
    let client = Client::connect(&addrs, ClientConfig { timeout_ms: 500, max_timeout_ms: 2_000, deadline_ms: 30_000 });
    // IDs from the clock, so that every run is new to the cluster.
    let run = now_ms() % 1_000_000;
    if args.flag("task") {
        let r = RequestId { client: 5_000 + run, seq: 1 };
        incident(&client, r, Category::Flooding).await;
        let task = TaskRef { incident: r, index: 0 };
        let inc = r;
        println!("1. incident {r} has a plan; its first action is a task volunteers can claim");
        let ask = |c: u64, acted: bool| {
            let client = client.clone();
            async move { client.request(RequestId { client: c, seq: 1 }, ClientOp::ClaimTask { task, claimer: c, acted }).await.map(|r| r.result) }
        };
        let (v1, v2, v3) = (6_000 + run, 7_000 + run, 8_000 + run);
        println!("2. volunteer {v1} claims it online: {:?}", ask(v1, false).await);
        println!("3. volunteer {v2} claims it, had not acted: {:?}", ask(v2, false).await);
        println!("4. volunteer {v3} had claimed it offline and already started: {:?}", ask(v3, true).await);
        if check {
            let item = Contested::Task(task);
            every_server(&addrs, "the task and its incident Reconciling", |v| v.open.iter().any(|o| o.item == item) && v.incidents.contains(&inc)).await;
        }
        views(&addrs).await;
        pause(pause_ms, "the task and its incident are Reconciling on every server").await;
        let r = client.request(RequestId { client: v3, seq: 2 }, ClientOp::ReleaseTask { task, claimer: v3, claim: RequestId { client: v3, seq: 1 } }).await.map(|r| r.result);
        println!("5. volunteer {v3} stops and withdraws: {r:?}");
        if check {
            let item = Contested::Task(task);
            every_server(&addrs, "the task contest closed", |v| !v.open.iter().any(|o| o.item == item) && !v.incidents.contains(&inc)).await;
        } else {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        views(&addrs).await;
        return;
    }

    let cfg = HostConfig { heartbeat_ms: 2_000, ..HostConfig::default() };
    let listen = args.get("listen").unwrap_or("0.0.0.0:0");
    let host = match args.get("state-dir") {
        Some(dir) => ClientHost::start_persistent(listen, args.get("advertise"), client.clone(), cfg, std::path::Path::new(&dir)).await.expect("listen, with the owner's state in --state-dir"),
        None => ClientHost::start(listen, args.get("advertise"), client.clone(), cfg).await.expect("listen"),
    };
    let replace = args.flag("replace");
    let owner = 4_000 + run;
    let pump_row = |id: u64, zone: u16| {
        let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true };
        Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: vec![item], subscribed: vec![] }
    };
    host.add(pump_row(owner, 3));
    let pump = ResourceRef { owner, item: 0 };
    println!("1. resource owner {owner} offers a pump at {}{}", host.addr(), if args.get("state-dir").is_some() { ", saving its claims and contests" } else { "" });
    let pump_b = ResourceRef { owner: 2_000_000 + run, item: 0 };
    if replace {
        host.add(pump_row(pump_b.owner, 4));
        println!("   and owner {} offers pump B in zone 4, next to zone 3", pump_b.owner);
    }
    let (u7, u9) = (RequestId { client: 7_000 + run, seq: 1 }, RequestId { client: 9_000 + run, seq: 1 });
    incident(&client, u7, Category::Medical).await;
    incident(&client, u9, Category::Medical).await;
    println!("2. users {} and {} report incidents {u7} and {u9}", u7.client, u9.client);
    let row = host.row(owner).unwrap();
    let seen = (row.incarnation, row.version);
    let claim = |request: RequestId| OfflineClaim { item: pump, request, seen, made_ms: now_ms(), lease_ms: 600_000, acted: true };
    let (mut p7, mut p9) = (Reconciler::new(Claimer::Client(u7.client), ReconcileConfig::default()), Reconciler::new(Claimer::Client(u9.client), ReconcileConfig::default()));
    let (mut l7, mut l9) = (OwnerLinks::new(), OwnerLinks::new());
    p7.claim_offline(claim(u7), now_ms());
    p9.claim_offline(claim(u9), now_ms());
    println!("3. both lose their connection, claim the pump (seen at version {}) and send a responder: speculative = {} / {}", seen.1, p7.is_speculative(pump), p9.is_speculative(pump));
    let out = p7.on_reconnect(Vec::new(), now_ms());
    exchange(&mut p7, &mut l7, host.addr(), out).await;
    println!("4. user {} reconnects first: {:?}", u7.client, p7.take_effects());
    let out = p9.on_reconnect(Vec::new(), now_ms());
    // `--check` times from here: the loser's claim leaves, the owner answers, reports to the log, and
    // the log's three copies show it.
    let sent = std::time::Instant::now();
    exchange(&mut p9, &mut l9, host.addr(), out).await;
    let effects = p9.take_effects();
    println!("5. user {} reconnects: {:?} (it lost after acting, so it must recall its responder)", u9.client, effects);
    let mut shown_ms = None;
    if check {
        if effects != vec![Effect::Undo(pump)] {
            println!("CHECK FAIL: the second claimer was told {effects:?}, not to undo");
            std::process::exit(1);
        }
        let item = Contested::Resource(pump);
        every_server(&addrs, "the pump and both incidents Reconciling", |v| v.open.iter().any(|o| o.item == item) && v.incidents.contains(&u7) && v.incidents.contains(&u9)).await;
        shown_ms = Some(sent.elapsed().as_millis() as u64);
    } else {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    views(&addrs).await;
    pause(pause_ms, "the pump and both incidents are Reconciling on every server").await;
    let withdrawn = std::time::Instant::now();
    if let Some(w) = p9.undone(pump, now_ms()) {
        exchange(&mut p9, &mut l9, host.addr(), vec![w]).await;
    }
    println!("6. user {} recalls its responder and withdraws", u9.client);
    let mut cleared_ms = None;
    if check {
        let item = Contested::Resource(pump);
        every_server(&addrs, "the contest closed and both incidents back", |v| !v.open.iter().any(|o| o.item == item) && !v.incidents.contains(&u7) && !v.incidents.contains(&u9)).await;
        cleared_ms = Some(withdrawn.elapsed().as_millis() as u64);
    } else {
        tokio::time::sleep(Duration::from_millis(1_000)).await;
    }
    views(&addrs).await;
    let mut replaced_ms = None;
    if replace {
        // The loser's need is still there: instead of sending its responder home, it asks for another
        // pump (D176). A is still held by the winner, so the nearest free one is B, next door.
        let dir = std::env::temp_dir().join(format!("rm-conflict-replace-{}-{run}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut p9log = OfflineClient::open(u9.client, u9.client, FileStore::open(&dir, false).expect("offline log"), ReconnectConfig::default()).expect("offline log");
        let started = std::time::Instant::now();
        let mut searches = 0;
        let got = replace_lost(&mut p9log, &client, ResourceKind::Pump, 3, RequestId { client: u9.client, seq: 2 }, &ReplaceConfig::default(), || {
            searches += 1;
            searches <= 5
        })
        .await;
        let ms = started.elapsed().as_millis() as u64;
        match &got {
            Ok(Replaced::Held { item, searches, .. }) => println!("7. user {} asks for another pump instead of sending its responder home: granted {item:?}{} after {searches} search(es), {ms} ms", u9.client, if *item == pump_b { " (pump B, the nearest free one)" } else { "" }),
            other => println!("7. user {} asks for another pump: {other:?}", u9.client),
        }
        if check {
            if !matches!(&got, Ok(Replaced::Held { item, .. }) if *item == pump_b) {
                println!("CHECK FAIL: the loser was not granted pump B: {got:?}");
                std::process::exit(1);
            }
            println!("CHECK PASS: the loser was granted pump B, the nearest free pump, after {ms} ms");
        }
        replaced_ms = Some(ms);
        drop(p9log);
        let _ = std::fs::remove_dir_all(&dir);
    }
    if let Some(e) = host.storage_error() {
        println!("CHECK FAIL: the owner could not save its state: {e}");
        std::process::exit(1);
    }
    let s = host.conflict_stats();
    println!("owner's counts: granted {}, contests {}, closed by withdrawal {}, time Reconciling {} ms", s.spec_granted, s.contests_opened, s.closed_withdrawn, s.reconciling_ms);
    if let (Some(a), Some(b)) = (shown_ms, cleared_ms) {
        // One line per run, for the lab sheet. shown: from the loser's claim leaving to all three servers
        // showing the contest; cleared: from its Withdraw to all three closing it; reconciling: the owner's
        // count, which includes the pause (the time the loser took to undo).
        let r = replaced_ms.map_or(String::new(), |ms| format!(" replaced_ms={ms}"));
        println!("RESULT shown_on_all_ms={a} cleared_on_all_ms={b} reconciling_ms={} pause_ms={pause_ms}{r}", s.reconciling_ms);
    }
    host.shutdown();
}
