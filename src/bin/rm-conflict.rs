//! The demonstration scenario "conflicting claim" (design log D131-D134), step by step, against a running
//! cluster in directory mode. Run `rm-ctl reconciling` in another terminal at each pause.

use std::time::Duration;

use rescuemesh::client::{admin, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::peer::reconcile::{OfflineClaim, OwnerLinks, ReconcileConfig, Reconciler};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args};

const USAGE: &str = "\
rm-conflict [--nodes a:p,b:p,c:p] [--listen 0.0.0.0:0] [--advertise host:port] [--pause-ms 5000] [--task]

Two peers claim the same pump while offline, both act on it, and reconnect: the pump is Reconciling on
all three servers until the loser withdraws. With --task, three volunteers claim one response task.
The cluster must run in directory mode (rm-node --resources directory). At each pause, run
`rm-ctl reconciling` elsewhere to see every server's view.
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

async fn exchange(rec: &mut Reconciler, links: &mut OwnerLinks, owner: &str, msgs: Vec<ClaimMsg>) {
    let addr = owner.to_string();
    links.send_all(msgs, |_| Some(addr.clone())).await;
    let until = tokio::time::Instant::now() + Duration::from_millis(500);
    while let Ok(Some(m)) = tokio::time::timeout_at(until, links.answers.recv()).await {
        rec.on_answer(&m, now_ms());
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
    let client = Client::connect(&addrs, ClientConfig { timeout_ms: 500, max_timeout_ms: 2_000, deadline_ms: 30_000 });
    // IDs from the clock, so that every run is new to the cluster.
    let run = now_ms() % 1_000_000;
    if args.flag("task") {
        let r = RequestId { client: 5_000 + run, seq: 1 };
        incident(&client, r, Category::Flooding).await;
        let task = TaskRef { incident: r, index: 0 };
        println!("1. incident {r} has a plan; its first action is a task volunteers can claim");
        let ask = |c: u64, acted: bool| {
            let client = client.clone();
            async move { client.request(RequestId { client: c, seq: 1 }, ClientOp::ClaimTask { task, claimer: c, acted }).await.map(|r| r.result) }
        };
        let (v1, v2, v3) = (6_000 + run, 7_000 + run, 8_000 + run);
        println!("2. volunteer {v1} claims it online: {:?}", ask(v1, false).await);
        println!("3. volunteer {v2} claims it, had not acted: {:?}", ask(v2, false).await);
        println!("4. volunteer {v3} had claimed it offline and already started: {:?}", ask(v3, true).await);
        views(&addrs).await;
        pause(pause_ms, "the task and its incident are Reconciling on every server").await;
        let r = client.request(RequestId { client: v3, seq: 2 }, ClientOp::ReleaseTask { task, claimer: v3, claim: RequestId { client: v3, seq: 1 } }).await.map(|r| r.result);
        println!("5. volunteer {v3} stops and withdraws: {r:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        views(&addrs).await;
        return;
    }

    let cfg = HostConfig { heartbeat_ms: 2_000, ..HostConfig::default() };
    let host = ClientHost::start(&args.get("listen").unwrap_or("0.0.0.0:0".into()), args.get("advertise").as_deref(), client.clone(), cfg).await.expect("listen");
    let owner = 4_000 + run;
    let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true };
    host.add(Row { id: owner, incarnation: 1, version: 1, role: Role::Resource, zone: 3, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: vec![item], subscribed: vec![] });
    let pump = ResourceRef { owner, item: 0 };
    println!("1. resource owner {owner} offers a pump at {}", host.addr());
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
    exchange(&mut p9, &mut l9, host.addr(), out).await;
    println!("5. user {} reconnects: {:?} (it lost after acting, so it must recall its responder)", u9.client, p9.take_effects());
    tokio::time::sleep(Duration::from_millis(500)).await;
    views(&addrs).await;
    pause(pause_ms, "the pump and both incidents are Reconciling on every server").await;
    if let Some(w) = p9.undone(pump, now_ms()) {
        exchange(&mut p9, &mut l9, host.addr(), vec![w]).await;
    }
    println!("6. user {} recalls its responder and withdraws", u9.client);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    views(&addrs).await;
    let s = host.conflict_stats();
    println!("owner's counts: granted {}, contests {}, closed by withdrawal {}, time Reconciling {} ms", s.spec_granted, s.contests_opened, s.closed_withdrawn, s.reconciling_ms);
    host.shutdown();
}
