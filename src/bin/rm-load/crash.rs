//! `rm-load crash`: one client that crashes between its plan and its `Take`, for the demonstration and
//! the report (design log D92, D150). It hosts a few resource clients, asks for a plan with
//! `request_without_take`, and then shows, every 250 ms, what the servers do: the worker gives the plan
//! up after its take timeout, the log accepts the abort, the owners hold the items no more, and
//! `changes_since` lists the incident again with no plan. With `--late-take` it then sends the plan's
//! `Take` to every server, as a client whose link was down longer than the timeout would, and prints
//! each server's answer (`TakeRefused`). Last, the client "restarts" and asks again with the same request
//! ID: a new plan, of a later attempt, which is taken as usual.

use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use rescuemesh::client::{status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::net::{encode, read_frame, write_frame};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, SplitMix64};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

pub const USAGE: &str = "\
  crash [--resource-clients N] [--late-take] [--zone Z] [--claims-listen ADDR] [--claims-advertise ADDR]
                       one client crashes before Take (design log D150): watch the plan given up and
                       released, optionally a late Take refused by every server, then the retry's plan
";

fn line(t0: Instant, what: impl std::fmt::Display) {
    println!("{:>7.2} s  {what}", t0.elapsed().as_secs_f64());
}

/// `listen`: where the resource owners take claims; on the lab PCs an address the servers can reach, with
/// `advertise` as the address they reach it at. False if the plan was not given up within 30 s.
pub async fn run(nodes: &[String], resource_clients: u64, late_take: bool, zone: ZoneId, listen: &str, advertise: Option<&str>) -> bool {
    let st: Vec<NodeStatus> = futures_status(nodes).await;
    let cfg = st.iter().filter_map(|s| s.config.clone()).max_by_key(|c| c.version).unwrap_or_default();
    let servers = Client::connect(nodes, ClientConfig::default());
    let hc = HostConfig { heartbeat_ms: 2_000, lease_ms: cfg.lease_ms.max(5_000), retain_ms: cfg.retain_ms, record_grants: true };
    let lease_ms = hc.lease_ms;
    let host = ClientHost::start(listen, advertise, servers, hc).await.expect("listen for claims");
    let mut rng = SplitMix64::new(now_ms());
    let tag = now_ms() << 20;
    for i in 0..resource_clients {
        let kind = ResourceKind::ALL[(i % 10) as usize];
        let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
        let row = Row {
            id: tag | 0x8000 | i,
            incarnation: 1,
            version: 1,
            role: Role::Resource,
            zone,
            caps: Caps::kind(kind),
            addr: String::new(),
            resources: vec![item],
            subscribed: vec![],
        };
        host.add(row);
    }
    let t0 = Instant::now();
    for _ in 0..100 {
        if futures_status(nodes).await.iter().all(|s| s.dir_rows >= resource_clients) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    line(t0, format!("{resource_clients} resources in zone {zone}, leases of {lease_ms} ms at their owners"));
    let client = Client::connect(nodes, ClientConfig::default());
    let id = RequestId { client: tag | 1, seq: 1 };
    let spec = IncidentSpec { reporter: id.client, category: Category::ALL[rng.below(7) as usize], zone, severity: 4, created_ms: now_ms(), ttl_ms: 600_000 };
    let before = sum(&futures_status(nodes).await);
    let Ok(reply) = client.request_without_take(id, ClientOp::SubmitIncident(spec.clone())).await else {
        println!("no answer from the cloud");
        return false;
    };
    let OpResult::Plan { plan, worker, attempt } = reply.result else {
        println!("the cloud did not answer with a plan");
        return false;
    };
    let items: Vec<ResourceRef> = plan.items.iter().map(|it| ResourceRef { owner: it.resource, item: 0 }).collect();
    line(t0, format!("request {id}: node {worker}'s plan (attempt {attempt}) holds {} resources; the client CRASHES before sending Take", items.len()));
    let sent = Instant::now();
    let held = |host: &ClientHost| items.iter().filter(|it| host.holder(**it).is_some_and(|(r, _)| r == id)).count();
    let mut last = String::new();
    let released = loop {
        let st = futures_status(nodes).await;
        let now = sum(&st);
        let open: u64 = st.iter().map(|s| s.requests_open).max().unwrap_or(0);
        let msg = format!(
            "worker gave it up: {}; log accepted, claims released: {}; requests open in the log: {open}; items still held for it: {}",
            now.0 - before.0,
            now.1 - before.1,
            held(&host)
        );
        if msg != last {
            line(t0, &msg);
            last = msg;
        }
        if now.1 > before.1 && open == 0 && held(&host) == 0 {
            break true;
        }
        if sent.elapsed() > Duration::from_secs(30) {
            line(t0, "not released after 30 s (is --take-timeout-ms 0 on the servers? can they reach the owners?)");
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    if released {
        line(t0, format!("released {:.2} s after the plan was sent", sent.elapsed().as_secs_f64()));
    }
    let seq = AtomicU64::new(1);
    if let Ok(a) = client.changes_since(tag | 2, &seq, 0, &[zone]).await {
        if let Some(ch) = a.changes.iter().find(|c| c.incident.id == id) {
            line(t0, format!("changes_since: the incident at version {}, plan: {}", ch.changed_at, if ch.outcome.is_some() { "yes" } else { "none (given up)" }));
        }
    }
    if late_take {
        line(t0, "the client's link comes back: its Take arrives late, at every server");
        for (n, addr) in nodes.iter().enumerate() {
            let answer = late(addr, id, worker, attempt, plan.clone()).await;
            line(t0, format!("  node {}: {answer}", n + 1));
        }
    }
    line(t0, "the client restarts and asks again with the same request ID");
    let retry = Instant::now();
    match client.request(id, ClientOp::SubmitIncident(spec)).await.map(|r| r.result) {
        Ok(OpResult::Plan { plan, worker, attempt }) => {
            line(t0, format!("new plan from node {worker}, attempt {attempt}, {} resources, after {:.0} ms; taken", plan.items.len(), retry.elapsed().as_secs_f64() * 1e3))
        }
        other => line(t0, format!("the retry got {other:?}")),
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    if let Ok(a) = client.changes_since(tag | 2, &seq, 0, &[zone]).await {
        if let Some(ch) = a.changes.iter().find(|c| c.incident.id == id) {
            line(
                t0,
                format!(
                    "changes_since: version {}, plan: {}",
                    ch.changed_at,
                    ch.outcome.as_ref().map_or("none".to_string(), |o| format!("node {}, attempt {}", o.worker, o.attempt))
                ),
            );
        }
    }
    host.shutdown();
    released
}

/// Every reachable node's status.
async fn futures_status(nodes: &[String]) -> Vec<NodeStatus> {
    let mut v = Vec::new();
    for n in nodes {
        if let Some(s) = status(n).await {
            v.push(s);
        }
    }
    v
}

/// (plans given up, released) summed over the nodes.
fn sum(st: &[NodeStatus]) -> (u64, u64) {
    (st.iter().map(|s| s.presumed_aborts).sum(), st.iter().map(|s| s.aborts_released).sum())
}

/// Send a `Take` on a connection of its own and return the server's answer.
async fn late(addr: &str, request: RequestId, worker: NodeId, attempt: u32, plan: Plan) -> String {
    let Ok(mut s) = TcpStream::connect(addr).await else { return "unreachable".into() };
    if write_frame(&mut s, &encode(&Frame::Client(ClientMsg::Take { request, worker, attempt, plan }))).await.is_err() || s.flush().await.is_err() {
        return "write failed".into();
    }
    let answer = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let Ok(bytes) = read_frame(&mut s).await else { return "connection closed".to_string() };
            match bincode::deserialize::<Frame>(&bytes) {
                Ok(Frame::Reply(NodeReply::TakeRefused { .. })) => return "TakeRefused: the plan was given up; nothing records it".to_string(),
                Ok(Frame::Reply(NodeReply::TakeAck { .. })) => return "TakeAck (it had not heard of the abort yet)".to_string(),
                _ => continue,
            }
        }
    })
    .await;
    answer.unwrap_or_else(|_| "no answer in 3 s".into())
}
