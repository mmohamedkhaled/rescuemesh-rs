//! End-to-end tests of directory mode without the shared log in the request path (design log D84-D92):
//! three real nodes, resource clients behind one listener, and the client middleware choosing the plan,
//! all over TCP on loopback. The directory runs at a tenth of its default timers.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, status, Client, ClientConfig, ClientError, OnBusy};
use rescuemesh::directory::msg::{Caps, Claimer, ClientId, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HoldEvent, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::types::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;

/// Every request, with the plan the client took: `(worker, attempt, plan)`.
type Taken = BTreeMap<RequestId, (NodeId, u32, Plan)>;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str, tune: impl Fn(&mut NodeConfig)) -> Cluster {
        // `RM_TEST_DIR` keeps the nodes' data and event logs somewhere that outlives the test run.
        let base = std::env::var("RM_TEST_DIR").map(PathBuf::from).unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("rescuemesh-direct-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let mut handles = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
            let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
            cfg.fsync = false;
            cfg.resources = ResourceSource::Directory;
            cfg.dir_heartbeat_ms = HEARTBEAT_MS;
            cfg.dir_expiry_ms = EXPIRY_MS;
            cfg.event_log = Some(dir.join(format!("node{id}/events.jsonl")));
            tune(&mut cfg);
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready && s.dir_settled && s.working.len() == 3).count() == 3, "all nodes ready, each counting all three").await;
        c
    }

    async fn statuses(&self) -> Vec<NodeStatus> {
        let mut v = Vec::new();
        for a in &self.addrs {
            if let Some(s) = status(a).await {
                v.push(s);
            }
        }
        v
    }

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..300 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    fn client(&self, addrs: &[String]) -> Client {
        Client::connect(addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 20_000 })
    }

    /// Resource clients with one item each, every kind, spread over the zones; every copy holds them.
    async fn resources(&self, n: u64) -> ClientHost {
        self.resources_leased(n, SharedConfig::default().lease_ms).await
    }

    /// As `resources`, with the owners granting `lease_ms` leases.
    async fn resources_leased(&self, n: u64, lease_ms: u64) -> ClientHost {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms, retain_ms: 60_000, record_grants: true };
        let host = ClientHost::start("127.0.0.1:0", None, self.client(&self.addrs), cfg).await.unwrap();
        for i in 0..n {
            host.add(resource(1_000 + i, ResourceKind::ALL[(i % 10) as usize], (i * 7 % 256) as ZoneId));
        }
        self.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_settled && s.dir_rows == n && s.dir_hash == st[0].dir_hash), "every copy to hold the resources").await;
        host
    }

    /// Wait until the log has recorded every outcome on every node: all caught up to the same slot,
    /// nothing of their own waiting for the log, `n` requests recorded as taken and none open.
    async fn recorded(&self, n: u64) -> Vec<NodeStatus> {
        let st = self
            .wait(
                |st| {
                    st.len() == 3
                        && st.iter().all(|s| !s.silent && s.ready && s.applied == st[0].applied && s.log_backlog == 0 && s.requests_open == 0)
                        && st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>() == n
                },
                "the log to record every outcome",
            )
            .await;
        assert!(st.iter().all(|s| s.state_hash == st[0].state_hash), "replicas diverged: {st:#?}");
        st
    }

    /// Every server's own record of every request is the plan the client took (none is missing: a server
    /// that missed the client's `Take` learned it from a peer or from the log).
    async fn check_outcomes(&self, taken: &Taken) {
        for (i, a) in self.addrs.iter().enumerate() {
            let Ok(AdminResp::Confirmed(rows)) = admin(a, AdminReq::Confirmed).await else { panic!("node {} gave no records", i + 1) };
            let rows: BTreeMap<RequestId, ConfirmedRow> = rows.into_iter().map(|r| (r.request, r)).collect();
            for (id, (worker, attempt, plan)) in taken {
                let r = rows.get(id).unwrap_or_else(|| panic!("node {} does not know the outcome of {id}", i + 1));
                assert_eq!((r.worker, r.attempt, r.plan_hash), (*worker, *attempt, plan_hash(plan)), "node {} records another plan for {id}", i + 1);
            }
        }
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn plan_hash(plan: &Plan) -> u64 {
    rescuemesh::util::fnv64(&bincode::serialize(plan).unwrap())
}

fn resource(id: ClientId, kind: ResourceKind, zone: ZoneId) -> Row {
    let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

fn incident(seq: u64) -> ClientOp {
    ClientOp::SubmitIncident(IncidentSpec {
        reporter: 1,
        category: Category::ALL[(seq % 7) as usize],
        zone: (seq * 13 % 256) as ZoneId,
        severity: 1 + (seq % 5) as u8,
        created_ms: rescuemesh::util::now_ms(),
        ttl_ms: 60_000,
    })
}

/// `users` simulated users, each sending one request after another until `run` has passed.
async fn load(client: &Client, users: u64, run: Duration, tag: u64) -> Taken {
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for u in 0..users {
        let (client, stop) = (client.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            let mut out = Vec::new();
            let mut seq = 0;
            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                let id = RequestId { client: tag << 16 | u, seq };
                match client.request(id, incident(seq + u)).await.expect("every request is answered").result {
                    OpResult::Plan { plan, worker, attempt } => out.push((id, (worker, attempt, plan))),
                    other => panic!("unexpected result {other:?}"),
                }
            }
            out
        }));
    }
    tokio::time::sleep(run).await;
    stop.store(true, Ordering::Relaxed);
    let mut taken = Taken::new();
    for t in tasks {
        taken.extend(t.await.unwrap());
    }
    taken
}

/// No plan the client took lost a resource early: every item it names was granted to that request,
/// attempt and server by its owner, and that hold was not ended by a release (the taken worker keeps
/// its leases and lets them run out, design log D86, D89, D93). An owner holds an item for one claim at
/// a time, so no resource was granted to two requests at overlapping times.
fn check_resources(host: &ClientHost, taken: &Taken) -> usize {
    let log = host.hold_log();
    let mut used = 0;
    for (id, (worker, attempt, plan)) in taken {
        for it in &plan.items {
            let item = ResourceRef { owner: it.resource, item: 0 };
            let ours = |e: &HoldEvent| e.item == item && e.request == *id && e.attempt == *attempt && e.claimer == Claimer::Server(*worker);
            let Some(grant) = log.iter().rposition(|e| ours(e) && e.granted) else { panic!("{id} attempt {attempt} uses {item:?}, never granted to node {worker}") };
            assert!(!log[grant..].iter().any(|e| ours(e) && !e.granted), "{id} attempt {attempt}: {item:?} was released although the client took the plan");
            used += 1;
        }
    }
    used
}

fn total(st: &[NodeStatus], f: impl Fn(&NodeStatus) -> u64) -> u64 {
    st.iter().map(f).sum()
}

/// A relay to `to` that holds every chunk for `delay_ms`, both ways: the client's messages reach that
/// server late, as when it is busy or its network is slow.
async fn late_link(to: String, delay_ms: u64) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((inbound, _)) = listener.accept().await {
            let to = to.clone();
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect(&to).await else { return };
                let (ri, wi) = inbound.into_split();
                let (ro, wo) = outbound.into_split();
                tokio::spawn(relay(ri, wo, delay_ms));
                tokio::spawn(relay(ro, wi, delay_ms));
            });
        }
    });
    addr
}

async fn relay(mut rd: tokio::net::tcp::OwnedReadHalf, mut wr: tokio::net::tcp::OwnedWriteHalf, delay_ms: u64) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        while let Ok(n) = rd.read(&mut buf).await {
            if n == 0 || tx.send((Instant::now(), buf[..n].to_vec())).is_err() {
                return;
            }
        }
    });
    while let Some((at, chunk)) = rx.recv().await {
        tokio::time::sleep_until((at + Duration::from_millis(delay_ms)).into()).await;
        if wr.write_all(&chunk).await.is_err() {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_request_ends_with_exactly_one_taken_plan() {
    let c = Cluster::start("one-plan", |_| {}).await;
    let host = c.resources(80).await;
    let client = c.client(&c.addrs);
    let mut tasks = Vec::new();
    for seq in 0..120 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let id = RequestId { client: 5_151, seq };
            match client.request(id, incident(seq)).await.expect("answered").result {
                OpResult::Plan { plan, worker, attempt } => (id, (worker, attempt, plan)),
                other => panic!("unexpected result {other:?}"),
            }
        }));
    }
    let mut taken = Taken::new();
    for t in tasks {
        let (id, outcome) = t.await.unwrap();
        taken.insert(id, outcome);
    }
    let st = c.recorded(120).await;
    c.check_outcomes(&taken).await;
    assert!(check_resources(&host, &taken) >= 60, "the plans used resources");
    assert_eq!(total(&st, |s| s.accept_conflicts), 0, "the log never recorded two plans for one request");
    assert!(total(&st, |s| s.takes) >= 360, "every server got the Take of every request");
    assert_eq!(client.take_unacked(), 0);
    assert!(st.iter().all(|s| s.confirmed == 120));
    host.shutdown();
    c.stop().await;
}

/// A server goes silent under load and returns: every request still ends with one taken plan, no taken
/// plan loses a resource, and the returning server catches up and agrees with the others (the
/// state of the log, its directory copy, and its records of the outcomes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_silenced_under_load_and_its_return() {
    let c = Cluster::start("silenced", |_| {}).await;
    let host = c.resources(150).await;
    let client = c.client(&c.addrs);
    let silence = {
        let addr = c.addrs[1].clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(800)).await;
            admin(&addr, AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
        })
    };
    let taken = load(&client, 16, Duration::from_millis(3_500), 1).await;
    silence.await.unwrap();
    let st = c.recorded(taken.len() as u64).await;
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    // The other two suspected node 2 and bid its open requests again without it.
    let others = |f: &dyn Fn(&NodeStatus) -> u64| st.iter().filter(|s| s.id != 2).map(f).sum::<u64>();
    assert!(others(&|s| s.rebids_after_suspicion) > 0, "{st:#?}");
    let n2 = st.iter().find(|s| s.id == 2).unwrap();
    assert!(n2.recoveries >= 1 && n2.working.len() == 3, "node 2 is back and counts all three");
    assert!(st.iter().all(|s| s.working.len() == 3 && s.suspected.is_empty()), "everyone counts node 2 again");
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_settled && s.dir_hash == st[0].dir_hash), "the directory copies to agree").await;
    assert_eq!(total(&st, |s| s.accept_conflicts), 0);
    host.shutdown();
    c.stop().await;
}

/// The requests reach node 3 about 40 ms after the others (a busy server, or a slow network): nodes 1
/// and 2 decide without its bid, which then arrives late. When node 3's bid is the cheapest, the server
/// that started planning stops. Node 1 is also slowed (`rm-ctl slow`: 20 ms more per plan), so its bids
/// cost more. (A slowed planner alone does not make bids late: bids are sent by the event loop.) Every
/// request still ends with one taken plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_bids_from_a_server_the_requests_reach_late() {
    let c = Cluster::start("late", |_| {}).await;
    let host = c.resources(150).await;
    admin(&c.addrs[0], AdminReq::Slow { delay_ms: 20, duration_ms: 10_000 }).await.unwrap();
    let addrs = vec![c.addrs[0].clone(), c.addrs[1].clone(), late_link(c.addrs[2].clone(), 40).await];
    let client = c.client(&addrs);
    let taken = load(&client, 6, Duration::from_millis(3_000), 2).await;
    let st = c.recorded(taken.len() as u64).await;
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    let late = |f: &dyn Fn(&NodeStatus) -> u64| st.iter().filter(|s| s.id != 3).map(f).sum::<u64>();
    assert!(late(&|s| s.late_bids) > 10, "node 3's bids arrive after nodes 1 and 2 decided: {st:#?}");
    assert!(late(&|s| s.late_bid_stops) > 0, "and a cheaper one stops the plan in progress: {st:#?}");
    assert!(st.iter().any(|s| s.id == 3 && s.jobs_done > 0), "node 3 takes work it bid cheapest for");
    host.shutdown();
    c.stop().await;
}

/// A returning server is a candidate again only once it says it is ready, and in the meantime the
/// others neither wait for its bids nor give it work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_server_is_counted_once_ready() {
    let c = Cluster::start("return", |_| {}).await;
    let host = c.resources(60).await;
    admin(&c.addrs[2], AdminReq::Silence { duration_ms: 1_000 }).await.unwrap();
    c.wait(|st| st.iter().filter(|s| s.id != 3).all(|s| s.suspected == vec![3] && s.working.len() == 2), "nodes 1 and 2 to suspect node 3").await;
    let client = c.client(&c.addrs);
    let taken = load(&client, 4, Duration::from_millis(500), 3).await;
    assert!(taken.values().all(|(w, _, _)| *w != 3), "no work for a silent server");
    let st = c.wait(|st| st.len() == 3 && st.iter().all(|s| s.working.len() == 3), "node 3 to be counted again").await;
    assert!(st.iter().all(|s| s.suspected.is_empty()));
    let more = load(&client, 4, Duration::from_millis(1_500), 4).await;
    let all: Taken = taken.into_iter().chain(more).collect();
    c.recorded(all.len() as u64).await;
    c.check_outcomes(&all).await;
    let workers: BTreeSet<NodeId> = all.values().map(|(w, _, _)| *w).collect();
    assert!(workers.contains(&3), "node 3 works again: {workers:?}");
    host.shutdown();
    c.stop().await;
}

/// A server that was slow and is fast again gets work again. Its service time, the largest term of its
/// bid, is an average over the jobs it finished; while it wins nothing it finishes nothing, so it would
/// keep the slow value and lose every round for good (seen on the lab PCs: demo scenario 2, then 1). An
/// idle server's service time fades instead (design log D95).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_was_slow_gets_work_again() {
    let c = Cluster::start("slowed", |_| {}).await;
    let host = c.resources(150).await;
    let client = c.client(&c.addrs);
    let share = |t: &Taken| t.values().filter(|(w, _, _)| *w == 3).count() as f64 / t.len().max(1) as f64;
    admin(&c.addrs[2], AdminReq::Slow { delay_ms: 60, duration_ms: 1_500 }).await.unwrap();
    let slow = load(&client, 6, Duration::from_millis(1_500), 5).await;
    assert!(share(&slow) < 0.15, "a slowed node 3 loses most rounds: {:.2} of {}", share(&slow), slow.len());
    // The slowdown is over, and no work arrives for a while, as between two demo scenarios.
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    // A server that kept its slow value would win nothing, however long one waits (D95). Its share of one
    // window says less: with no CPU time to spare a window can be 40 requests, or node 3's thread may not run
    // (12 of 100 runs at `nice 15` on a full machine failed here when only one window was asked for).
    let mut shares = Vec::new();
    for window in 0..10 {
        let after = load(&client, 6, Duration::from_millis(2_000), 6 + window).await;
        shares.push(format!("{:.2} of {}", share(&after), after.len()));
        if share(&after) > 0.2 {
            break;
        }
        assert!(window < 9, "node 3 works again once it is fast: {shares:?}");
    }
    host.shutdown();
    c.stop().await;
}

/// The trace behind the live view: one request's whole story on all three servers, read through the
/// control channel. Without `--trace-every` nothing is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_trace_tells_a_requests_story_and_is_off_by_default() {
    let off = Cluster::start("trace-off", |_| {}).await;
    let hosted = off.resources(10).await;
    off.client(&off.addrs).request(RequestId { client: 7, seq: 42 }, incident(1)).await.expect("answered");
    match rescuemesh::client::admin(&off.addrs[0], AdminReq::Trace { after: 0 }).await.unwrap() {
        AdminResp::Trace { enabled, events, .. } => assert!(!enabled && events.is_empty()),
        other => panic!("unexpected {other:?}"),
    }
    hosted.shutdown();
    off.stop().await;

    let c = Cluster::start("trace-on", |cfg| cfg.trace_every = 2).await;
    let host = c.resources(10).await;
    let client = c.client(&c.addrs);
    let id = RequestId { client: 7, seq: 42 };
    let worker = match client.request(id, incident(1)).await.expect("answered").result {
        OpResult::Plan { worker, .. } => worker,
        other => panic!("unexpected result {other:?}"),
    };
    // Not a multiple of 2: this request's own steps are not traced.
    client.request(RequestId { client: 7, seq: 43 }, incident(2)).await.expect("answered");

    let mut positions = Vec::new();
    for _ in 0..200 {
        positions.clear();
        for addr in &c.addrs {
            let AdminResp::Trace { events, .. } = rescuemesh::client::admin(addr, AdminReq::Trace { after: 0 }).await.unwrap() else { panic!("no trace") };
            let mine: Vec<&TraceEvent> = events.iter().filter(|e| e.request == id).collect();
            assert!(events.iter().all(|e| e.request.seq != 43), "an untraced request has no events of its own");
            positions.push(mine.iter().filter(|e| matches!(&e.kind, TraceKind::LogApplied { what, .. } if what == "Taken")).filter_map(|e| if let TraceKind::LogApplied { position, .. } = e.kind { Some(position) } else { None }).collect::<Vec<_>>());
        }
        if positions.iter().all(|p| p.len() == 1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(positions.iter().all(|p| p.len() == 1 && p[0] == positions[0][0]), "the Taken record is at one position on every server: {positions:?}");

    for (i, addr) in c.addrs.iter().enumerate() {
        let AdminResp::Trace { events, .. } = rescuemesh::client::admin(addr, AdminReq::Trace { after: 0 }).await.unwrap() else { panic!("no trace") };
        let mine: Vec<&TraceEvent> = events.iter().filter(|e| e.request == id).collect();
        assert!(mine.iter().any(|e| matches!(e.kind, TraceKind::RequestIn { .. })), "server {} saw the request", i + 1);
        assert!(mine.iter().any(|e| matches!(e.kind, TraceKind::BidOut { .. })), "server {} bid", i + 1);
        assert!(mine.iter().any(|e| matches!(e.kind, TraceKind::TakeIn { .. })), "server {} got the Take", i + 1);
        let sent = mine.iter().any(|e| matches!(e.kind, TraceKind::PlanSent { .. }));
        assert_eq!(sent, i + 1 == worker as usize, "only the planning server sent the plan");
        let counted: u32 = events.iter().map(|e| if let TraceKind::LogSlot { started, taken, .. } = e.kind { started + taken } else { 0 }).sum();
        assert!(counted >= 2, "the log's records are counted, the untraced request's too: {counted}");
    }
    host.shutdown();
    c.stop().await;
}

// ---------------------------------------------------------------------------------------------------
// Design log D92, D143, D150: a plan the client never takes (presumed abort)
// ---------------------------------------------------------------------------------------------------

const TAKE_TIMEOUT_MS: u64 = 1_000;

/// The incident as `changes_since` reports it from node `n`: its version and whether a plan was taken.
async fn change_of(c: &Cluster, n: usize, id: RequestId, tag: u64) -> Option<(Index, bool)> {
    let seq = std::sync::atomic::AtomicU64::new(1);
    let a = c.client(&c.addrs[n - 1..n]).changes_since(tag, &seq, 0, &[]).await.ok()?;
    a.changes.iter().find(|ch| ch.incident.id == id).map(|ch| (ch.changed_at, ch.outcome.is_some()))
}

/// Ten clients crash between receiving their plan and sending `Take` (`request_without_take`). Within
/// the take timeout plus one lease every server has given the plans up: nothing is open in the log,
/// the owners hold none of the items, and `changes_since` reports each incident again, at a newer
/// version, with no plan. The owners grant 5 s leases here, so the release is seen to come from the
/// abort (about 1 s), long before the leases would have run out. Each client's retry (the same request ID) gets a new plan of a later attempt,
/// which is taken and recorded as usual, and keeps its resources.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease() {
    let c = Cluster::start("abort-free", |cfg| cfg.take_timeout_ms = TAKE_TIMEOUT_MS).await;
    let lease_ms = 5_000;
    let host = c.resources_leased(60, lease_ms).await;
    let client = c.client(&c.addrs);
    let mut sent = Vec::new();
    for seq in 0..10 {
        let id = RequestId { client: 9_201, seq };
        let reply = client.request_without_take(id, incident(seq)).await.expect("answered");
        let OpResult::Plan { plan, worker, attempt } = reply.result else { panic!("not a plan") };
        sent.push((id, worker, attempt, plan, Instant::now()));
    }
    assert!(sent.iter().any(|s| !s.3.items.is_empty()), "some plans hold resources");
    // Every server: nothing open, and the workers have released what they held.
    let deadline = sent[0].4 + Duration::from_millis(TAKE_TIMEOUT_MS + lease_ms);
    let st = c
        .wait(
            |st| st.len() == 3 && st.iter().all(|s| s.requests_open == 0 && s.log_backlog == 0) && total(st, |s| s.aborts_released) == sent.len() as u64,
            "every plan to be given up",
        )
        .await;
    let freed = Instant::now();
    assert!(freed <= deadline, "freed {:?} after the timeout plus one lease", freed.saturating_duration_since(deadline));
    let last = sent.last().unwrap().4;
    assert!(freed <= last + Duration::from_millis(TAKE_TIMEOUT_MS + 1_500), "the abort, not the lease, freed them: {:?} after the last plan", freed - last);
    assert_eq!(total(&st, |s| s.presumed_aborts), sent.len() as u64, "one abort per plan, by its worker");
    for (id, _, _, plan, _) in &sent {
        for it in &plan.items {
            let item = ResourceRef { owner: it.resource, item: 0 };
            assert!(host.holder(item).map_or(true, |(r, _)| r != *id), "{id}: {item:?} is still held for it");
        }
        // Released, not left to run out: the owner's last word on the item for this request is a release.
        let log = host.hold_log();
        for it in &plan.items {
            let item = ResourceRef { owner: it.resource, item: 0 };
            let last = log.iter().rev().find(|e| e.item == item && e.request == *id);
            assert!(last.is_some_and(|e| !e.granted), "{id}: {item:?} was not released");
        }
        let (version, planned) = change_of(&c, 1, *id, 77_001 + id.seq).await.expect("listed");
        assert!(version > 0 && !planned, "{id} is listed with no plan after the abort");
    }
    // The retries: a new plan each, of a later attempt, taken and recorded.
    let mut taken = Taken::new();
    for (id, _, attempt, _, _) in &sent {
        let reply = client.request(*id, incident(id.seq)).await.expect("the retry is answered");
        let OpResult::Plan { plan, worker, attempt: again } = reply.result else { panic!("not a plan") };
        assert!(again > *attempt, "{id}: the retry is attempt {again}, after {attempt}");
        taken.insert(*id, (worker, again, plan));
    }
    let st = c.recorded(taken.len() as u64).await;
    assert_eq!(total(&st, |s| s.retries_after_abort) >= taken.len() as u64, true);
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    for id in taken.keys() {
        let (_, planned) = change_of(&c, 2, *id, 78_001 + id.seq).await.expect("listed");
        assert!(planned, "{id}: the retried plan is in the log");
    }
    assert_eq!(client.takes_refused(), 0);
    host.shutdown();
    c.stop().await;
}

/// The `Take` of a plan comes after the plan was given up (the client's link was down for longer than
/// the timeout). Every server refuses it, no server records the plan, and the log never says it was
/// taken; the client's retry then gets a new plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_after_the_abort_is_refused_by_every_server_and_never_recorded() {
    use rescuemesh::net::{encode, read_frame, write_frame};
    let c = Cluster::start("abort-late-take", |cfg| cfg.take_timeout_ms = TAKE_TIMEOUT_MS).await;
    let _host = c.resources(30).await;
    let client = c.client(&c.addrs);
    let id = RequestId { client: 9_202, seq: 1 };
    let OpResult::Plan { plan, worker, attempt } = client.request_without_take(id, incident(3)).await.unwrap().result else { panic!("not a plan") };
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.requests_open == 0) && total(st, |s| s.aborts_released) == 1, "the abort to be applied everywhere").await;
    for (n, a) in c.addrs.iter().enumerate() {
        let mut s = TcpStream::connect(a).await.unwrap();
        write_frame(&mut s, &encode(&Frame::Client(ClientMsg::Take { request: id, worker, attempt, plan: plan.clone() }))).await.unwrap();
        s.flush().await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let bytes = read_frame(&mut s).await.expect("an answer");
                if let Ok(Frame::Reply(r @ (NodeReply::TakeAck { .. } | NodeReply::TakeRefused { .. }))) = bincode::deserialize::<Frame>(&bytes) {
                    return r;
                }
            }
        })
        .await
        .expect("answered in time");
        assert!(matches!(answer, NodeReply::TakeRefused { request, .. } if request == id), "node {}: {answer:?}", n + 1);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for (n, a) in c.addrs.iter().enumerate() {
        let Ok(AdminResp::Confirmed(rows)) = admin(a, AdminReq::Confirmed).await else { panic!("no records") };
        assert!(!rows.iter().any(|r| r.request == id), "node {} records the plan given up", n + 1);
        let (_, planned) = change_of(&c, n + 1, id, 79_001 + n as u64).await.expect("listed");
        assert!(!planned, "node {}: the log says the plan was taken", n + 1);
    }
    let st = c.statuses().await;
    assert_eq!(total(&st, |s| s.takes_refused), 3);
    let OpResult::Plan { attempt: again, .. } = client.request(id, incident(3)).await.unwrap().result else { panic!("not a plan") };
    assert!(again > attempt);
    c.recorded(1).await;
    c.stop().await;
}

// ---------------------------------------------------------------------------------------------------
// Known issue 15: an outcome the log cannot record yet (design log D163)
// ---------------------------------------------------------------------------------------------------

/// One server is left for 8 s: it plans, the client takes the plans, and the log, without a majority, can
/// record none of them for longer than a node counts a command's tries (40, 6 s). Every one is recorded
/// once a second server is back: the proposer keeps what was not chosen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_that_waited_longer_than_the_retries_are_recorded_when_a_majority_returns() {
    let c = Cluster::start("late-record", |_| {}).await;
    let host = c.resources(60).await;
    let client = c.client(&c.addrs);
    for a in &c.addrs[1..] {
        admin(a, AdminReq::Silence { duration_ms: 8_000 }).await.unwrap();
    }
    let began = Instant::now();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let mut taken = Taken::new();
    for seq in 1..=20 {
        let id = RequestId { client: 9_300, seq };
        let OpResult::Plan { plan, worker, attempt } = client.request(id, incident(seq)).await.expect("the server that is left answers").result else { panic!("not a plan") };
        assert_eq!(worker, 1);
        taken.insert(id, (worker, attempt, plan));
    }
    assert!(began.elapsed() < Duration::from_millis(7_000), "the other two are still away: {:?}", began.elapsed());
    tokio::time::sleep(Duration::from_millis(7_200).saturating_sub(began.elapsed())).await;
    let st = status(&c.addrs[0]).await.unwrap();
    assert_eq!(st.completed_by_node.iter().map(|x| x.1).sum::<u64>(), 0, "nothing can be recorded without a majority");
    // The client is gone: no server can learn of the plans from it any more.
    drop(client);
    c.recorded(20).await;
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    host.shutdown();
    c.stop().await;
}

// ---------------------------------------------------------------------------------------------------
// Overload (design log D162)
// ---------------------------------------------------------------------------------------------------

/// `n` requests at the same moment; for each the plan taken, or that the service was busy.
async fn burst(client: &Client, n: u64, tag: u64) -> (Taken, u64, Duration) {
    let began = Instant::now();
    let mut tasks = Vec::new();
    for seq in 1..=n {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let id = RequestId { client: tag, seq };
            (id, client.request(id, incident(seq)).await)
        }));
    }
    let (mut taken, mut busy) = (Taken::new(), 0);
    for t in tasks {
        match t.await.unwrap() {
            (id, Ok(r)) => match r.result {
                OpResult::Plan { plan, worker, attempt } => drop(taken.insert(id, (worker, attempt, plan))),
                other => panic!("unexpected result {other:?}"),
            },
            (_, Err(ClientError::Busy { .. })) => busy += 1,
            (id, Err(e)) => panic!("{id}: {e:?}"),
        }
    }
    (taken, busy, began.elapsed())
}

/// Every planner thread at least 20 ms slower per plan, for the whole test.
async fn slowed(c: &Cluster) {
    for a in &c.addrs {
        admin(a, AdminReq::Slow { delay_ms: 20, duration_ms: 120_000 }).await.unwrap();
    }
}

/// Far more than the queues hold, all at once, from a client that wants to know at once: every request
/// gets a plan or a refusal, none is left to time out, and what was refused left nothing behind. The next
/// request is served as if nothing had been.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_beyond_the_queues_is_partly_refused_and_the_service_goes_on() {
    let c = Cluster::start("overload-fail", |_| {}).await;
    let host = c.resources(200).await;
    slowed(&c).await;
    let client = c.client(&c.addrs);
    client.set_on_busy(OnBusy::Fail);
    let (taken, busy, took) = burst(&client, 3_000, 9_401).await;
    assert_eq!(taken.len() as u64 + busy, 3_000);
    assert!(busy > 1_000, "3 x 128 fit at most at one moment: {busy} refused, {} planned", taken.len());
    // 3 x 64 on a machine that is fast enough; less where requests wait too long before they are bid for.
    assert!(taken.len() >= 64, "what fits is planned: {}", taken.len());
    assert!(took < Duration::from_secs(15), "{took:?}");
    let st = c.recorded(taken.len() as u64).await;
    assert!(total(&st, |s| s.busy_replies) > 0 && total(&st, |s| s.no_bids) > 0);
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    let started = Instant::now();
    let (after, busy, _) = burst(&client, 12, 9_402).await;
    assert_eq!((after.len(), busy), (12, 0), "room again");
    assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
    host.shutdown();
    c.stop().await;
}

/// The same kind of burst from a client whose middleware asks again: every request is planned in the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_requests_are_asked_again_by_the_middleware_until_they_are_planned() {
    let c = Cluster::start("overload-retry", |_| {}).await;
    let host = c.resources(200).await;
    slowed(&c).await;
    let client = Client::connect(&c.addrs, ClientConfig { timeout_ms: 1_000, max_timeout_ms: 4_000, deadline_ms: 60_000 });
    let (taken, busy, _) = burst(&client, 900, 9_411).await;
    assert_eq!((taken.len(), busy), (900, 0));
    assert!(client.busy_answers() > 0, "some were refused first");
    let st = c.recorded(900).await;
    assert_eq!(total(&st, |s| s.presumed_aborts), total(&st, |s| s.aborts_released) + total(&st, |s| s.aborts_overruled));
    c.check_outcomes(&taken).await;
    check_resources(&host, &taken);
    host.shutdown();
    c.stop().await;
}
