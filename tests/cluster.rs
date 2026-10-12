//! End-to-end tests: three real nodes in one process, talking over TCP on
//! loopback, driven through the same client middleware the load generator uses.

use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle};
use rescuemesh::types::*;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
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
            cfg.fsync = false;
            cfg.snapshot_every = 300;
            cfg.keep_tail = 50;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready && s.leader.is_some()).count() == 3, "all nodes ready").await;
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

    /// Poll until `cond` holds for the cluster status, or fail after ten seconds.
    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..200 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    /// Wait until every node has applied the same index, then require identical state.
    async fn assert_consistent(&self) -> Vec<NodeStatus> {
        let st = self.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.applied == st[0].applied && s.requests_open == 0), "replicas to converge").await;
        assert!(st.iter().all(|s| s.state_hash == st[0].state_hash), "replicas diverged: {st:#?}");
        st
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 20_000 })
    }

    async fn seed(&self, client: &Client, n: u64) {
        let kinds = ResourceKind::ALL;
        let mut tasks = Vec::new();
        for i in 0..n {
            let c = client.clone();
            tasks.push(tokio::spawn(async move {
                let spec = ResourceSpec { owner: 1, kind: kinds[(i % 10) as usize], quantity: 2, zone: (i * 7 % 256) as ZoneId, ttl_ms: 600_000 };
                c.request(RequestId { client: 9_000, seq: i }, ClientOp::OfferResource(spec)).await.unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    }

    async fn set_config(&self, change: impl Fn(&mut SharedConfig)) {
        let st = self.statuses().await;
        let mut cfg = st.iter().filter_map(|s| s.config.clone()).max_by_key(|c| c.version).unwrap();
        change(&mut cfg);
        cfg.version += 1;
        let version = cfg.version;
        assert!(matches!(admin(&self.addrs[0], AdminReq::SetConfig(cfg)).await.unwrap(), AdminResp::Ok));
        self.wait(|st| st.iter().all(|s| s.config.as_ref().unwrap().version == version), "config to apply").await;
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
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

async fn submit_many(client: &Client, base: u64, n: u64) -> Vec<(RequestId, Plan, NodeId, u32)> {
    let mut tasks = Vec::new();
    for seq in 0..n {
        let c = client.clone();
        tasks.push(tokio::spawn(async move {
            let id = RequestId { client: base, seq };
            match c.request(id, incident(seq)).await.expect("request answered").result {
                OpResult::Plan { plan, worker, attempt } => (id, plan, worker, attempt),
                other => panic!("unexpected result {other:?}"),
            }
        }));
    }
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.unwrap());
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serves_requests_and_replicas_agree() {
    let c = Cluster::start("basic").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 20).await;
    c.seed(&client, 300).await;
    let done = submit_many(&client, 1, 120).await;
    assert_eq!(done.len(), 120);
    assert!(done.iter().any(|d| !d.1.items.is_empty()), "plans assign resources");

    let st = c.assert_consistent().await;
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, 120, "each request completed exactly once");
    assert!(st.iter().any(|s| s.base_index > 0), "a snapshot was taken and the log compacted");

    // Spreading is checked with users who wait for each answer, as real users do: every bid then
    // sees the queues the earlier requests left. (All 120 requests above were sent in one instant,
    // before any assignment reached a queue, and such a burst may all go to one peer: D35.)
    let mut users = Vec::new();
    for u in 0..8u64 {
        let client = client.clone();
        users.push(tokio::spawn(async move {
            let mut workers = Vec::new();
            for seq in 0..10 {
                match client.request(RequestId { client: 50 + u, seq }, incident(seq + u)).await.expect("request answered").result {
                    OpResult::Plan { worker, .. } => workers.push(worker),
                    other => panic!("unexpected result {other:?}"),
                }
            }
            workers
        }));
    }
    let mut workers = Vec::new();
    for u in users {
        workers.extend(u.await.unwrap());
    }
    let share = |n: NodeId| workers.iter().filter(|w| **w == n).count();
    assert!((1..=3).filter(|n| share(*n) > 0).count() >= 2, "work was spread over more than one peer: {} / {} / {}", share(1), share(2), share(3));
    c.assert_consistent().await;
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_request_returns_the_stored_result() {
    let c = Cluster::start("retry").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 100).await;
    let id = RequestId { client: 5, seq: 1 };
    let first = client.request(id, incident(3)).await.unwrap();
    let before = c.assert_consistent().await;

    // The same request again, from a different connection, as a client would after a timeout.
    let second = c.client().request(id, incident(3)).await.unwrap();
    match (first.result, second.result) {
        (OpResult::Plan { plan: p1, worker: w1, attempt: a1 }, OpResult::Plan { plan: p2, worker: w2, attempt: a2 }) => {
            assert_eq!((p1, w1, a1), (p2, w2, a2));
        }
        other => panic!("unexpected results {other:?}"),
    }
    let after = c.assert_consistent().await;
    let total = |st: &[NodeStatus]| st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>();
    assert_eq!(total(&before), total(&after), "the retry did not run the request again");

    // An authoritative status read sees the completed request.
    let status = client.request(RequestId { client: 5, seq: 2 }, ClientOp::GetStatus(id)).await.unwrap();
    assert!(matches!(status.result, OpResult::Status(RequestState::Completed { .. })), "{:?}", status.result);
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_continues_while_the_coordinator_is_silent() {
    let c = Cluster::start("failover").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 20).await;
    c.seed(&client, 300).await;
    let leader = c.statuses().await[0].leader.unwrap();

    // Requests are in flight when the coordinator stops responding.
    let load = {
        let client = client.clone();
        tokio::spawn(async move { submit_many(&client, 7, 300).await })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    admin(&c.addrs[leader as usize - 1], AdminReq::Silence { duration_ms: 2_500 }).await.unwrap();

    let st = c
        .wait(|st| st.iter().any(|s| !s.silent && s.leader.map_or(false, |l| l != leader) && !s.eligible.contains(&leader)), "a new coordinator and the old one marked ineligible")
        .await;
    assert!(st.iter().any(|s| s.id == leader && s.silent));

    let done = load.await.unwrap();
    assert_eq!(done.len(), 300, "every request was answered despite the failure");

    // The silenced node comes back, catches up, and is let back in.
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "the node to rejoin").await;
    let st = c.assert_consistent().await;
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, 300, "no request completed twice, none lost");
    let rejoined = st.iter().find(|s| s.id == leader).unwrap();
    assert!(rejoined.recoveries >= 2, "startup plus one recovery after the silence");

    // And it takes work again. Not at once: its reliability measurement is low right
    // after the silence, so its bids lose until answered pings bring the cost back down.
    let mut elected = false;
    for round in 0..40 {
        let more = submit_many(&client, 100 + round, 30).await;
        if more.iter().any(|d| d.2 == leader) {
            elected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(elected, "the recovered node is elected for new work");
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_of_a_silent_worker_is_reassigned_once() {
    let c = Cluster::start("reassign").await;
    let client = c.client();
    // Static policy sends everything to node 3, and slow plans keep work in flight.
    c.set_config(|cfg| {
        cfg.policy = Policy::StaticId;
        cfg.plan_effort = 10;
    })
    .await;
    c.seed(&client, 200).await;
    admin(&c.addrs[2], AdminReq::Slow { delay_ms: 300, duration_ms: 10_000 }).await.unwrap();
    let load = {
        let client = client.clone();
        tokio::spawn(async move { submit_many(&client, 11, 12).await })
    };
    c.wait(|st| st.iter().any(|s| s.requests_open >= 6), "work to pile up on node 3").await;
    admin(&c.addrs[2], AdminReq::Silence { duration_ms: 3_000 }).await.unwrap();

    let done = load.await.unwrap();
    assert!(done.iter().any(|d| d.3 > 1 && d.2 != 3), "some requests finished on another peer as a later attempt");
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "node 3 to rejoin").await;
    // Let node 3 finish and submit the plans it was still computing.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let st = c.assert_consistent().await;
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, 12, "one accepted completion per request");
    assert!(st[0].reassignments > 0);
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_agree_on_a_fault_victim() {
    let c = Cluster::start("fault").await;
    assert!(matches!(admin(&c.addrs[0], AdminReq::Fault { victim: Some(2), duration_ms: Some(1_200) }).await.unwrap(), AdminResp::Ok));
    c.wait(|st| st.iter().any(|s| s.id == 2 && s.silent), "node 2 to go silent").await;
    let went_silent = std::time::Instant::now();
    c.wait(|st| st.iter().any(|s| s.id != 2 && !s.eligible.contains(&2)), "the others to notice").await;
    c.wait(|st| st.iter().any(|s| s.id == 2 && !s.silent), "node 2 to end its silence").await;
    // The victim is silent for the agreed time, measured on its own clock from when it applied the
    // decision (status is polled every 50 ms, so allow for that on both ends).
    let silent_for = went_silent.elapsed().as_millis();
    assert!((1_000..1_600).contains(&silent_for), "agreed 1200 ms, observed about {silent_for} ms");
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "node 2 to return").await;
    c.assert_consistent().await;
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn load_aware_policy_avoids_a_slow_peer() {
    let c = Cluster::start("slow").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 300).await;
    admin(&c.addrs[0], AdminReq::Slow { delay_ms: 80, duration_ms: 30_000 }).await.unwrap();
    // Eight users in a closed loop, so queues reflect each peer's speed instead of one large burst.
    let run = |base: u64, per_user: u64| {
        let client = client.clone();
        async move {
            let mut tasks = Vec::new();
            for u in 0..8u64 {
                let c = client.clone();
                tasks.push(tokio::spawn(async move {
                    let mut workers = Vec::new();
                    for seq in 0..per_user {
                        let id = RequestId { client: base + u, seq };
                        if let OpResult::Plan { worker, .. } = c.request(id, incident(seq + u)).await.unwrap().result {
                            workers.push(worker);
                        }
                    }
                    workers
                }));
            }
            let mut all = Vec::new();
            for t in tasks {
                all.extend(t.await.unwrap());
            }
            all
        }
    };
    // Warm up so the slow node's measurements reflect the delay, then measure.
    run(2_000, 8).await;
    let workers = run(3_000, 40).await;
    let count = |n: NodeId| workers.iter().filter(|w| **w == n).count();
    assert_eq!(workers.len(), 320);
    assert!(count(1) * 2 < count(2) && count(1) * 2 < count(3), "the slow peer should get well under half of what each fast peer gets: {} / {} / {}", count(1), count(2), count(3));
    c.stop().await;
}

/// The project's own failure model: the peers periodically agree on a victim themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_agreed_faults_do_not_interrupt_service() {
    let c = Cluster::start("periodic").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 300).await;
    c.set_config(|cfg| {
        cfg.fault_period_ms = 1_200;
        cfg.fault_max_ms = 1_300;
    })
    .await;

    // Four users in a closed loop for eight seconds.
    let until = std::time::Instant::now() + Duration::from_secs(8);
    let mut users = Vec::new();
    for u in 0..4u64 {
        let client = client.clone();
        users.push(tokio::spawn(async move {
            let mut answered = 0u64;
            let mut seq = 0;
            while std::time::Instant::now() < until {
                client.request(RequestId { client: 500 + u, seq }, incident(seq + u)).await.expect("answered during periodic faults");
                answered += 1;
                seq += 1;
            }
            answered
        }));
    }
    // Watch which nodes go silent, and that never more than one does.
    let mut silences = 0;
    let mut was_silent: Option<NodeId> = None;
    while std::time::Instant::now() < until {
        let st = c.statuses().await;
        let silent: Vec<NodeId> = st.iter().filter(|s| s.silent).map(|s| s.id).collect();
        assert!(silent.len() <= 1, "two nodes silent at once: {silent:?}");
        if silent.first().copied() != was_silent {
            if !silent.is_empty() {
                silences += 1;
            }
            was_silent = silent.first().copied();
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let mut answered = 0;
    for u in users {
        answered += u.await.unwrap();
    }
    assert!(silences >= 2, "the peers agreed on a victim at least twice in eight seconds, saw {silences}");
    assert!(answered > 50, "service continued: {answered} requests answered");

    // Turn it off (the node asked may be silent just now, so ask until one takes it) and converge.
    let mut cfg = c.statuses().await.iter().filter_map(|s| s.config.clone()).max_by_key(|x| x.version).unwrap();
    cfg.fault_period_ms = 0;
    cfg.version += 1;
    let version = cfg.version;
    for a in c.addrs.iter().cycle().take(30) {
        let _ = admin(a, AdminReq::SetConfig(cfg.clone())).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        if c.statuses().await.iter().all(|s| s.config.as_ref().unwrap().version >= version) {
            break;
        }
    }
    c.wait(
        |st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3 && s.config.as_ref().unwrap().fault_period_ms == 0),
        "faults to stop and all nodes to return",
    )
    .await;
    let st = c.assert_consistent().await;
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, answered, "every answered request completed exactly once");
    c.stop().await;
}

/// A node that falls behind by more than the retained log is restored from a snapshot, on real files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_far_behind_is_restored_from_a_snapshot() {
    let c = Cluster::start("snapshot").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 300).await;
    let st = c.assert_consistent().await;
    let leader = st[0].leader.unwrap();
    let victim = (1..=3u8).find(|n| *n != leader).unwrap();
    let behind_at = st[0].applied;

    admin(&c.addrs[victim as usize - 1], AdminReq::Silence { duration_ms: 2_500 }).await.unwrap();
    // Far more entries than a snapshot interval (300) plus the retained tail (50).
    let done = submit_many(&client, 21, 400).await;
    assert_eq!(done.len(), 400);
    let st = c.statuses().await;
    let live = st.iter().find(|s| s.id == leader).unwrap();
    assert!(live.base_index > behind_at, "the entries the victim is missing were compacted away ({} > {behind_at})", live.base_index);

    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "the victim to rejoin").await;
    let st = c.assert_consistent().await;
    let snapshots_sent: u64 = st.iter().map(|s| s.sent.snapshot.0).sum();
    assert!(snapshots_sent > 0, "a snapshot was transferred");
    let back = st.iter().find(|s| s.id == victim).unwrap();
    assert!(back.base_index > behind_at, "the victim's log now starts at the snapshot");
    assert!(back.recoveries >= 2);
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, 400);
    c.stop().await;
}

/// Wait for a settled cluster whose coordinator is not `not`; if it is, silence it briefly so
/// that another peer takes over.
async fn coordinator_other_than(c: &Cluster, not: NodeId) -> NodeId {
    for _ in 0..5 {
        let st = c
            .wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3 && s.leader.is_some() && s.leader == st[0].leader), "a settled cluster")
            .await;
        let leader = st[0].leader.unwrap();
        if leader != not {
            return leader;
        }
        admin(&c.addrs[leader as usize - 1], AdminReq::Silence { duration_ms: 1_000 }).await.unwrap();
        c.wait(|st| st.iter().any(|s| !s.silent && s.leader.map_or(false, |l| l != leader)), "another coordinator").await;
    }
    panic!("node {not} was elected coordinator every time");
}

/// Work that stays assigned for too long is given to another peer although its worker is alive.
/// The baseline policies exchange no bids, so only the coordinator knows that the work is overdue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_work_is_reassigned_under_a_baseline_policy() {
    let c = Cluster::start("overdue-static").await;
    let client = c.client();
    c.set_config(|cfg| {
        cfg.policy = Policy::StaticId;
        cfg.plan_effort = 10;
        cfg.work_timeout_ms = 300;
    })
    .await;
    c.seed(&client, 100).await;
    // The static policy elects node 3 and, when node 3 is replaced, node 2. A coordinator that is
    // node 2 would propose itself, so the case to test is a coordinator that is not the replacement.
    coordinator_other_than(&c, 2).await;
    admin(&c.addrs[2], AdminReq::Slow { delay_ms: 4_000, duration_ms: 20_000 }).await.unwrap();

    let started = std::time::Instant::now();
    let done = submit_many(&client, 31, 1).await;
    let took = started.elapsed().as_millis();
    assert_eq!((done[0].2, done[0].3), (2, 2), "node 2 finished it as attempt 2 (answered after {took} ms)");
    assert!(took < 3_000, "answered after {took} ms, before the slow worker could have finished");

    // Node 3 still finishes its plan, sees that the request is done, and drops the late result.
    c.wait(|st| st.iter().any(|s| s.id == 3 && s.jobs_stale == 1), "the old worker to discard its late result").await;
    let st = c.assert_consistent().await;
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 1);
    c.stop().await;
}

/// The coordinator's own overdue work is offered to the others. It cannot bid for its own
/// replacement, so the other peers must hear about the round some other way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_work_of_the_coordinator_itself_is_reassigned() {
    let c = Cluster::start("overdue-coordinator").await;
    let client = c.client();
    c.set_config(|cfg| {
        cfg.plan_effort = 10;
        cfg.work_timeout_ms = 300;
        // One bucket for the whole cost range: the nonce alone decides, so each peer wins a third
        // of the elections whatever it measures. (The three nodes of a test share one process, and
        // its CPU time, so their costs say little here.)
        cfg.bucket_micros = 1_000_000;
    })
    .await;
    c.seed(&client, 100).await;
    let leader = coordinator_other_than(&c, 0).await;
    admin(&c.addrs[leader as usize - 1], AdminReq::Slow { delay_ms: 4_000, duration_ms: 30_000 }).await.unwrap();

    // One request at a time. The first one the coordinator wins must come back from another peer
    // as a second attempt, not after the coordinator's 4 s.
    let mut moved = false;
    for seq in 0..60 {
        let started = std::time::Instant::now();
        let reply = client.request(RequestId { client: 41, seq }, incident(seq)).await.unwrap();
        let OpResult::Plan { worker, attempt, .. } = reply.result else { panic!("unexpected result") };
        assert_ne!(worker, leader, "request {seq} waited {} ms for the slow coordinator", started.elapsed().as_millis());
        if attempt > 1 {
            moved = true;
            break;
        }
    }
    assert!(moved, "the coordinator did not win a single request in 60");
    c.stop().await;
}

/// With two of three peers silent there is no majority: nothing may commit, and nothing is
/// answered. When they return, the request that waited is served once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_majority_nothing_commits_and_service_resumes_afterwards() {
    let c = Cluster::start("majority").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 50).await;
    let st = c.assert_consistent().await;
    let alone = st[0].leader.unwrap();
    for n in (1..=3u8).filter(|n| *n != alone) {
        admin(&c.addrs[n as usize - 1], AdminReq::Silence { duration_ms: 1_800 }).await.unwrap();
    }
    let commit_before = c.statuses().await.iter().find(|s| s.id == alone).unwrap().commit;

    let started = std::time::Instant::now();
    let waiting = {
        let client = client.clone();
        tokio::spawn(async move { submit_many(&client, 61, 1).await })
    };
    // The peer that is left steps down (it cannot reach a majority) and commits nothing.
    c.wait(|st| st.iter().any(|s| s.id == alone && s.role != "leader"), "the remaining peer to step down").await;
    let st = c.statuses().await;
    assert_eq!(st.iter().find(|s| s.id == alone).unwrap().commit, commit_before, "nothing committed without a majority");
    assert!(!waiting.is_finished(), "and the request was not answered");

    let done = waiting.await.unwrap();
    assert!(started.elapsed().as_millis() >= 1_000, "answered only after a majority was back ({} ms)", started.elapsed().as_millis());
    assert_eq!(done.len(), 1);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "all peers to return").await;
    let st = c.assert_consistent().await;
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 1, "the request completed once");
    c.stop().await;
}

/// A planned change of coordinator: no peer fails, nobody waits for a timeout, service continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_coordinator_role_can_be_handed_over_under_load() {
    let c = Cluster::start("transfer").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 100).await;
    let st = c.assert_consistent().await;
    let old = st[0].leader.unwrap();
    let to = old % 3 + 1;
    let elections: u64 = st.iter().map(|s| s.elections_started).sum();
    // A follower cannot hand over a role it does not hold.
    assert!(matches!(admin(&c.addrs[to as usize - 1], AdminReq::Transfer { to: old }).await.unwrap(), AdminResp::Err(_)));

    let load = {
        let client = client.clone();
        tokio::spawn(async move { submit_many(&client, 71, 200).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(matches!(admin(&c.addrs[old as usize - 1], AdminReq::Transfer { to }).await.unwrap(), AdminResp::Ok));
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.leader == Some(to)), "every peer to follow the new coordinator").await;
    assert_eq!(load.await.unwrap().len(), 200, "every request was answered");

    let st = c.assert_consistent().await;
    assert_eq!(st.iter().map(|s| s.elections_started).sum::<u64>(), elections + 1, "one election, started by the chosen peer");
    assert!(st.iter().all(|s| s.eligible.len() == 3), "nobody was suspected: {:?}", st[0].eligible);
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 200);
    // The peers that stayed followers were without a coordinator for less than the shortest election timeout (150 ms).
    let third = st.iter().find(|s| s.id != old && s.id != to).unwrap();
    assert!(third.leader_losses >= 1 && third.last_leaderless_ms < 150, "node {} was without a coordinator for {} ms", third.id, third.last_leaderless_ms);
    c.stop().await;
}

/// Lossy links on real nodes: every node drops a tenth of what it sends to its peers and sends
/// another tenth twice. Every protocol above the transport retries on its own, and every command
/// is conditional, so each request is still answered and completed exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_and_duplicated_peer_messages_are_survived() {
    let c = Cluster::start("lossy").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 100).await;
    for a in &c.addrs {
        assert!(matches!(admin(a, AdminReq::Chaos { drop_permille: 100, dup_permille: 100, duration_ms: 60_000 }).await.unwrap(), AdminResp::Ok));
    }
    // Eight users who wait for each answer, 25 requests each.
    let mut users = Vec::new();
    for u in 0..8u64 {
        let client = client.clone();
        users.push(tokio::spawn(async move {
            for seq in 0..25 {
                client.request(RequestId { client: 80 + u, seq }, incident(seq + u)).await.expect("answered over lossy links");
            }
        }));
    }
    for u in users {
        u.await.unwrap();
    }
    for a in &c.addrs {
        admin(a, AdminReq::Chaos { drop_permille: 0, dup_permille: 0, duration_ms: 0 }).await.unwrap();
    }
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "the cluster to settle once the links are clean").await;
    let st = c.assert_consistent().await;
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 200, "each request completed exactly once");
    let (dropped, twice): (u64, u64) = (st.iter().map(|s| s.chaos_dropped).sum(), st.iter().map(|s| s.chaos_duplicated).sum());
    assert!(dropped > 100 && twice > 100, "the faults were really injected: {dropped} dropped, {twice} sent twice");
    c.stop().await;
}
