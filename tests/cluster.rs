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
            // A slot holds a batch of commands, so requests sent together make few slots: a small
            // interval makes sure the tests take snapshots.
            cfg.snapshot_every = 100;
            cfg.keep_tail = 50;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready).count() == 3, "all nodes ready").await;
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

    // Spreading is checked with users who wait for each answer, as real users do: every bid then
    // sees the queues the earlier requests left. (All 120 requests above were sent in one instant,
    // before any assignment reached a queue, and such a burst may all go to one peer: D35.)
    let mut users = Vec::new();
    for u in 0..8u64 {
        let client = client.clone();
        users.push(tokio::spawn(async move {
            let mut workers = Vec::new();
            for seq in 0..40 {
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
    let st = c.assert_consistent().await;
    // Requests sent together share slots (a slot holds a batch), so the compaction is checked
    // after the users who wait for each answer, which make more slots.
    assert!(
        st.iter().any(|s| s.base_index > 0),
        "a snapshot was taken and the log compacted: (applied, base) {:?}",
        st.iter().map(|s| (s.applied, s.base_index)).collect::<Vec<_>>()
    );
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

/// There is no coordinator, so no peer is special: whichever one goes silent, the other two
/// keep serving, and the silent one comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_continues_while_any_one_peer_is_silent() {
    let c = Cluster::start("failover").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 20).await;
    c.seed(&client, 300).await;
    let mut total = 0;
    for victim in 1..=3u8 {
        // Requests are in flight when the peer stops responding.
        let load = {
            let client = client.clone();
            tokio::spawn(async move { submit_many(&client, 7 + victim as u64 * 1_000, 300).await })
        };
        tokio::time::sleep(Duration::from_millis(60)).await;
        admin(&c.addrs[victim as usize - 1], AdminReq::Silence { duration_ms: 2_500 }).await.unwrap();

        let st = c.wait(|st| st.iter().any(|s| !s.silent && !s.eligible.contains(&victim)), "the silent peer to be marked ineligible").await;
        assert!(st.iter().any(|s| s.id == victim && s.silent));

        let done = load.await.unwrap();
        assert_eq!(done.len(), 300, "node {victim} silent: every request was answered despite the failure");
        total += 300;

        // The silenced node comes back, catches up, and is let back in.
        c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "the node to rejoin").await;
        let st = c.assert_consistent().await;
        let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
        assert_eq!(completed, total, "node {victim} silent: no request completed twice, none lost");
        let rejoined = st.iter().find(|s| s.id == victim).unwrap();
        assert!(rejoined.recoveries >= 2, "startup plus one recovery after the silence");

        // And it takes work again. Not at once: its reliability measurement is low right
        // after the silence, so its bids lose until answered pings bring the cost back down.
        let mut elected = false;
        for round in 0..40 {
            let more = submit_many(&client, 100 + round + victim as u64 * 1_000, 30).await;
            total += 30;
            if more.iter().any(|d| d.2 == victim) {
                elected = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(elected, "the recovered node {victim} is elected for new work");
    }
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
    let (victim, other) = (3u8, 1u8);
    let behind_at = st[0].applied;

    admin(&c.addrs[victim as usize - 1], AdminReq::Silence { duration_ms: 5_000 }).await.unwrap();
    // Far more slots than a snapshot interval (100) plus the retained tail (50). Users who wait
    // for each answer, so that commands are not all batched into a few slots.
    let done = closed_loop(&client, 21, 8, 100).await;
    assert_eq!(done, 800);
    let st = c.statuses().await;
    let live = st.iter().find(|s| s.id == other).unwrap();
    assert!(live.base_index > behind_at, "the entries the victim is missing were compacted away ({} > {behind_at})", live.base_index);

    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "the victim to rejoin").await;
    let st = c.assert_consistent().await;
    let snapshots_sent: u64 = st.iter().map(|s| s.sent.snapshot.0).sum();
    assert!(snapshots_sent > 0, "a snapshot was transferred");
    let back = st.iter().find(|s| s.id == victim).unwrap();
    assert!(back.base_index > behind_at, "the victim's log now starts at the snapshot");
    assert!(back.recoveries >= 2);
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    assert_eq!(completed, 800);
    c.stop().await;
}

/// `users` users who each wait for the answer before sending the next of `per_user` requests.
/// Returns how many were answered.
async fn closed_loop(client: &Client, base: u64, users: u64, per_user: u64) -> usize {
    let mut tasks = Vec::new();
    for u in 0..users {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            for seq in 0..per_user {
                client.request(RequestId { client: base + u * 1_000, seq }, incident(seq + u)).await.expect("request answered");
            }
            per_user as usize
        }));
    }
    let mut n = 0;
    for t in tasks {
        n += t.await.unwrap();
    }
    n
}

/// Work that stays assigned for too long is given to another peer although its worker is alive.
/// The baseline policies exchange no bids; every peer that sees the work overdue proposes the
/// reassignment to the computed winner, and a second copy is stale.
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
    // The static policy elects node 3 and, when node 3 is replaced, node 2.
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

/// Overdue work of any peer is offered to the others: every eligible peer except the stuck
/// worker opens the round on its own clock, so nobody has to be told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_work_of_any_peer_is_reassigned() {
    let c = Cluster::start("overdue-any").await;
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
    for slow in [1u8, 3] {
        admin(&c.addrs[slow as usize - 1], AdminReq::Slow { delay_ms: 4_000, duration_ms: 30_000 }).await.unwrap();
        // One request at a time. The first one the slow peer wins must come back from another
        // peer as a second attempt, not after the slow peer's 4 s.
        let mut moved = false;
        for seq in 0..60 {
            let started = std::time::Instant::now();
            let reply = client.request(RequestId { client: 41 + slow as u64, seq }, incident(seq)).await.unwrap();
            let OpResult::Plan { worker, attempt, .. } = reply.result else { panic!("unexpected result") };
            assert_ne!(worker, slow, "request {seq} waited {} ms for slow node {slow}", started.elapsed().as_millis());
            if attempt > 1 {
                moved = true;
                break;
            }
        }
        assert!(moved, "node {slow} did not win a single request in 60");
        admin(&c.addrs[slow as usize - 1], AdminReq::Slow { delay_ms: 0, duration_ms: 0 }).await.unwrap();
    }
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
    c.assert_consistent().await;
    let alone = 1u8;
    for n in (1..=3u8).filter(|n| *n != alone) {
        admin(&c.addrs[n as usize - 1], AdminReq::Silence { duration_ms: 1_800 }).await.unwrap();
    }
    let chosen_before = c.statuses().await.iter().find(|s| s.id == alone).unwrap().chosen_upto;

    let started = std::time::Instant::now();
    let waiting = {
        let client = client.clone();
        tokio::spawn(async move { submit_many(&client, 61, 1).await })
    };
    // The peer that is left keeps proposing, but no slot can be chosen without a second vote.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let st = c.statuses().await;
    assert_eq!(st.iter().find(|s| s.id == alone).unwrap().chosen_upto, chosen_before, "nothing chosen without a majority");
    assert!(!waiting.is_finished(), "and the request was not answered");

    let done = waiting.await.unwrap();
    assert!(started.elapsed().as_millis() >= 1_000, "answered only after a majority was back ({} ms)", started.elapsed().as_millis());
    assert_eq!(done.len(), 1);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3), "all peers to return").await;
    let st = c.assert_consistent().await;
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 1, "the request completed once");
    c.stop().await;
}

/// A peer returns from a silence: it is first not ready (catching up), then ready but not yet
/// eligible, then eligible, and the replicas agree. The other two are never suspected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_peer_is_not_ready_then_ready_then_eligible() {
    let c = Cluster::start("rejoin").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 100).await;
    let load = {
        let client = client.clone();
        tokio::spawn(async move { closed_loop(&client, 90, 4, 60).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    admin(&c.addrs[1], AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
    // 0 silent, 1 back but not ready, 2 ready but not eligible, 3 ready and eligible.
    let mut stages = Vec::new();
    let mut ineligible_seen = false;
    let started = std::time::Instant::now();
    loop {
        let st = c.statuses().await;
        assert!(started.elapsed() < Duration::from_secs(15), "node 2 did not return: {st:#?}");
        let Some(n2) = st.iter().find(|s| s.id == 2) else { continue };
        for s in st.iter().filter(|s| s.id != 2 && !s.silent) {
            assert!(s.eligible.contains(&1) && s.eligible.contains(&3), "a healthy peer was suspected: {:?} by node {}", s.eligible, s.id);
            ineligible_seen |= !s.eligible.contains(&2);
        }
        let stage = if n2.silent {
            0
        } else if !n2.ready {
            1
        } else if !n2.eligible.contains(&2) {
            2
        } else {
            3
        };
        if stages.last() != Some(&stage) {
            stages.push(stage);
        }
        if stage == 3 && stages.len() > 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stages.first(), Some(&0));
    assert!(stages.windows(2).all(|w| w[0] < w[1]), "the stages went back: {stages:?}");
    assert!(ineligible_seen, "the others marked the silent peer ineligible");
    assert_eq!(load.await.unwrap(), 240);
    let st = c.assert_consistent().await;
    assert_eq!(st[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 240);
    assert!(st.iter().find(|s| s.id == 2).unwrap().recoveries >= 2);
    c.stop().await;
}

/// A status read issued after a completion was answered sees that completion, whichever peer
/// answers it (linearizable read through a barrier in the log).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_status_read_after_a_completion_sees_it() {
    let c = Cluster::start("read").await;
    let client = c.client();
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.seed(&client, 50).await;
    for seq in 0..20u64 {
        let id = RequestId { client: 95, seq };
        client.request(id, incident(seq)).await.unwrap();
        // Ask one peer only, in turn, so that each peer answers some reads.
        let one = Client::connect(&c.addrs[(seq % 3) as usize..=(seq % 3) as usize], ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 10_000 });
        let status = one.request(RequestId { client: 96, seq }, ClientOp::GetStatus(id)).await.unwrap();
        assert!(matches!(status.result, OpResult::Status(RequestState::Completed { .. })), "read {seq} from node {}: {:?}", seq % 3 + 1, status.result);
    }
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

/// Duplicate delivery on many independent connections is one logical incident.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicate_calls_across_connections_have_one_outcome() {
    let c = Cluster::start("concurrent-dedup").await;
    c.set_config(|cfg| cfg.plan_effort = 100).await;
    let id = RequestId { client: 7_777, seq: 1 };
    let op = incident(1);
    let mut calls = Vec::new();
    for _ in 0..24 {
        let client = c.client();
        let op = op.clone();
        calls.push(tokio::spawn(async move { client.request(id, op).await.unwrap().result }));
    }
    let mut outcomes = Vec::new();
    for call in calls {
        outcomes.push(call.await.unwrap());
    }
    let bytes = bincode::serialize(&outcomes[0]).unwrap();
    assert!(outcomes.iter().all(|o| bincode::serialize(o).unwrap() == bytes));
    let states = c.assert_consistent().await;
    assert_eq!(states[0].incidents, 1);
    assert_eq!(states[0].completed_by_node.iter().map(|x| x.1).sum::<u64>(), 1);
    c.stop().await;
}

/// A cached completion does not authorize a cloud status read without a log
/// barrier. Check each possible surviving minority, then heal and read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_cloud_minority_refuses_authoritative_reads_until_healed() {
    let c = Cluster::start("minority-reads").await;
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    let target = RequestId { client: 7_778, seq: 1 };
    c.client().request(target, incident(1)).await.unwrap();
    c.assert_consistent().await;
    for minority in 0..3 {
        for (i, addr) in c.addrs.iter().enumerate() {
            if i != minority {
                admin(addr, AdminReq::Silence { duration_ms: 5_000 }).await.unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let client = Client::connect(&c.addrs[minority..=minority], ClientConfig { timeout_ms: 100, max_timeout_ms: 200, deadline_ms: 700 });
        assert!(client.request(RequestId { client: 7_779, seq: minority as u64 }, ClientOp::GetStatus(target)).await.is_err(), "minority {} answered a quorum read", minority + 1);
        for addr in &c.addrs {
            admin(addr, AdminReq::Silence { duration_ms: 0 }).await.unwrap();
        }
        c.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.eligible.len() == 3), "healed read quorum").await;
        let result = client.request(RequestId { client: 7_780, seq: minority as u64 }, ClientOp::GetStatus(target)).await.unwrap();
        assert!(matches!(result.result, OpResult::Status(RequestState::Completed { .. })));
    }
    c.stop().await;
}

/// Reject invalid/truncated connections independently. A valid stream can split
/// a header across writes or combine multiple messages in one write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_fragmented_and_coalesced_tcp_sessions_do_not_poison_nodes() {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;
    let c = Cluster::start("bad-streams").await;
    for addr in &c.addrs {
        for bytes in [vec![0x20, 0, 0, 1], vec![0, 0, 0, 4, 255, 255, 255, 255], vec![0, 0, 0, 100, 1, 2, 3]] {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            socket.write_all(&bytes).await.unwrap();
            socket.shutdown().await.unwrap();
        }
        let payload = rescuemesh::net::encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)));
        let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
        frame.extend(payload);
        let mut socket = TcpStream::connect(addr).await.unwrap();
        for byte in &frame {
            socket.write_all(&[*byte]).await.unwrap();
        }
        socket.write_all(&[frame.clone(), frame].concat()).await.unwrap();
        for _ in 0..3 {
            let bytes = tokio::time::timeout(Duration::from_secs(2), rescuemesh::net::read_frame(&mut socket)).await.unwrap().unwrap();
            assert!(matches!(bincode::deserialize::<Frame>(&bytes).unwrap(), Frame::Reply(NodeReply::Admin(AdminResp::Status(_)))));
        }
    }
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    c.client().request(RequestId { client: 7_781, seq: 1 }, incident(1)).await.unwrap();
    c.assert_consistent().await;
    c.stop().await;
}
