//! A cloud peer. One event loop owns all protocol state: Raft, the replicated
//! state machine, open bid rounds, and the requests this node is working on.
//!
//! Parallelization model:
//!   - One async task (this loop) handles every message, timer and state change.
//!     Nothing else touches protocol state, so there are no locks around it.
//!   - Network reads and writes run in their own async tasks, one pair per
//!     connection, and talk to the loop through channels.
//!   - Response plans are computed on a fixed pool of OS threads, because the
//!     planner is CPU-bound and must not stall message handling.
//!
//! Request path:
//!   client --multicast--> all peers --bids--> local winner proposes Assign
//!   --Raft commit--> winner plans --Raft commit of Complete--> reply to client

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::loadmon::LoadMon;
use crate::net::{self, Chaos, MsgClass, NetStats, PeerNet, ReplyTx};
use crate::planner::{self, World, WorldView};
use crate::raft::storage::{Storage, WalStorage};
use crate::raft::{Apply, Out, Raft, RaftConfig, RaftEvent};
use crate::select;
use crate::sm::StateMachine;
use crate::types::*;
use crate::util::{now_ms, now_us, Clock, FirstSeen, SplitMix64};

/// How often an unapplied command is sent again, and how many times.
const CMD_RETRY_MS: u64 = 150;
const CMD_MAX_TRIES: u32 = 40;
/// Bid rounds tried for one request before this node stops driving it.
const MAX_ROUNDS: u32 = 40;
/// Replans after a resource conflict before giving up on resources.
const MAX_CONFLICT_RETRIES: u32 = 3;
/// Longest the loop works on queued events before it must tick and flush.
const BATCH_BUDGET: Duration = Duration::from_millis(10);
const LEADER_DUTY_MS: u64 = 50;
const PING_MS: u64 = 500;
const SAMPLE_MS: u64 = 200;
const GC_MS: u64 = 5_000;
const WAITER_TTL_MS: u64 = 120_000;

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub id: NodeId,
    /// Addresses of the other peers.
    pub peers: Vec<(NodeId, String)>,
    pub data_dir: PathBuf,
    pub fsync: bool,
    /// Planner threads.
    pub workers: usize,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub heartbeat_ms: u64,
    pub pre_vote: bool,
    pub check_quorum: bool,
    /// Take a snapshot after this many applied entries.
    pub snapshot_every: u64,
    /// Log entries kept behind a snapshot for peers that are only slightly behind.
    pub keep_tail: u64,
    /// How long to wait for the other peers' bids.
    pub bid_window_ms: u64,
    /// How long to wait for an assignment to commit before bidding again.
    pub assign_timeout_ms: u64,
    /// A peer that has not acknowledged the coordinator for this long is suspected.
    pub suspect_ms: u64,
    /// Measure whole-machine CPU instead of this process only.
    pub system_cpu: bool,
    /// Where to write the JSON-lines event log.
    pub event_log: Option<PathBuf>,
}

impl NodeConfig {
    pub fn new(id: NodeId, peers: Vec<(NodeId, String)>, data_dir: PathBuf) -> Self {
        NodeConfig {
            id,
            peers,
            data_dir,
            fsync: true,
            workers: 2,
            election_min_ms: 150,
            election_max_ms: 300,
            heartbeat_ms: 50,
            pre_vote: true,
            check_quorum: true,
            snapshot_every: 20_000,
            keep_tail: 2_000,
            bid_window_ms: 20,
            assign_timeout_ms: 250,
            suspect_ms: 400,
            system_cpu: false,
            event_log: None,
        }
    }
}

struct Job {
    request: RequestId,
    attempt: u32,
}

/// What a worker thread needs to compute one plan.
pub struct JobInput {
    spec: IncidentSpec,
    view: WorldView,
    effort: u32,
}

pub enum Event {
    Peer(NodeId, PeerMsg),
    Client {
        id: RequestId,
        op: ClientOp,
        reply: ReplyTx,
    },
    Admin(AdminReq, ReplyTx),
    /// A worker thread is about to start a job and asks for a fresh snapshot.
    JobStart {
        request: RequestId,
        attempt: u32,
        reply: std::sync::mpsc::SyncSender<Option<JobInput>>,
    },
    JobDone {
        request: RequestId,
        attempt: u32,
        plan: Plan,
        service_us: u64,
    },
    /// The log writer thread finished a sync request.
    Synced {
        ticket: u64,
        micros: u64,
    },
    Shutdown,
}

/// One bidding round for one attempt at one request.
struct Round {
    attempt: u32,
    round: u32,
    /// The worker being replaced; it may not bid for its own replacement.
    exclude: Option<NodeId>,
    bids: BTreeMap<NodeId, BidEntry>,
    decided: bool,
    /// This node decided it won and proposed the assignment, which has not been applied yet.
    won: bool,
    /// When this node made its bid in the current round.
    bid_at: Option<Instant>,
    /// Opened by the coordinator because the work has been assigned for too long. The other
    /// peers do not know about such a round unless they are told.
    overdue: bool,
    deadline: u64,
    fallback_at: u64,
    tried: u32,
}

struct Waiter {
    replies: Vec<ReplyTx>,
    spec: Option<IncidentSpec>,
    since: u64,
}

struct MyJob {
    attempt: u32,
    conflicts: u32,
    /// Sequence number of the completion this job is waiting for, once its plan is submitted.
    submitted: Option<u64>,
    /// When the bid that won this job was made (for the bid-age measurement).
    bid_at: Option<Instant>,
}

struct PendingCmd {
    cmd: Command,
    retry_at: u64,
    tries: u32,
}

#[derive(Default)]
struct Counters {
    elections_started: u64,
    times_leader: u64,
    jobs_done: u64,
    jobs_stale: u64,
    jobs_conflict: u64,
    bid_rounds: u64,
    bid_retries: u64,
    recoveries: u64,
    last_recovery_ms: u64,
    last_recovery_entries: u64,
    slow_fsyncs: u64,
    /// Client requests and bids dropped while this node was catching up.
    shed: u64,
    leader_losses: u64,
    last_leaderless_ms: u64,
    bid_age_us: u64,
    bid_age_n: u64,
}

/// JSON-lines event log. Lines are handed to a writer thread: a file write can
/// block for a long time on a busy disk, and the event loop must never wait for one.
struct EventLog {
    node: NodeId,
    tx: Option<std::sync::mpsc::Sender<String>>,
}

impl EventLog {
    fn open(node: NodeId, file: Option<std::fs::File>) -> Self {
        let tx = file.map(|mut f| {
            let (tx, rx) = std::sync::mpsc::channel::<String>();
            std::thread::spawn(move || {
                while let Ok(line) = rx.recv() {
                    let _ = writeln!(f, "{line}");
                }
            });
            tx
        });
        EventLog { node, tx }
    }

    fn write(&mut self, ev: &str, mut fields: serde_json::Value) {
        let Some(tx) = self.tx.as_ref() else { return };
        if let Some(m) = fields.as_object_mut() {
            m.insert("t_ms".into(), now_ms().into());
            m.insert("node".into(), self.node.into());
            m.insert("ev".into(), ev.into());
        }
        let _ = tx.send(fields.to_string());
    }
}

pub struct Node {
    cfg: NodeConfig,
    clock: Clock,
    raft: Raft,
    out: Out,
    sm: StateMachine,
    net: PeerNet,
    silent: Arc<AtomicBool>,
    chaos: Arc<Chaos>,
    stats: Arc<NetStats>,
    mon: LoadMon,
    rng: SplitMix64,
    job_tx: std::sync::mpsc::Sender<Job>,
    slow: Slowdown,

    next_seq: u64,
    pending: HashMap<u64, PendingCmd>,
    rounds: HashMap<RequestId, Round>,
    waiters: HashMap<RequestId, Waiter>,
    my_jobs: HashMap<RequestId, MyJob>,
    /// Resources named in plans this node has submitted but not yet seen applied.
    tentative: HashMap<ResourceId, (RequestId, u64)>,
    /// When this node first saw each open request at its current attempt, and each leased
    /// resource at its current version. Timeouts are measured from here, on this node's clock.
    work_seen: FirstSeen<RequestId>,
    lease_seen: FirstSeen<ResourceId>,
    next_sweep: u64,
    reads: HashMap<u64, (RequestId, RequestId, ReplyTx)>,
    next_token: u64,

    /// Entries at or below this index were already in the log at startup; their
    /// side effects (starting work, going silent) belong to a previous life.
    boot_floor: Index,
    silent_until: Option<u64>,
    rejoined_at: u64,
    rejoin_applied: Index,
    ready: bool,
    recovery_pending: bool,

    next_duty: u64,
    next_ping: u64,
    next_sample: u64,
    next_gc: u64,
    next_fault: u64,
    next_eligible_try: u64,
    expire_inflight: Option<u64>,
    suspect_at: HashMap<NodeId, u64>,
    ping_seq: u64,
    ping_open: HashMap<NodeId, (u64, bool)>,
    leaderless_since: Option<u64>,

    counters: Counters,
    log: EventLog,
}

/// Keep-alive traffic goes first (see `Node::run`). Forwarded commands are load, not keep-alive:
/// a retry covers one that waits too long.
fn route(ev: Event, high: &mut Vec<Event>, low: &mut std::collections::VecDeque<Event>) {
    let urgent = match &ev {
        Event::Peer(_, PeerMsg::Raft(_) | PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => true,
        Event::Admin(..) | Event::JobStart { .. } | Event::Synced { .. } | Event::Shutdown => true,
        Event::Peer(_, PeerMsg::Bid(_) | PeerMsg::CallForBids { .. } | PeerMsg::Forward(_)) | Event::Client { .. } | Event::JobDone { .. } => false,
    };
    if urgent {
        high.push(ev);
    } else {
        low.push_back(ev);
    }
}

/// What a node that is still catching up may drop: new work it cannot take anyway.
/// Status queries are kept, and so is everything in the urgent class.
fn sheddable(ev: &Event) -> bool {
    matches!(ev, Event::Client { op: ClientOp::SubmitIncident(_) | ClientOp::OfferResource(_), .. } | Event::Peer(_, PeerMsg::Bid(_) | PeerMsg::CallForBids { .. }))
}

/// Entries between snapshots for one node: a tenth longer per node ID, so that the peers do
/// not all rewrite their logs at the same log position.
fn snapshot_interval(every: u64, id: NodeId) -> u64 {
    let every = every.max(100);
    every + (id.max(1) as u64 - 1) * (every / 10)
}

/// A running node.
pub struct NodeHandle {
    pub events: mpsc::UnboundedSender<Event>,
    pub addr: std::net::SocketAddr,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl NodeHandle {
    /// Stop the node and free its port.
    pub async fn shutdown(self) {
        let _ = self.events.send(Event::Shutdown);
        tokio::time::sleep(Duration::from_millis(20)).await;
        for t in &self.tasks {
            t.abort();
        }
    }

    pub async fn wait(mut self) {
        if let Some(main) = self.tasks.pop() {
            let _ = main.await;
        }
    }
}

/// Start a node on an already bound listener.
pub fn start(cfg: NodeConfig, listener: TcpListener) -> std::io::Result<NodeHandle> {
    let addr = listener.local_addr()?;
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    let silent = Arc::new(AtomicBool::new(false));
    let stats = Arc::new(NetStats::default());
    let mut tasks = vec![tokio::spawn(net::serve(listener, events_tx.clone(), silent.clone(), stats.clone()))];

    // Planner thread pool.
    let (job_tx, job_rx) = std::sync::mpsc::channel::<Job>();
    let job_rx = Arc::new(Mutex::new(job_rx));
    let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
    for i in 0..cfg.workers.max(1) {
        let (rx, ev, slow) = (job_rx.clone(), events_tx.clone(), slow.clone());
        std::thread::Builder::new().name(format!("planner-{}-{i}", cfg.id)).spawn(move || worker_loop(rx, ev, slow))?;
    }

    let (node, peer_tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, silent, stats)?;
    tasks.extend(peer_tasks);
    tasks.push(tokio::spawn(node.run(events_rx)));
    Ok(NodeHandle { events: events_tx, addr, tasks })
}

impl Node {
    /// Everything of a node except its listener and planner threads: peer links, log, state
    /// machine. Jobs go to `job_tx`; a test can hold the other end instead of a planner pool.
    fn assemble(
        cfg: NodeConfig,
        events_tx: &mpsc::UnboundedSender<Event>,
        job_tx: std::sync::mpsc::Sender<Job>,
        slow: Slowdown,
        silent: Arc<AtomicBool>,
        stats: Arc<NetStats>,
    ) -> std::io::Result<(Node, Vec<tokio::task::JoinHandle<()>>)> {
        let clock = Clock::new();
        let chaos = Arc::new(Chaos::default());
        let (net, tasks) = PeerNet::start(cfg.id, &cfg.peers, silent.clone(), stats.clone(), chaos.clone());

        let peers: Vec<NodeId> = cfg.peers.iter().map(|p| p.0).collect();
        let mut all = peers.clone();
        all.push(cfg.id);
        all.sort_unstable();

        let mut rc = RaftConfig::new(cfg.id, peers);
        rc.election_min_ms = cfg.election_min_ms;
        rc.election_max_ms = cfg.election_max_ms;
        rc.heartbeat_ms = cfg.heartbeat_ms;
        rc.pre_vote = cfg.pre_vote;
        rc.check_quorum = cfg.check_quorum;
        rc.keep_tail = cfg.keep_tail;
        let synced_tx = events_tx.clone();
        let on_synced = Box::new(move |ticket, micros| {
            let _ = synced_tx.send(Event::Synced { ticket, micros });
        });
        let storage: Box<dyn Storage> = Box::new(WalStorage::open(cfg.data_dir.join("raft"), cfg.fsync, on_synced)?);
        let (raft, restore) = Raft::new(rc, storage, clock.ms(), now_us());
        let sm = match restore {
            Some((_, data)) => StateMachine::restore(&data),
            None => StateMachine::new(&all),
        };

        let file = match &cfg.event_log {
            Some(p) => {
                if let Some(dir) = p.parent() {
                    let _ = std::fs::create_dir_all(dir);
                }
                Some(std::fs::OpenOptions::new().create(true).append(true).open(p)?)
            }
            None => None,
        };

        let now = clock.ms();
        let node = Node {
            mon: LoadMon::new(cfg.workers as u32, cfg.system_cpu),
            rng: SplitMix64::from_time(cfg.id as u64),
            boot_floor: raft.last_index(),
            log: EventLog::open(cfg.id, file),
            cfg,
            clock,
            raft,
            out: Out::default(),
            sm,
            net,
            silent,
            chaos,
            stats,
            job_tx,
            slow,
            // Starting from the clock keeps sequence numbers unique across restarts.
            next_seq: now_us(),
            pending: HashMap::new(),
            rounds: HashMap::new(),
            waiters: HashMap::new(),
            my_jobs: HashMap::new(),
            tentative: HashMap::new(),
            work_seen: FirstSeen::new(),
            lease_seen: FirstSeen::new(),
            next_sweep: now + GC_MS,
            reads: HashMap::new(),
            next_token: 0,
            silent_until: None,
            rejoined_at: now,
            rejoin_applied: 0,
            ready: false,
            recovery_pending: false,
            next_duty: now,
            next_ping: now,
            next_sample: now,
            next_gc: now + GC_MS,
            next_fault: 0,
            next_eligible_try: 0,
            expire_inflight: None,
            suspect_at: HashMap::new(),
            ping_seq: 0,
            ping_open: HashMap::new(),
            leaderless_since: None,
            counters: Counters::default(),
        };
        Ok((node, tasks))
    }
}

/// Artificial slowdown shared with the planner threads: `(delay_ms, until_wall_ms)`.
type Slowdown = Arc<(AtomicU64, AtomicU64)>;

fn worker_loop(rx: Arc<Mutex<std::sync::mpsc::Receiver<Job>>>, events: mpsc::UnboundedSender<Event>, slow: Slowdown) {
    let world = World::new();
    loop {
        let job = {
            let guard = rx.lock().unwrap();
            guard.recv()
        };
        let Ok(job) = job else { return };
        // Ask for the snapshot only now, so a job that waited in the queue plans against current state.
        let (tx, input) = std::sync::mpsc::sync_channel(1);
        if events.send(Event::JobStart { request: job.request, attempt: job.attempt, reply: tx }).is_err() {
            return;
        }
        let Ok(Some(input)) = input.recv() else { continue };
        let started = Instant::now();
        let plan = planner::plan(&world, &input.view, job.request, &input.spec, input.effort);
        if now_ms() < slow.1.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(slow.0.load(Ordering::Relaxed)));
        }
        let service_us = started.elapsed().as_micros() as u64;
        if events.send(Event::JobDone { request: job.request, attempt: job.attempt, plan, service_us }).is_err() {
            return;
        }
    }
}

impl Node {
    fn id(&self) -> NodeId {
        self.cfg.id
    }

    fn is_silent(&self) -> bool {
        self.silent.load(Ordering::Relaxed)
    }

    /// Allowed to take new work: reachable, caught up, and eligible in replicated state.
    fn can_serve(&self) -> bool {
        !self.is_silent() && self.ready && self.sm.is_eligible(self.id())
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Event>) {
        let mut tick = tokio::time::interval(Duration::from_millis(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.log.write("start", serde_json::json!({ "last_index": self.raft.last_index(), "term": self.raft.term() }));
        // Events that wait their turn. Protocol traffic that keeps the cluster alive (Raft messages,
        // pings, disk reports, planner hand-offs) is handled first; client requests, bids and finished
        // plans wait here when the loop is saturated. Otherwise a busy coordinator that is also
        // catching a peer up answers heartbeats late, is declared dead, and the cluster flaps.
        let mut low: std::collections::VecDeque<Event> = std::collections::VecDeque::new();
        let mut last_backlog_log = 0u64;
        loop {
            let mut high: Vec<Event> = Vec::new();
            if low.is_empty() {
                tokio::select! {
                    ev = rx.recv() => {
                        let Some(ev) = ev else { return };
                        route(ev, &mut high, &mut low);
                    }
                    _ = tick.tick() => {}
                }
            } else {
                // Backlog: do not sleep, but give the other tasks a turn.
                tokio::task::yield_now().await;
            }
            for _ in 0..50_000 {
                match rx.try_recv() {
                    Ok(ev) => route(ev, &mut high, &mut low),
                    Err(_) => break,
                }
            }
            // A node that is still catching up cannot take work, and the other peers hold the
            // same client requests. Queueing them here only delays its own recovery.
            if !self.ready && !self.raft.is_leader() && !low.is_empty() {
                let before = low.len();
                low.retain(|ev| !sheddable(ev));
                self.counters.shed += (before - low.len()) as u64;
            }
            let started = Instant::now();
            let mut n = high.len();
            for ev in high {
                if matches!(ev, Event::Shutdown) {
                    return;
                }
                self.on_event(ev);
            }
            // Handle a batch per loop so one fsync covers many messages, but cut it short: heartbeats
            // and acknowledgements are sent after the batch.
            while started.elapsed() < BATCH_BUDGET {
                let Some(ev) = low.pop_front() else { break };
                self.on_event(ev);
                n += 1;
            }
            if started.elapsed().as_millis() >= 50 {
                self.log.write("slow_events", serde_json::json!({ "ms": started.elapsed().as_millis() as u64, "events": n }));
            }
            if low.len() > 2_000 && self.clock.ms() >= last_backlog_log + 1_000 {
                last_backlog_log = self.clock.ms();
                self.log.write("backlog", serde_json::json!({ "waiting": low.len() }));
            }
            let started = Instant::now();
            self.on_tick();
            let ticked = started.elapsed();
            self.pump();
            // A slow iteration delays heartbeats and can trigger elections, so it is worth recording.
            let total = started.elapsed();
            if total.as_millis() >= 50 {
                self.log.write("slow_loop", serde_json::json!({ "ms": total.as_millis() as u64, "tick_ms": ticked.as_millis() as u64, "applied": self.raft.applied_index() }));
            }
        }
    }

    /// Drive Raft to quiescence: replicate, send, apply, and repeat while applying produces more work.
    /// Disk writes happen on the log writer thread, so nothing here blocks.
    fn pump(&mut self) {
        loop {
            let now = self.clock.ms();
            self.raft.replicate(now, &mut self.out);
            self.raft.flush(&mut self.out);
            self.raft.replicate(now, &mut self.out);
            let out = std::mem::take(&mut self.out);
            if out.msgs.is_empty() && out.applies.is_empty() && out.events.is_empty() && out.reads.is_empty() {
                break;
            }
            for (to, m) in out.msgs {
                self.net.send(to, PeerMsg::Raft(m));
            }
            for ev in out.events {
                self.on_raft_event(ev);
            }
            for a in out.applies {
                self.on_apply(a);
            }
            for (token, _) in out.reads {
                self.on_read_ready(token);
            }
        }
        // Peers apply the same entries, so with one threshold they would all rewrite their logs at
        // the same moment and every commit would wait. Each node is offset by a tenth per ID.
        if self.raft.applied_index() >= self.raft.snapshot_index() + snapshot_interval(self.cfg.snapshot_every, self.id()) {
            let t = Instant::now();
            let data = self.sm.snapshot();
            let (bytes, encode_ms) = (data.len(), t.elapsed().as_millis() as u64);
            self.raft.compact(self.sm.applied, data);
            self.log.write("snapshot", serde_json::json!({ "index": self.sm.applied, "bytes": bytes, "encode_ms": encode_ms }));
        }
    }

    fn on_event(&mut self, ev: Event) {
        let now = self.clock.ms();
        match ev {
            Event::Peer(from, msg) => match msg {
                PeerMsg::Raft(m) => self.raft.handle(from, m, now, &mut self.out),
                PeerMsg::Bid(b) => self.on_bid(b),
                PeerMsg::CallForBids { request, attempt, round } => {
                    if self.join_round(request, attempt, round) {
                        self.try_decide(request, false);
                    }
                }
                PeerMsg::Forward(cmd) => {
                    // Only the coordinator orders commands; a misdirected forward is dropped and retried by its origin.
                    let _ = self.raft.propose(cmd);
                }
                PeerMsg::Ping { seq, sent_us } => self.net.send(from, PeerMsg::Pong { seq, sent_us }),
                PeerMsg::Pong { seq, sent_us } => {
                    self.mon.record_rtt(from, now_us().saturating_sub(sent_us));
                    if let Some(p) = self.ping_open.get_mut(&from) {
                        if p.0 == seq {
                            p.1 = true;
                        }
                    }
                }
            },
            Event::Client { id, op, reply } => self.on_client(id, op, reply),
            Event::Admin(req, reply) => self.on_admin(req, reply),
            Event::JobStart { request, attempt, reply } => {
                let input = self.job_input(request, attempt);
                if input.is_some() {
                    // The bid was a promise about this node's load; this is how old it is when used.
                    if let Some(at) = self.my_jobs.get_mut(&request).and_then(|j| j.bid_at.take()) {
                        self.counters.bid_age_us += at.elapsed().as_micros() as u64;
                        self.counters.bid_age_n += 1;
                    }
                }
                if input.is_none() {
                    self.mon.queue.fetch_sub(1, Ordering::Relaxed);
                    self.counters.jobs_stale += 1;
                }
                let _ = reply.send(input);
            }
            Event::JobDone { request, attempt, plan, service_us } => self.on_job_done(request, attempt, plan, service_us),
            Event::Synced { ticket, micros } => {
                // A slow disk delays commits without any protocol fault, so make it visible.
                if micros >= 100_000 {
                    self.log.write("slow_fsync", serde_json::json!({ "ms": micros / 1000 }));
                    self.counters.slow_fsyncs += 1;
                }
                if micros > 0 {
                    self.mon.record_fsync(micros);
                }
                self.raft.on_synced(ticket, micros, &mut self.out);
            }
            Event::Shutdown => {}
        }
    }

    // -----------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------

    /// Send a command for ordering and keep retrying until this node sees it applied.
    /// Every command is conditional, so a duplicate caused by a retry is harmless.
    fn submit(&mut self, kind: CmdKind) -> u64 {
        self.next_seq += 1;
        let seq = self.next_seq;
        let cmd = Command { origin: self.id(), seq, ts_ms: now_ms(), kind };
        self.dispatch(&cmd);
        self.pending.insert(seq, PendingCmd { cmd, retry_at: self.clock.ms() + CMD_RETRY_MS, tries: 0 });
        seq
    }

    fn dispatch(&mut self, cmd: &Command) {
        if self.raft.is_leader() {
            let _ = self.raft.propose(cmd.clone());
        } else if let Some(leader) = self.raft.leader() {
            self.net.send(leader, PeerMsg::Forward(cmd.clone()));
        }
    }

    fn retry_pending(&mut self, now: u64) {
        let due: Vec<u64> = self.pending.iter().filter(|(_, p)| p.retry_at <= now).map(|(s, _)| *s).collect();
        for seq in due {
            let p = self.pending.get_mut(&seq).unwrap();
            p.tries += 1;
            if p.tries > CMD_MAX_TRIES {
                self.pending.remove(&seq);
                if self.expire_inflight == Some(seq) {
                    self.expire_inflight = None;
                }
                continue;
            }
            p.retry_at = now + CMD_RETRY_MS;
            let cmd = p.cmd.clone();
            self.dispatch(&cmd);
        }
    }

    // -----------------------------------------------------------------------
    // Applying committed entries
    // -----------------------------------------------------------------------

    fn on_apply(&mut self, a: Apply) {
        let e = match a {
            Apply::Snapshot(index, data) => {
                self.sm = StateMachine::restore(&data);
                self.rounds.clear();
                self.boot_floor = self.boot_floor.max(index);
                self.log.write("snapshot_installed", serde_json::json!({ "index": index, "bytes": data.len() }));
                return;
            }
            Apply::Entry(e) => e,
        };
        let outcome = self.sm.apply(e.index, &e.cmd);
        let mine = e.cmd.origin == self.id();
        if mine {
            self.pending.remove(&e.cmd.seq);
            if self.expire_inflight == Some(e.cmd.seq) {
                self.expire_inflight = None;
            }
        }
        let live = e.index > self.boot_floor;
        let me = self.id();
        match &e.cmd.kind {
            CmdKind::Assign { request, worker, .. } => match outcome {
                Outcome::Ok => {
                    let bid_at = self.rounds.remove(request).and_then(|r| r.bid_at);
                    self.work_seen.age(*request, 1, self.clock.ms());
                    if *worker == me && live {
                        self.enqueue(*request, 1, bid_at);
                    }
                }
                Outcome::Duplicate => {
                    self.rounds.remove(request);
                }
                _ => {}
            },
            CmdKind::Reassign { request, old_attempt, worker, .. } => match outcome {
                Outcome::Ok => {
                    let bid_at = self.rounds.remove(request).and_then(|r| r.bid_at);
                    self.work_seen.age(*request, *old_attempt as u64 + 1, self.clock.ms());
                    self.log.write("reassigned", serde_json::json!({ "request": request.to_string(), "attempt": old_attempt + 1, "worker": worker }));
                    if *worker == me && live {
                        self.enqueue(*request, old_attempt + 1, bid_at);
                    }
                }
                Outcome::Stale => {
                    if self.rounds.get(request).map_or(false, |r| r.attempt <= old_attempt + 1) {
                        self.rounds.remove(request);
                    }
                }
                _ => {}
            },
            CmdKind::Complete { request, attempt, plan } => {
                if mine {
                    self.tentative.retain(|_, (r, _)| r != request);
                }
                if outcome == Outcome::Ok {
                    // The leases this plan took start now, as far as this node's clock is concerned.
                    let now = self.clock.ms();
                    for it in &plan.items {
                        if let Some(r) = self.sm.resources.get(&it.resource) {
                            self.lease_seen.age(r.id, r.version, now);
                        }
                    }
                }
                let my_attempt = self.my_jobs.get(request).map(|j| j.attempt);
                // A command that was retried can be in the log twice. Only the copy this job is
                // waiting for starts a new plan; reacting to both would plan the request twice.
                let awaited = self.my_jobs.get(request).and_then(|j| j.submitted) == Some(e.cmd.seq);
                match outcome {
                    Outcome::Ok | Outcome::Duplicate => {
                        self.my_jobs.remove(request);
                        self.rounds.remove(request);
                        self.reply_done(*request);
                    }
                    Outcome::Conflict if mine && awaited && my_attempt == Some(*attempt) => self.on_conflict(*request, *attempt),
                    Outcome::Stale if mine && my_attempt == Some(*attempt) => {
                        // Our attempt was superseded while we worked; the result is discarded.
                        self.my_jobs.remove(request);
                        self.counters.jobs_stale += 1;
                    }
                    _ => {}
                }
            }
            CmdKind::OfferResource { request, .. } => {
                if let Some((resource, _)) = self.sm.offers.get(request).copied() {
                    self.reply(*request, OpResult::ResourceOffered { resource });
                }
            }
            CmdKind::MarkIneligible { node } => {
                if outcome == Outcome::Ok {
                    self.log.write("ineligible", serde_json::json!({ "peer": node }));
                    if *node != me {
                        // Work held by the suspected peer goes back out for bids.
                        for (request, attempt) in self.sm.assigned_to(*node) {
                            self.start_round(request, attempt + 1, Some(*node), false);
                        }
                    }
                }
            }
            CmdKind::MarkEligible { node } => {
                self.suspect_at.remove(node);
                if outcome == Outcome::Ok {
                    self.log.write("eligible", serde_json::json!({ "peer": node }));
                }
            }
            CmdKind::FaultInject { fault_id, victim, duration_ms } => {
                if outcome == Outcome::Ok {
                    self.log.write("fault_agreed", serde_json::json!({ "fault_id": fault_id, "victim": victim, "duration_ms": duration_ms }));
                    // Obey only a live decision: entries replayed after a restart (`live`) or while
                    // catching up (`ready`) describe a window that has already passed. The duration
                    // counts from now, not from the coordinator's timestamp, so clocks that disagree
                    // between machines cannot shorten, stretch or cancel the fault.
                    if *victim == me && live && self.ready {
                        self.begin_silence(*duration_ms);
                    }
                }
            }
            CmdKind::SetConfig(c) => {
                if outcome == Outcome::Ok {
                    self.log.write("config", serde_json::json!({ "version": c.version, "policy": format!("{:?}", c.policy), "effort": c.plan_effort }));
                    self.next_fault = 0;
                }
            }
            CmdKind::Noop | CmdKind::ExpireLeases { .. } | CmdKind::Gc { .. } => {}
        }
    }

    fn on_raft_event(&mut self, ev: RaftEvent) {
        let now = self.clock.ms();
        match ev {
            RaftEvent::ElectionStarted { term, pre_vote } => {
                if !pre_vote {
                    self.counters.elections_started += 1;
                }
                self.log.write("election_started", serde_json::json!({ "term": term, "pre_vote": pre_vote, "silent": self.is_silent() }));
            }
            RaftEvent::BecameLeader { term, waited_ms } => {
                self.counters.times_leader += 1;
                self.suspect_at.clear();
                self.next_fault = 0;
                self.log.write("became_leader", serde_json::json!({ "term": term, "waited_ms": waited_ms }));
            }
            RaftEvent::SteppedDown { term } => {
                // Reads waiting for a leadership check will not get one from this node any more;
                // the client's retry reaches the new coordinator.
                self.reads.clear();
                self.log.write("stepped_down", serde_json::json!({ "term": term }));
            }
            RaftEvent::LeaderChanged { leader, term } => match leader {
                // Time without a coordinator is measured only while this node is up: a silenced
                // node's own silence is not a coordinator gap (it would count up to 20 s).
                None if !self.is_silent() => self.leaderless_since = Some(now),
                None => {}
                Some(l) => {
                    let gap = self.leaderless_since.take().map(|t| now - t);
                    if let Some(ms) = gap {
                        self.counters.leader_losses += 1;
                        self.counters.last_leaderless_ms = ms;
                    }
                    self.log.write("leader", serde_json::json!({ "leader": l, "term": term, "leaderless_ms": gap }));
                    // Commands that were waiting for a coordinator go to the new one now, not at
                    // their next retry, which can be most of a retry period away.
                    for p in self.pending.values_mut() {
                        p.retry_at = now;
                    }
                }
            },
            RaftEvent::SnapshotInstalled { .. } => {}
        }
    }

    // -----------------------------------------------------------------------
    // Client requests
    // -----------------------------------------------------------------------

    fn on_client(&mut self, id: RequestId, op: ClientOp, reply: ReplyTx) {
        match op {
            ClientOp::SubmitIncident(spec) => {
                if let Some(rec) = self.sm.requests.get(&id) {
                    if let Some(done) = &rec.done {
                        // A retry of a finished request gets the stored result; nothing runs again.
                        let result = OpResult::Plan { plan: done.plan.clone(), worker: rec.worker, attempt: rec.attempt };
                        self.send_reply(&reply, id, result);
                        return;
                    }
                    self.add_waiter(id, reply, Some(spec));
                    return;
                }
                self.add_waiter(id, reply, Some(spec));
                if self.can_serve() && !self.rounds.contains_key(&id) {
                    self.start_round(id, 1, None, false);
                }
            }
            ClientOp::OfferResource(spec) => {
                if let Some((resource, _)) = self.sm.offers.get(&id).copied() {
                    self.send_reply(&reply, id, OpResult::ResourceOffered { resource });
                    return;
                }
                self.add_waiter(id, reply, None);
                // A light write needs no worker election; the coordinator orders it directly.
                if self.raft.is_leader() && !self.is_silent() {
                    self.submit(CmdKind::OfferResource { request: id, spec });
                }
            }
            ClientOp::GetStatus(target) => {
                if self.raft.is_leader() && !self.is_silent() {
                    self.next_token += 1;
                    let token = self.next_token;
                    let now = self.clock.ms();
                    if self.raft.read_index(token, now, &mut self.out).is_ok() {
                        self.reads.insert(token, (id, target, reply));
                    }
                }
            }
        }
    }

    fn add_waiter(&mut self, id: RequestId, reply: ReplyTx, spec: Option<IncidentSpec>) {
        let now = self.clock.ms();
        let w = self.waiters.entry(id).or_insert(Waiter { replies: Vec::new(), spec: None, since: now });
        if !w.replies.iter().any(|r| r.same_channel(&reply)) {
            w.replies.push(reply);
        }
        if spec.is_some() {
            w.spec = spec;
        }
    }

    fn send_reply(&self, to: &ReplyTx, id: RequestId, result: OpResult) {
        if self.is_silent() {
            return;
        }
        self.stats.add(MsgClass::ClientOut, 0);
        let _ = to.send(NodeReply::Response { id, node: self.id(), result });
    }

    fn reply(&mut self, id: RequestId, result: OpResult) {
        if let Some(w) = self.waiters.remove(&id) {
            for r in &w.replies {
                self.send_reply(r, id, result.clone());
            }
        }
    }

    /// Answer everyone waiting on a request whose completion has committed.
    fn reply_done(&mut self, id: RequestId) {
        if !self.waiters.contains_key(&id) {
            return;
        }
        let Some(rec) = self.sm.requests.get(&id) else { return };
        let Some(done) = &rec.done else { return };
        let result = OpResult::Plan { plan: done.plan.clone(), worker: rec.worker, attempt: rec.attempt };
        self.reply(id, result);
    }

    fn on_read_ready(&mut self, token: u64) {
        // Leadership was confirmed by a majority after the read arrived, and this
        // node has applied everything up to the read index, so the answer is current.
        if let Some((id, target, reply)) = self.reads.remove(&token) {
            let state = self.sm.request_state(target);
            self.send_reply(&reply, id, OpResult::Status(state));
        }
    }

    // -----------------------------------------------------------------------
    // Worker election (bidding)
    // -----------------------------------------------------------------------

    fn make_bid(&mut self) -> BidEntry {
        // Work this node has just won counts as queued at once. Otherwise every request of a
        // burst sees the same idle queue and the whole burst goes to whichever peer is cheapest.
        let promised = self.rounds.values().filter(|r| r.won).count() as u32;
        let comps = self.mon.components(&self.sm.config, promised);
        BidEntry { node: self.id(), cost: select::cost_micros(&self.sm.config.weights, &comps), sample_version: self.mon.sample_version, nonce: self.rng.next_u64() }
    }

    /// Backpressure: a node whose queue is far past the shared limit stops bidding.
    fn can_bid(&self, exclude: Option<NodeId>) -> bool {
        self.can_serve() && exclude != Some(self.id()) && self.mon.queue_len() < self.sm.config.max_queue.saturating_mul(4)
    }

    fn start_round(&mut self, request: RequestId, attempt: u32, exclude: Option<NodeId>, overdue: bool) {
        if self.is_silent() || self.rounds.get(&request).map_or(false, |r| r.attempt >= attempt) {
            return;
        }
        self.counters.bid_rounds += 1;
        self.rounds
            .insert(request, Round { attempt, round: 0, exclude, bids: BTreeMap::new(), decided: false, won: false, bid_at: None, overdue, deadline: 0, fallback_at: 0, tried: 0 });
        self.open_round(request);
    }

    /// Begin (or restart) the current round: publish our bid, or decide directly for policies without bids.
    fn open_round(&mut self, request: RequestId) {
        let now = self.clock.ms();
        let policy = self.sm.config.policy;
        let Some(exclude) = self.rounds.get(&request).map(|r| r.exclude) else { return };
        let bid = if policy == Policy::Metric && self.can_bid(exclude) { Some(self.make_bid()) } else { None };
        let (bid_window, assign_timeout, me) = (self.cfg.bid_window_ms, self.cfg.assign_timeout_ms, self.id());
        let r = self.rounds.get_mut(&request).unwrap();
        r.bids.clear();
        r.decided = false;
        r.won = false;
        r.bid_at = bid.is_some().then(Instant::now);
        r.deadline = now + bid_window;
        r.fallback_at = now + assign_timeout;
        if let Some(entry) = bid {
            r.bids.insert(me, entry.clone());
            let msg = Bid { request, attempt: r.attempt, round: r.round, entry };
            for (peer, _) in &self.cfg.peers {
                self.net.send(*peer, PeerMsg::Bid(msg.clone()));
            }
        } else if r.overdue && policy == Policy::Metric {
            // The others learn of a round from its first bid. The coordinator opened this one and
            // cannot bid in it (the overdue work is its own, or its queue is full), so it says so;
            // otherwise nobody else would ever bid and the work would stay where it is.
            let msg = PeerMsg::CallForBids { request, attempt: r.attempt, round: r.round };
            for (peer, _) in &self.cfg.peers {
                self.net.send(*peer, msg.clone());
            }
        }
        self.try_decide(request, policy != Policy::Metric);
    }

    fn on_bid(&mut self, bid: Bid) {
        if !self.join_round(bid.request, bid.attempt, bid.round) {
            return;
        }
        if let Some(r) = self.rounds.get_mut(&bid.request) {
            r.bids.insert(bid.entry.node, bid.entry);
        }
        self.try_decide(bid.request, false);
    }

    /// Take part in a round another peer has opened (learned from its bid or its call for bids).
    /// Returns false if the round is out of date or this node cannot take part in it.
    fn join_round(&mut self, request: RequestId, attempt: u32, round: u32) -> bool {
        if self.sm.config.policy != Policy::Metric {
            return false;
        }
        // Ignore an attempt that has already been decided.
        let current_worker = match self.sm.requests.get(&request) {
            Some(rec) if rec.done.is_some() || rec.attempt >= attempt => return false,
            Some(rec) => Some(rec.worker),
            None if attempt != 1 => return false,
            None => None,
        };
        let known = self.rounds.get(&request).map(|r| (r.attempt, r.round));
        match known {
            Some(k) if (attempt, round) < k => return false,
            Some(k) if (attempt, round) == k => {}
            _ => {
                // A first attempt needs the incident itself, which only the client supplies.
                if attempt == 1 && !self.waiters.get(&request).map_or(false, |w| w.spec.is_some()) {
                    return false;
                }
                let tried = self.rounds.get(&request).map_or(0, |r| r.tried);
                if known.is_none() {
                    self.counters.bid_rounds += 1;
                }
                self.rounds.insert(
                    request,
                    Round {
                        attempt,
                        round,
                        exclude: current_worker,
                        bids: BTreeMap::new(),
                        decided: false,
                        won: false,
                        bid_at: None,
                        overdue: false,
                        deadline: 0,
                        fallback_at: 0,
                        tried,
                    },
                );
                self.open_round(request);
            }
        }
        true
    }

    /// Pick the winner once every expected bid is in (or the window has closed).
    /// Only the peer that believes it won proposes the assignment; the state
    /// machine re-checks the evidence, and the first valid proposal to commit wins.
    fn try_decide(&mut self, request: RequestId, force: bool) {
        let me = self.id();
        let Some(r) = self.rounds.get(&request) else { return };
        if r.decided {
            return;
        }
        let cands = select::candidates(&self.sm.eligible, r.exclude);
        let (attempt, overdue) = (r.attempt, r.overdue);
        let policy = self.sm.config.policy;
        let (winner, selection) = match policy {
            Policy::Metric => {
                let complete = cands.iter().all(|n| r.bids.contains_key(n));
                if !(complete || force) || r.bids.is_empty() {
                    return;
                }
                let bids: Vec<BidEntry> = r.bids.values().filter(|b| cands.contains(&b.node)).cloned().collect();
                let missing: Vec<NodeId> = cands.iter().copied().filter(|n| !r.bids.contains_key(n)).collect();
                let bucket = self.sm.config.bucket_micros;
                (select::winner_metric(&bids, bucket), Selection::Metric { bids, missing, bucket_micros: bucket, config_version: self.sm.config.version })
            }
            Policy::StaticId => (select::winner_static(&cands), Selection::StaticId),
            Policy::Random => (select::winner_random(&cands, request, attempt), Selection::Random),
        };
        self.rounds.get_mut(&request).unwrap().decided = true;
        if winner != Some(me) || !self.can_serve() {
            // The baselines exchange no messages, so the other peers do not know about a round the
            // coordinator opened for overdue work, and the winner would never propose itself. The
            // coordinator proposes for it; every replica checks the choice against replicated
            // state as it does for any assignment.
            if let Some(worker) = winner.filter(|w| *w != me && overdue && policy != Policy::Metric && attempt > 1 && self.raft.is_leader()) {
                self.submit(CmdKind::Reassign { request, old_attempt: attempt - 1, worker, selection });
            }
            return;
        }
        if attempt == 1 {
            let Some(spec) = self.waiters.get(&request).and_then(|w| w.spec.clone()) else { return };
            self.rounds.get_mut(&request).unwrap().won = true;
            self.submit(CmdKind::Assign { request, incident: spec, worker: me, selection });
        } else {
            self.rounds.get_mut(&request).unwrap().won = true;
            self.submit(CmdKind::Reassign { request, old_attempt: attempt - 1, worker: me, selection });
        }
    }

    fn scan_rounds(&mut self, now: u64) {
        let ids: Vec<RequestId> = self.rounds.iter().filter(|(_, r)| (!r.decided && now >= r.deadline) || now >= r.fallback_at).map(|(id, _)| *id).collect();
        for id in ids {
            let r = self.rounds.get_mut(&id).unwrap();
            if now >= r.fallback_at {
                // No assignment committed in time (lost proposal, silent winner, rejected evidence): bid again.
                r.tried += 1;
                if r.tried > MAX_ROUNDS {
                    self.rounds.remove(&id);
                    continue;
                }
                r.round += 1;
                self.counters.bid_retries += 1;
                self.open_round(id);
            } else {
                self.try_decide(id, true);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Doing the work
    // -----------------------------------------------------------------------

    fn enqueue(&mut self, request: RequestId, attempt: u32, bid_at: Option<Instant>) {
        let conflicts = self.my_jobs.get(&request).filter(|j| j.attempt == attempt).map_or(0, |j| j.conflicts);
        self.my_jobs.insert(request, MyJob { attempt, conflicts, submitted: None, bid_at });
        self.mon.queue.fetch_add(1, Ordering::Relaxed);
        let _ = self.job_tx.send(Job { request, attempt });
    }

    /// Snapshot for a job that is about to run, or `None` if the job is no longer ours.
    fn job_input(&mut self, request: RequestId, attempt: u32) -> Option<JobInput> {
        if self.my_jobs.get(&request).map(|j| j.attempt) != Some(attempt) {
            return None;
        }
        let rec = self.sm.requests.get(&request)?;
        if rec.done.is_some() || rec.attempt != attempt || rec.worker != self.id() {
            self.my_jobs.remove(&request);
            return None;
        }
        let spec = self.sm.incidents.get(&request)?.spec.clone();
        let tentative = &self.tentative;
        let view = self.sm.view(now_ms(), &|id| tentative.contains_key(&id));
        Some(JobInput { spec, view, effort: self.sm.config.plan_effort })
    }

    fn on_job_done(&mut self, request: RequestId, attempt: u32, plan: Plan, service_us: u64) {
        self.mon.queue.fetch_sub(1, Ordering::Relaxed);
        self.mon.record_service(service_us);
        if self.my_jobs.get(&request).map(|j| j.attempt) != Some(attempt) {
            self.counters.jobs_stale += 1;
            return;
        }
        self.counters.jobs_done += 1;
        let now = self.clock.ms();
        for it in &plan.items {
            self.tentative.insert(it.resource, (request, now));
        }
        // The result counts only if CompleteIfCurrent commits; until then it is provisional.
        let seq = self.submit(CmdKind::Complete { request, attempt, plan });
        if let Some(job) = self.my_jobs.get_mut(&request) {
            job.submitted = Some(seq);
        }
    }

    /// Another plan took one of our resources first. Plan again on fresh state,
    /// and after a few tries commit a plan that claims nothing and escalates.
    fn on_conflict(&mut self, request: RequestId, attempt: u32) {
        self.counters.jobs_conflict += 1;
        let Some(job) = self.my_jobs.get_mut(&request) else { return };
        job.conflicts += 1;
        if job.conflicts <= MAX_CONFLICT_RETRIES {
            self.enqueue(request, attempt, None);
            return;
        }
        let Some(inc) = self.sm.incidents.get(&request) else { return };
        let plan = Plan {
            priority: inc.spec.severity as u32 * 10_000,
            unmet: planner::requirements(inc.spec.category, inc.spec.severity),
            actions: vec![Action::Escalate],
            ..Plan::default()
        };
        let seq = self.submit(CmdKind::Complete { request, attempt, plan });
        if let Some(job) = self.my_jobs.get_mut(&request) {
            job.submitted = Some(seq);
        }
    }

    // -----------------------------------------------------------------------
    // Failure simulation and recovery
    // -----------------------------------------------------------------------

    fn begin_silence(&mut self, duration_ms: u64) {
        let now = self.clock.ms();
        self.silent.store(true, Ordering::Relaxed);
        self.silent_until = Some(now.saturating_add(duration_ms));
        self.ready = false;
        self.rounds.clear();
        self.leaderless_since = None;
        self.log.write("silent_start", serde_json::json!({ "duration_ms": duration_ms, "was_leader": self.raft.is_leader() }));
    }

    fn end_silence(&mut self) {
        let now = self.clock.ms();
        self.silent.store(false, Ordering::Relaxed);
        self.silent_until = None;
        self.rejoined_at = now;
        self.rejoin_applied = self.raft.applied_index();
        self.recovery_pending = true;
        self.log.write("silent_end", serde_json::json!({ "applied": self.rejoin_applied, "term": self.raft.term() }));
    }

    /// A returning node may not take work until it has heard from the current
    /// coordinator and applied everything the coordinator had committed.
    fn check_ready(&mut self, now: u64) {
        if self.ready || self.is_silent() {
            return;
        }
        let caught_up = if self.raft.is_leader() {
            self.raft.committed_in_term()
        } else {
            self.raft.leader().is_some() && self.raft.last_leader_contact() > self.rejoined_at && self.raft.applied_index() >= self.raft.leader_commit_seen()
        };
        if !caught_up {
            return;
        }
        self.ready = true;
        let ms = now - self.rejoined_at;
        self.counters.recoveries += 1;
        self.counters.last_recovery_ms = ms;
        self.counters.last_recovery_entries = self.raft.applied_index().saturating_sub(self.rejoin_applied);
        self.log.write(
            "recovered",
            serde_json::json!({
                "recovery_ms": ms,
                "entries_replayed": self.raft.applied_index().saturating_sub(self.rejoin_applied),
                "applied": self.raft.applied_index(),
                "after_silence": self.recovery_pending,
                "shed": self.counters.shed,
            }),
        );
        self.recovery_pending = false;
        // Pick up any open work that was assigned to us and that we are not already doing.
        for (request, attempt) in self.sm.assigned_to(self.id()) {
            if self.my_jobs.get(&request).map(|j| j.attempt) != Some(attempt) {
                self.enqueue(request, attempt, None);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Timers
    // -----------------------------------------------------------------------

    fn on_tick(&mut self) {
        let now = self.clock.ms();
        self.raft.tick(now, &mut self.out);
        if matches!(self.silent_until, Some(t) if now >= t) {
            self.end_silence();
        }
        self.check_ready(now);
        self.retry_pending(now);
        self.scan_rounds(now);

        // Ask to be let back in once caught up (also clears an agreed fault that was never detected).
        let me = self.id();
        let flagged = !self.sm.is_eligible(me) || matches!(self.sm.pending_fault, Some((_, v)) if v == me);
        if flagged && self.ready && !self.is_silent() && now >= self.next_eligible_try {
            self.next_eligible_try = now + 300;
            self.submit(CmdKind::MarkEligible { node: me });
        }

        if now >= self.next_sample {
            self.next_sample = now + SAMPLE_MS;
            self.mon.sample_cpu();
        }
        if now >= self.next_ping {
            self.next_ping = now + PING_MS;
            self.ping_seq += 1;
            for (peer, _) in &self.cfg.peers {
                if let Some((_, answered)) = self.ping_open.insert(*peer, (self.ping_seq, false)) {
                    self.mon.record_ping(*peer, answered);
                }
                self.net.send(*peer, PeerMsg::Ping { seq: self.ping_seq, sent_us: now_us() });
            }
        }
        if now >= self.next_duty {
            self.next_duty = now + LEADER_DUTY_MS;
            if self.raft.is_leader() && self.raft.committed_in_term() && !self.is_silent() {
                self.leader_duties(now);
            }
            self.waiters.retain(|_, w| now < w.since + WAITER_TTL_MS);
            if now >= self.next_sweep {
                self.next_sweep = now + GC_MS;
                let sm = &self.sm;
                self.work_seen.retain(|id| sm.open.contains(id));
                self.lease_seen.retain(|id| sm.resources.get(id).map_or(false, |r| r.lease.is_some()));
            }
            self.tentative.retain(|_, (_, t)| now < *t + 10_000);
        }
    }

    /// Periodic work done only by the current coordinator. Each item only
    /// proposes a conditional command; the decision itself is made by the log.
    fn leader_duties(&mut self, now: u64) {
        let wall = now_ms();

        // Failure detection: a timeout is a suspicion, not proof. A wrongly
        // suspected peer simply asks to be marked eligible again.
        let peers: Vec<NodeId> = self.cfg.peers.iter().map(|p| p.0).collect();
        for p in peers {
            if !self.sm.is_eligible(p) {
                continue;
            }
            let quiet = now.saturating_sub(self.raft.last_ack_ms(p));
            if quiet > self.cfg.suspect_ms && now >= self.suspect_at.get(&p).copied().unwrap_or(0) {
                self.suspect_at.insert(p, now + 1_000);
                self.log.write("suspect", serde_json::json!({ "peer": p, "quiet_ms": quiet }));
                self.submit(CmdKind::MarkIneligible { node: p });
            }
        }

        // Lease expiry. A lease runs for `lease_ms` from when this node saw it granted, on this
        // node's clock; the timestamp inside the lease was written by the worker's clock. (A node
        // that learns of a lease late, from a snapshot or after a restart, counts from then.)
        if self.expire_inflight.is_none() {
            let lease_ms = self.sm.config.lease_ms;
            let lease_seen = &mut self.lease_seen;
            let items: Vec<(ResourceId, u64)> =
                self.sm.resources.values().filter(|r| r.lease.is_some()).filter(|r| lease_seen.age(r.id, r.version, now) >= lease_ms).map(|r| (r.id, r.version)).collect();
            if !items.is_empty() {
                self.expire_inflight = Some(self.submit(CmdKind::ExpireLeases { items }));
            }
        }

        // Work that has been assigned for too long is offered to the other peers. Measured the
        // same way: from when this node saw the assignment.
        let timeout = self.sm.config.work_timeout_ms;
        let open: Vec<(RequestId, u32, NodeId)> = self.sm.open.iter().filter_map(|id| self.sm.requests.get(id).map(|r| (*id, r.attempt, r.worker))).collect();
        for (request, attempt, worker) in open {
            if self.work_seen.age(request, attempt as u64, now) >= timeout {
                self.start_round(request, attempt + 1, Some(worker), true);
            }
        }

        if now >= self.next_gc {
            self.next_gc = now + GC_MS;
            self.submit(CmdKind::Gc { before_ms: wall.saturating_sub(self.sm.config.retain_ms) });
        }

        // Fault injection: the coordinator nominates a victim and a duration, and
        // the choice takes effect only when a majority has committed it.
        let period = self.sm.config.fault_period_ms;
        if period > 0 {
            if self.next_fault == 0 {
                self.next_fault = now.saturating_add(period);
            } else if now >= self.next_fault {
                self.next_fault = now.saturating_add(period);
                let victim = self.sm.nodes[self.rng.below(self.sm.nodes.len() as u64) as usize];
                let max = self.sm.config.fault_max_ms.max(1_001);
                let duration_ms = self.rng.range(1_000, max);
                self.submit(CmdKind::FaultInject { fault_id: wall, victim, duration_ms });
            }
        }
    }

    // -----------------------------------------------------------------------
    // Control plane
    // -----------------------------------------------------------------------

    fn on_admin(&mut self, req: AdminReq, reply: ReplyTx) {
        let resp = match req {
            AdminReq::Status => AdminResp::Status(Box::new(self.status(true))),
            AdminReq::Sample => AdminResp::Status(Box::new(self.status(false))),
            AdminReq::Chaos { drop_permille, dup_permille, duration_ms } => {
                self.chaos.set(drop_permille, dup_permille, now_ms().saturating_add(duration_ms));
                self.log.write("chaos", serde_json::json!({ "drop_permille": drop_permille, "dup_permille": dup_permille, "duration_ms": duration_ms }));
                AdminResp::Ok
            }
            AdminReq::Silence { duration_ms } => {
                self.begin_silence(duration_ms);
                AdminResp::Ok
            }
            AdminReq::Burn { threads, duration_ms } => {
                // Bounded, because this request needs no authentication.
                let until = Instant::now() + Duration::from_millis(duration_ms.min(600_000));
                for _ in 0..threads.min(64) {
                    std::thread::spawn(move || {
                        let mut x = 1u64;
                        while Instant::now() < until {
                            for _ in 0..50_000 {
                                x = crate::util::mix(x);
                            }
                        }
                        std::hint::black_box(x);
                    });
                }
                self.log.write("burn", serde_json::json!({ "threads": threads, "duration_ms": duration_ms }));
                AdminResp::Ok
            }
            AdminReq::Slow { delay_ms, duration_ms } => {
                // Bounded like the CPU load: a planner thread sleeps for the delay.
                self.slow.0.store(delay_ms.min(60_000), Ordering::Relaxed);
                self.slow.1.store(now_ms().saturating_add(duration_ms), Ordering::Relaxed);
                self.log.write("slow", serde_json::json!({ "delay_ms": delay_ms, "duration_ms": duration_ms }));
                AdminResp::Ok
            }
            AdminReq::Fault { victim, duration_ms } => {
                if self.raft.leader().is_none() {
                    AdminResp::Err("no coordinator known".into())
                } else {
                    let victim = victim.unwrap_or_else(|| self.sm.nodes[self.rng.below(self.sm.nodes.len() as u64) as usize]);
                    let max = self.sm.config.fault_max_ms.max(1_001);
                    let duration_ms = duration_ms.unwrap_or_else(|| self.rng.range(1_000, max));
                    self.submit(CmdKind::FaultInject { fault_id: now_ms(), victim, duration_ms });
                    AdminResp::Ok
                }
            }
            AdminReq::Transfer { to } => {
                let now = self.clock.ms();
                if self.is_silent() {
                    AdminResp::Err("this node is silent".into())
                } else {
                    match self.raft.transfer_leadership(to, now, &mut self.out) {
                        Ok(()) => {
                            self.log.write("transfer", serde_json::json!({ "to": to }));
                            AdminResp::Ok
                        }
                        Err(e) => AdminResp::Err(e.into()),
                    }
                }
            }
            AdminReq::SetConfig(c) => {
                if let Err(e) = c.validate() {
                    AdminResp::Err(e)
                } else if c.version <= self.sm.config.version {
                    AdminResp::Err(format!("version must be greater than {}", self.sm.config.version))
                } else if self.raft.leader().is_none() {
                    AdminResp::Err("no coordinator known".into())
                } else {
                    self.submit(CmdKind::SetConfig(c));
                    AdminResp::Ok
                }
            }
        };
        let _ = reply.send(NodeReply::Admin(resp));
    }

    /// `with_hash` adds the state fingerprint, which encodes the whole state.
    fn status(&self, with_hash: bool) -> NodeStatus {
        let comps = self.mon.components(&self.sm.config, 0);
        NodeStatus {
            id: self.id(),
            role: self.raft.role().name().to_string(),
            term: self.raft.term(),
            leader: self.raft.leader(),
            commit: self.raft.commit_index(),
            applied: self.raft.applied_index(),
            last_index: self.raft.last_index(),
            base_index: self.raft.base_index(),
            silent: self.is_silent(),
            ready: self.ready,
            eligible: self.sm.eligible.iter().copied().collect(),
            queue_len: self.mon.queue_len(),
            state_hash: if with_hash { self.sm.hash() } else { 0 },
            config: Some(self.sm.config.clone()),
            cost: select::cost_micros(&self.sm.config.weights, &comps),
            components: comps,
            sent: self.stats.snapshot(),
            elections_started: self.counters.elections_started,
            times_leader: self.counters.times_leader,
            jobs_done: self.counters.jobs_done,
            jobs_stale: self.counters.jobs_stale,
            jobs_conflict: self.counters.jobs_conflict,
            bid_rounds: self.counters.bid_rounds,
            bid_retries: self.counters.bid_retries,
            recoveries: self.counters.recoveries,
            last_recovery_ms: self.counters.last_recovery_ms,
            last_recovery_entries: self.counters.last_recovery_entries,
            shed: self.counters.shed,
            fsync_us: self.mon.fsync_us(),
            slow_fsyncs: self.counters.slow_fsyncs,
            incidents: self.sm.incidents.len() as u64,
            resources: self.sm.resources.len() as u64,
            requests_open: self.sm.open.len() as u64,
            assigned_by_node: self.sm.stats.assigned.iter().map(|(k, v)| (*k, *v)).collect(),
            completed_by_node: self.sm.stats.completed.iter().map(|(k, v)| (*k, *v)).collect(),
            reassignments: self.sm.stats.reassignments,
            conflicts: self.sm.stats.conflicts,
            stale_completions: self.sm.stats.stale_completions,
            rejected: self.sm.stats.rejected,
            log_bytes: self.raft.log_bytes(),
            leader_losses: self.counters.leader_losses,
            last_leaderless_ms: self.counters.last_leaderless_ms,
            bid_age_us: self.counters.bid_age_us,
            bid_age_n: self.counters.bid_age_n,
            requests_kept: self.sm.requests.len() as u64,
            cpu_centis: crate::loadmon::process_cpu_centis(),
            rss_kb: crate::loadmon::rss_kb(),
            chaos_dropped: self.chaos.dropped.load(Ordering::Relaxed),
            chaos_duplicated: self.chaos.duplicated.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply() -> ReplyTx {
        mpsc::unbounded_channel().0
    }
    fn incident() -> IncidentSpec {
        IncidentSpec { reporter: 1, category: Category::Medical, zone: 0, severity: 1, created_ms: 0, ttl_ms: 1 }
    }
    fn bid() -> PeerMsg {
        PeerMsg::Bid(Bid { request: RequestId { client: 1, seq: 1 }, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 } })
    }
    fn call_for_bids() -> PeerMsg {
        PeerMsg::CallForBids { request: RequestId { client: 1, seq: 1 }, attempt: 2, round: 0 }
    }
    fn cmd() -> Command {
        Command { origin: 2, seq: 1, ts_ms: 0, kind: CmdKind::Noop }
    }
    fn is_urgent(ev: Event) -> bool {
        let (mut high, mut low) = (Vec::new(), std::collections::VecDeque::new());
        route(ev, &mut high, &mut low);
        assert_eq!(high.len() + low.len(), 1);
        !high.is_empty()
    }

    #[test]
    fn keep_alive_traffic_is_urgent_and_load_waits() {
        let id = RequestId { client: 1, seq: 1 };
        // What keeps the cluster alive.
        assert!(is_urgent(Event::Peer(2, PeerMsg::Raft(crate::raft::RaftMsg::RequestVoteResp { term: 1, granted: true }))));
        assert!(is_urgent(Event::Peer(2, PeerMsg::Ping { seq: 1, sent_us: 0 })));
        assert!(is_urgent(Event::Peer(2, PeerMsg::Pong { seq: 1, sent_us: 0 })));
        assert!(is_urgent(Event::Synced { ticket: 1, micros: 1 }));
        assert!(is_urgent(Event::Admin(AdminReq::Status, reply())));
        assert!(is_urgent(Event::Shutdown));
        // What is load.
        assert!(!is_urgent(Event::Client { id, op: ClientOp::SubmitIncident(incident()), reply: reply() }));
        assert!(!is_urgent(Event::Peer(2, bid())));
        assert!(!is_urgent(Event::Peer(2, call_for_bids())));
        assert!(!is_urgent(Event::Peer(2, PeerMsg::Forward(cmd()))));
        assert!(!is_urgent(Event::JobDone { request: id, attempt: 1, plan: Plan::default(), service_us: 1 }));
    }

    #[test]
    fn a_catching_up_node_sheds_new_work_only() {
        let id = RequestId { client: 1, seq: 1 };
        let offer = ResourceSpec { owner: 1, kind: ResourceKind::Medic, quantity: 1, zone: 0, ttl_ms: 1 };
        assert!(sheddable(&Event::Client { id, op: ClientOp::SubmitIncident(incident()), reply: reply() }));
        assert!(sheddable(&Event::Client { id, op: ClientOp::OfferResource(offer), reply: reply() }));
        assert!(sheddable(&Event::Peer(2, bid())));
        assert!(sheddable(&Event::Peer(2, call_for_bids())));
        // A status query is cheap and may be the reason someone is looking at this node.
        assert!(!sheddable(&Event::Client { id, op: ClientOp::GetStatus(id), reply: reply() }));
        // Commands other peers forward, and results of this node's own work, are not new work.
        assert!(!sheddable(&Event::Peer(2, PeerMsg::Forward(cmd()))));
        assert!(!sheddable(&Event::JobDone { request: id, attempt: 1, plan: Plan::default(), service_us: 1 }));
    }

    /// D50: a completion that was retried can be in the log twice. When it conflicts, only the
    /// copy the job is waiting for may start a new plan.
    #[tokio::test]
    async fn a_conflicting_completion_in_the_log_twice_starts_one_new_plan() {
        let dir = std::env::temp_dir().join(format!("rm-node-d50-{}", now_us()));
        let mut cfg = NodeConfig::new(1, Vec::new(), dir.clone());
        cfg.fsync = false;
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let (job_tx, jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (mut node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        node.sm.config.policy = Policy::StaticId;
        let mut index = 0;
        let mut apply = |node: &mut Node, origin: NodeId, seq: u64, kind: CmdKind| {
            index += 1;
            node.on_apply(Apply::Entry(crate::raft::Entry { term: 1, index, cmd: Command { origin, seq, ts_ms: 0, kind } }));
        };

        // One pump, and two requests both assigned to this node.
        let offer = RequestId { client: 99, seq: 1 };
        apply(&mut node, 2, 1, CmdKind::OfferResource { request: offer, spec: ResourceSpec { owner: 1, kind: ResourceKind::Pump, quantity: 1, zone: 0, ttl_ms: 1_000_000 } });
        let pump = node.sm.offers[&offer].0;
        let (r1, r2) = (RequestId { client: 1, seq: 1 }, RequestId { client: 1, seq: 2 });
        for (seq, request) in [(2, r1), (3, r2)] {
            apply(&mut node, 2, seq, CmdKind::Assign { request, incident: incident(), worker: 1, selection: Selection::StaticId });
        }
        assert_eq!(jobs.try_iter().count(), 2);

        // Both plans chose the pump. r2's is applied first and takes it.
        let item = PlanItem { resource: pump, version: node.sm.resources[&pump].version, kind: ResourceKind::Pump, zone: 0, eta: 1 };
        let plan = Plan { items: vec![item], ..Plan::default() };
        apply(&mut node, 1, 10, CmdKind::Complete { request: r2, attempt: 1, plan: plan.clone() });

        // r1's completion was submitted as seq 11, retried, and committed twice.
        node.my_jobs.get_mut(&r1).unwrap().submitted = Some(11);
        for _ in 0..2 {
            apply(&mut node, 1, 11, CmdKind::Complete { request: r1, attempt: 1, plan: plan.clone() });
        }
        assert_eq!(node.sm.stats.conflicts, 2, "both copies conflict in the state machine");
        assert_eq!(jobs.try_iter().count(), 1, "one new plan, not two");
        assert_eq!(node.my_jobs[&r1].conflicts, 1);
        assert_eq!(node.counters.jobs_conflict, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn peers_snapshot_at_different_log_positions() {
        let at: Vec<u64> = (1..=3).map(|id| snapshot_interval(20_000, id)).collect();
        assert_eq!(at, vec![20_000, 22_000, 24_000]);
        // A tiny or zero setting is raised instead of snapshotting on every loop iteration.
        assert_eq!(snapshot_interval(0, 1), 100);
        assert!(snapshot_interval(0, 3) > snapshot_interval(0, 2));
    }
}
