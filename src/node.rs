//! A cloud peer. One event loop owns all protocol state: the shared log, the
//! replicated state machine, open bid rounds, and the requests this node is working on.
//! There is no coordinator: every peer proposes to the log, and every ready peer runs the
//! periodic jobs (failure suspicion, lease expiry, overdue work, garbage collection, faults).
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
//!   --chosen in the shared log--> winner plans --Complete chosen--> reply to client
//!
//! In directory mode (`--resources directory`, design log D82) the winner plans from its copy of the
//! directory, claims every resource of the plan from its owner, and proposes `CompleteClaimed` only
//! once all are granted. The directory itself never goes through the log (D77).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::directory::claim::{ClaimRound, RoundConfig, RoundState};
use crate::directory::msg::{ClaimMsg, Claimer, DirMsg, RefuseReason, ResourceRef};
use crate::directory::net::ClaimNet;
use crate::directory::{Applied, DirConfig, Directory, Notice, SubId};
use crate::loadmon::LoadMon;
use crate::net::{self, Chaos, ClientConn, MsgClass, NetStats, PeerNet, ReplyTx};
use crate::paxos::storage::{Storage, WalStorage};
use crate::paxos::{Apply, Out, Paxos, PaxosConfig, PaxosEvent, PaxosMsg};
use crate::planner::{self, ResView, World, WorldView};
use crate::select;
use crate::sm::StateMachine;
use crate::types::*;
use crate::util::{now_ms, now_us, Clock, FirstSeen, SplitMix64};

mod changes;
mod direct;
mod trace;

use changes::ChangeIndex;

/// One client subscription to the directory (design log D140): the client's own number for it, and
/// the connection its pushes go back on.
struct ClientSub {
    sid: u64,
    reply: ReplyTx,
    conn: Arc<ClientConn>,
}
use direct::{Confirmed, DReq};

/// How often an unapplied command is sent again, and how many times.
const CMD_RETRY_MS: u64 = 150;
const CMD_MAX_TRIES: u32 = 40;
/// Bid rounds tried for one request before this node stops driving it.
const MAX_ROUNDS: u32 = 40;
/// Replans after a resource conflict before giving up on resources.
const MAX_CONFLICT_RETRIES: u32 = 3;
/// Longest the loop works on queued events before it must tick and flush.
const BATCH_BUDGET: Duration = Duration::from_millis(10);
/// How often every ready peer runs the periodic jobs the coordinator used to run.
const DUTY_MS: u64 = 50;
const PING_MS: u64 = 500;
const SAMPLE_MS: u64 = 200;
/// A peer proposes `Gc` if none has been applied for this long plus a second per node ID.
const GC_MS: u64 = 5_000;
const WAITER_TTL_MS: u64 = 120_000;
/// Directory mode: a new request that waited longer than this in the event queue is refused, not planned:
/// its client is about to ask again (design log D162). Well below the client's first timeout, 1 s.
const STALE_REQUEST: Duration = Duration::from_millis(400);
/// Status reads and resource offers: the peer of rank r acts after r times this.
const RANK_DELAY_MS: u64 = 100;
/// How long a server holds a task claim for a plan it has not applied yet before proposing it anyway
/// (design log D139).
const TASK_WAIT_MS: u64 = 2_000;
/// How often the directory copy deletes rows whose clients have gone quiet.
const DIR_EXPIRE_MS: u64 = 250;
/// Most incidents in one `ChangesSince` answer (design log D142); the client continues from `upto`.
const CHANGES_MAX: usize = 1_000;
/// Rows and changes pushed to one client connection and not yet written to it, beyond which it gets no
/// more until it reads (design log D145). The copy's own queue (`SUB_QUEUE`) holds the rest.
const SUB_BACKLOG: usize = crate::directory::SUB_QUEUE;
/// Rows looked at for subscription lists in one turn of the loop, about (design log D145).
const LIST_BUDGET: usize = 50_000;
/// Directory mode: the random wait before planning again after a refused claim.
const REPLAN_BACKOFF_MS: (u64, u64) = (10, 60);

/// Where a worker finds the resources it plans with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResourceSource {
    /// In the replicated state, offered with `OfferResource` and leased by `Complete` (Phase 1).
    Cloud,
    /// In the directory: resource clients publish themselves, and each one grants its own claims (D82).
    Directory,
}

impl ResourceSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            ResourceSource::Cloud => "cloud",
            ResourceSource::Directory => "directory",
        }
    }
}

impl std::str::FromStr for ResourceSource {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "cloud" => Ok(ResourceSource::Cloud),
            "directory" | "dir" => Ok(ResourceSource::Directory),
            _ => Err(format!("unknown resource source {s} (cloud or directory)")),
        }
    }
}

/// Directory mode: whether the shared log records `Started` and `Taken` (design log D84-). Nobody waits
/// for either; `Off` exists only to measure what recording costs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordMode {
    Background,
    Off,
}

impl RecordMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            RecordMode::Background => "background",
            RecordMode::Off => "off",
        }
    }
}

impl std::str::FromStr for RecordMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "background" | "on" => Ok(RecordMode::Background),
            "off" | "none" => Ok(RecordMode::Off),
            _ => Err(format!("unknown record mode {s} (background or off)")),
        }
    }
}

/// The longest a round waits for bids on a slow network (`Node::bid_window_ms`, design log D169).
const BID_WINDOW_MAX_MS: u64 = 200;

/// Directory mode: what a server with a full planner queue does (design log D162).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OverloadMode {
    /// It bids nothing and says nothing; the others wait the bid window for it, and a request that nobody
    /// bids for is bid again every `assign_timeout_ms` (the build before D162).
    Silent,
    /// It says `NoBid`, so nobody waits for it.
    Decline,
    /// It says `NoBid`, and a request that nobody bids for is answered with `Busy`.
    Reject,
}

impl OverloadMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            OverloadMode::Silent => "silent",
            OverloadMode::Decline => "decline",
            OverloadMode::Reject => "reject",
        }
    }
}

impl std::str::FromStr for OverloadMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "silent" => Ok(OverloadMode::Silent),
            "decline" => Ok(OverloadMode::Decline),
            "reject" => Ok(OverloadMode::Reject),
            _ => Err(format!("unknown overload mode {s} (silent, decline or reject)")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub id: NodeId,
    /// Addresses of the other peers.
    pub peers: Vec<(NodeId, String)>,
    pub data_dir: PathBuf,
    pub fsync: bool,
    /// Planner threads.
    pub workers: usize,
    /// Take a snapshot after this many applied slots.
    pub snapshot_every: u64,
    /// Chosen slots kept behind a snapshot for peers that are only slightly behind.
    pub keep_tail: u64,
    /// How long to wait for the other peers' bids.
    pub bid_window_ms: u64,
    /// How long to wait for an assignment to commit before bidding again.
    pub assign_timeout_ms: u64,
    /// A peer this node has not heard from for this long is suspected.
    pub suspect_ms: u64,
    /// Measure whole-machine CPU instead of this process only.
    pub system_cpu: bool,
    /// Where to write the JSON-lines event log.
    pub event_log: Option<PathBuf>,
    /// Where workers find resources (design log D82).
    pub resources: ResourceSource,
    /// The directory's timers (design log D80). Clients must use the same heartbeat.
    pub dir_heartbeat_ms: u64,
    pub dir_expiry_ms: u64,
    /// Directory mode: a plan is proposed only if at least this much of its leases is left, on this
    /// node's count; at most half the lease (D82).
    pub claim_margin_ms: u64,
    /// Directory mode: record `Started` and `Taken` in the shared log, or not (D84-).
    pub record: RecordMode,
    /// Keep a trace of every N-th request for the live view; 0: no trace (`node/trace.rs`).
    pub trace_every: u64,
    /// Directory mode, presumed abort (design log D150): a plan sent to the client and not taken this
    /// long after it was sent is given up, and its claims are released once the log accepts that. 0 never
    /// gives one up (the build before D150: it is forgotten with its request after 120 s).
    pub take_timeout_ms: u64,
    /// Directory mode: what a server with a full planner queue does (design log D162).
    pub overload: OverloadMode,
}

impl NodeConfig {
    pub fn new(id: NodeId, peers: Vec<(NodeId, String)>, data_dir: PathBuf) -> Self {
        NodeConfig {
            id,
            peers,
            data_dir,
            fsync: true,
            workers: 2,
            snapshot_every: 20_000,
            keep_tail: 2_000,
            bid_window_ms: 20,
            assign_timeout_ms: 250,
            suspect_ms: 400,
            system_cpu: false,
            event_log: None,
            resources: ResourceSource::Cloud,
            dir_heartbeat_ms: 2_000,
            dir_expiry_ms: 6_000,
            claim_margin_ms: 500,
            record: RecordMode::Background,
            trace_every: 0,
            take_timeout_ms: 2_000,
            overload: OverloadMode::Reject,
        }
    }
}

struct Job {
    request: RequestId,
    attempt: u32,
    /// Set when the job is no longer this node's (design log D84-): the planner stops early.
    cancel: Arc<AtomicBool>,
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
        /// The planner stopped early because the job was cancelled; `plan` is empty.
        cancelled: bool,
    },
    /// The log writer thread finished a sync request.
    Synced {
        ticket: u64,
        micros: u64,
    },
    Shutdown,
    /// A directory message from a client: its own row, a query, or a subscription. `conn` is the
    /// connection it came on (design log D145).
    Dir {
        msg: DirMsg,
        reply: ReplyTx,
        conn: Arc<ClientConn>,
    },
    /// A resource's answer to one of this node's claims.
    Claim(ClaimMsg),
    /// The client took this plan (design log D84-). Acknowledged on `reply`.
    Take {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
        plan: Plan,
        reply: ReplyTx,
    },
    /// The client had already taken another plan when this server's arrived; this names that plan.
    NotTaken {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
        plan: Plan,
    },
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
    /// Opened because the work has been assigned for too long (every eligible peer but the
    /// worker opens it on its own clock).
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
    /// Directory mode: the resources of the view the planner was given, by index (`ResView::id`).
    refs: Vec<ResourceRef>,
    /// Directory mode: plans made for this attempt, and resources refused to it (left out next time).
    plans: u32,
    skip: BTreeSet<ResourceRef>,
    /// Directory mode: when the latest view was read from the directory, on this node's clock.
    view_ms: u64,
    /// Shared with the planner thread running this job; set to stop it (design log D84-).
    cancel: Arc<AtomicBool>,
    /// Directory mode: the plan as sent to the client, once it has been sent, with the resources it holds
    /// (`claimed[i]` is `plan.items[i]`).
    sent: Option<(Plan, Vec<ResourceRef>)>,
    /// When the plan was sent, on this node's clock (design log D150).
    sent_at: u64,
    /// Presumed abort (D150): no `Take` came in time and `Aborted` has been proposed; the claims are kept
    /// until the log accepts it. `Take`s that arrive meanwhile wait here for the log's answer.
    aborting: bool,
    late_takes: Vec<ReplyTx>,
    /// While aborting: a report that the client took this plan came, and `Taken` was proposed so that
    /// the log decides between it and the abort.
    take_proposed: bool,
}

/// Directory mode: one plan's claims, from the first claim until the log decides.
struct Claiming {
    round: ClaimRound,
    plan: Plan,
    claimed: Vec<ResourceRef>,
    started: Instant,
    /// `CompleteClaimed` has been submitted; the round waits for the log.
    proposed: bool,
}

struct PendingCmd {
    cmd: Command,
    retry_at: u64,
    tries: u32,
}

/// Client operations that the peers take in turn (see `rank`).
enum Delayed {
    Offer(ResourceSpec),
    Read(RequestId, ReplyTx),
    /// Directory mode: record the client's choice in the log if nobody has yet (design log D90).
    Taken {
        worker: NodeId,
        attempt: u32,
        plan: Plan,
    },
    /// A contest report or a task claim to put in the log (design log D132, D134), unless another
    /// server's copy is applied first.
    Record(CmdKind),
}

#[derive(Default)]
struct Counters {
    dir_lists_sent: u64,
    dir_notifies_sent: u64,
    changes_answered: u64,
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
    bid_age_us: u64,
    bid_age_n: u64,
    // Directory mode (design log D84-); see `NodeStatus` for their meaning.
    late_bids: u64,
    late_bid_stops: u64,
    already_taken_replies: u64,
    rebids_after_suspicion: u64,
    wrong_suspicions: u64,
    jobs_cancelled: u64,
    accept_conflicts: u64,
    takes: u64,
    not_taken_in: u64,
    // Presumed abort (design log D150); see `NodeStatus`.
    presumed_aborts: u64,
    aborts_released: u64,
    aborts_overruled: u64,
    takes_refused: u64,
    retries_after_abort: u64,
    abort_release_ms: u64,
    aborts_deferred: u64,
    // Overload (design log D162); see `NodeStatus`.
    no_bids: u64,
    busy_replies: u64,
    busy_at_once: u64,
    strangers: u64,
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
    paxos: Paxos,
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

    trace: Option<trace::Trace>,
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
    /// Status reads waiting for their barrier: sequence number of the `Noop` -> (request, target, reply).
    reads: HashMap<u64, (RequestId, RequestId, ReplyTx)>,
    /// Reads and offers waiting for this node's turn: `(due, request, what)`.
    delayed: Vec<(u64, RequestId, Delayed)>,

    /// Slots at or below this were already chosen at startup; their side effects
    /// (starting work, going silent) belong to a previous life.
    boot_floor: Index,
    silent_until: Option<u64>,
    rejoined_at: u64,
    rejoin_applied: Index,
    ready: bool,
    recovery_pending: bool,

    next_duty: u64,
    next_ping: u64,
    next_sample: u64,
    /// Propose `Gc` at this time unless one is applied first.
    next_gc: u64,
    next_fault: u64,
    /// When a `FaultInject` last took effect, on this node's clock (0: never).
    last_fault_ok: u64,
    next_eligible_try: u64,
    expire_inflight: Option<u64>,
    suspect_at: HashMap<NodeId, u64>,
    /// When this node last heard anything from each peer, on its own clock.
    last_heard: HashMap<NodeId, u64>,
    ping_seq: u64,
    ping_open: HashMap<NodeId, (u64, bool)>,

    counters: Counters,
    log: EventLog,

    /// This node's copy of the directory (design log D77), in memory only.
    dir: Directory,
    next_dir_expire: u64,
    /// Clients' subscriptions to the directory, by the copy's own subscription number (design log D140).
    client_subs: BTreeMap<SubId, ClientSub>,
    /// The same, by connection and the client's number for it.
    sub_index: HashMap<(u64, u64), SubId>,
    /// Subscriptions owed a full list: new ones, and all of them after a silence.
    subs_to_list: BTreeSet<SubId>,
    /// Subscriptions with something to send that wait: their connection has a backlog, or the loop's
    /// budget for lists is spent (design log D145).
    subs_waiting: BTreeSet<SubId>,
    /// Where each incident last changed in the log, on this node (design log D142).
    changes: ChangeIndex,
    claim_net: ClaimNet,
    /// Directory mode: the claims of the plan this node is working on, per request.
    claiming: HashMap<RequestId, Claiming>,
    /// Rounds that are over, kept until their leases have ended: a late grant to a failed round is
    /// released, a repeated grant to an accepted one is left alone. `(drop at, round)`.
    closed_rounds: Vec<(u64, ClaimRound)>,
    /// Plans waiting for their backoff: `(due, request, attempt)`.
    replans: Vec<(u64, RequestId, u32)>,
    claim_counters: ClaimCounters,

    /// Directory mode without the log in the request path (`direct.rs`, design log D84-): requests not
    /// yet confirmed, this server's own records of confirmed ones, the peers it suspects (since when,
    /// on its own clock), and which peers have said they are ready.
    dreqs: HashMap<RequestId, DReq>,
    confirmed: HashMap<RequestId, Confirmed>,
    /// Plans given up by presumed abort that this server knows of without the log: its own with
    /// `--record off` (design log D150), with when they were given up.
    aborted_here: HashMap<RequestId, (BTreeSet<(u32, NodeId)>, u64)>,
    /// Requests with a `Take`, `NotTaken` or `AlreadyTaken` waiting in the event queue, gathered when an
    /// abort is due (design log D157): their plans are not given up while their answer waits.
    answers_waiting: BTreeSet<RequestId>,
    suspected: HashMap<NodeId, u64>,
    peer_ready: HashMap<NodeId, bool>,
    /// When each peer last said that its queue is full, on this node's clock: for any incident, and for a
    /// critical one too (design log D162). A bid from it clears it.
    peer_full: HashMap<NodeId, [Option<u64>; 2]>,
    /// Directory mode: this node's bids in rounds it has not decided yet (design log D162).
    open_bids: std::collections::HashSet<(RequestId, u32)>,
    /// When this node last told its peers so for a request it answered with `Busy` at once.
    full_said: [Option<u64>; 2],
    /// Peer messages sent by the directory-mode code, kept for the tests to read.
    #[cfg(test)]
    outbox: Vec<(NodeId, PeerMsg)>,
}

/// Keep-alive traffic goes first (see `Node::run`): the shared log (including `Alive` and
/// catch-up), pings, disk reports, the control plane. Bids, client requests and finished plans
/// are load.
fn route(ev: Event, high: &mut Vec<Event>, low: &mut std::collections::VecDeque<(Instant, Event)>, direct: bool) {
    let urgent = match &ev {
        // In directory mode nobody waits for the log (design log D90): only what keeps peers alive and
        // brings a returning peer up to date goes first; the Paxos phases wait behind the load.
        Event::Peer(_, PeerMsg::Paxos(m)) => !direct || keeps_alive(m),
        Event::Peer(_, PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => true,
        Event::Admin(..) | Event::JobStart { .. } | Event::Synced { .. } | Event::Shutdown => true,
        Event::Peer(_, PeerMsg::Bid(_) | PeerMsg::NoBid { .. }) | Event::Client { .. } | Event::JobDone { .. } => false,
        // A claim's lease is already running at the resource, so its answer does not wait.
        Event::Claim(_) => true,
        // Directory rows, heartbeats, queries and tables between servers are load.
        Event::Peer(_, PeerMsg::Dir(_)) | Event::Dir { .. } => false,
        // The client's choice of plan, and a peer's answer that it already knows it, are client traffic.
        Event::Take { .. } | Event::NotTaken { .. } | Event::Peer(_, PeerMsg::AlreadyTaken { .. }) => false,
    };
    if urgent {
        high.push(ev);
    } else {
        low.push_back((Instant::now(), ev));
    }
}

/// The shared-log messages that stay urgent in directory mode: liveness and catch-up.
fn keeps_alive(m: &PaxosMsg) -> bool {
    matches!(m, PaxosMsg::Alive { .. } | PaxosMsg::CatchUp { .. } | PaxosMsg::Slots { .. } | PaxosMsg::Snapshot { .. } | PaxosMsg::Compacted { .. })
}

/// What a node that is still catching up may drop: new work it cannot take anyway.
/// Status queries are kept, and so is everything in the urgent class.
fn sheddable(ev: &Event) -> bool {
    matches!(ev, Event::Client { op: ClientOp::SubmitIncident(_) | ClientOp::OfferResource(_), .. } | Event::Peer(_, PeerMsg::Bid(_) | PeerMsg::NoBid { .. }))
}

/// This node's turn for a client operation that one peer is enough for: its position in an
/// order of the peers drawn from the request ID. The order changes with every request, so no
/// peer is special; rank 0 acts at once, the others only if it has not after their delay.
fn rank(id: RequestId, me: NodeId, nodes: &[NodeId]) -> usize {
    let key = |n: NodeId| (crate::util::mix(id.client ^ crate::util::mix(id.seq) ^ n as u64), n);
    let mine = key(me);
    nodes.iter().filter(|n| **n != me && key(**n) < mine).count()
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

        let mut pc = PaxosConfig::new(cfg.id, peers.clone());
        pc.keep_tail = cfg.keep_tail;
        let synced_tx = events_tx.clone();
        let on_synced = Box::new(move |ticket, micros| {
            let _ = synced_tx.send(Event::Synced { ticket, micros });
        });
        let storage: Box<dyn Storage> = Box::new(WalStorage::open(cfg.data_dir.join("paxos"), cfg.fsync, on_synced)?);
        let (mut paxos, restore) = Paxos::new(pc, storage, clock.ms(), now_us());
        // A (re)started node is not caught up until it has heard from a peer.
        paxos.rejoin();
        let (sm, changes) = match restore {
            Some((index, data)) => {
                let sm = StateMachine::restore(&data);
                let changes = ChangeIndex::from_snapshot(index, &sm);
                (sm, changes)
            }
            None => (StateMachine::new(&all), ChangeIndex::default()),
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
        let answers = events_tx.clone();
        let claim_net = ClaimNet::new(Arc::new(move |m| drop(answers.send(Event::Claim(m)))), silent.clone(), stats.clone());
        let dir = Directory::new(DirConfig { heartbeat_ms: cfg.dir_heartbeat_ms, expiry_ms: cfg.dir_expiry_ms, ..DirConfig::default() }, now);
        let trace = (cfg.trace_every > 0).then(|| trace::Trace::new(cfg.trace_every));
        let node = Node {
            mon: LoadMon::new(cfg.workers as u32, cfg.system_cpu),
            rng: SplitMix64::from_time(cfg.id as u64),
            boot_floor: paxos.last_chosen(),
            log: EventLog::open(cfg.id, file),
            last_heard: peers.iter().map(|p| (*p, now)).collect(),
            next_gc: now + GC_MS + cfg.id as u64 * 1_000,
            cfg,
            clock,
            paxos,
            out: Out::default(),
            sm,
            net,
            silent,
            chaos,
            trace,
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
            delayed: Vec::new(),
            silent_until: None,
            rejoined_at: now,
            rejoin_applied: 0,
            ready: false,
            recovery_pending: false,
            next_duty: now,
            next_ping: now,
            next_sample: now,
            next_fault: 0,
            last_fault_ok: 0,
            next_eligible_try: 0,
            expire_inflight: None,
            suspect_at: HashMap::new(),
            ping_seq: 0,
            ping_open: HashMap::new(),
            counters: Counters::default(),
            dir,
            next_dir_expire: now,
            client_subs: BTreeMap::new(),
            sub_index: HashMap::new(),
            subs_to_list: BTreeSet::new(),
            subs_waiting: BTreeSet::new(),
            changes,
            claim_net,
            claiming: HashMap::new(),
            closed_rounds: Vec::new(),
            replans: Vec::new(),
            claim_counters: ClaimCounters::default(),
            dreqs: HashMap::new(),
            confirmed: HashMap::new(),
            aborted_here: HashMap::new(),
            answers_waiting: BTreeSet::new(),
            suspected: HashMap::new(),
            peer_ready: HashMap::new(),
            peer_full: HashMap::new(),
            open_bids: Default::default(),
            full_said: [None; 2],
            #[cfg(test)]
            outbox: Vec::new(),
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
        crate::trace::event(job.request, "planner.start", || serde_json::json!({"attempt":job.attempt,"effort":input.effort}));
        let started = Instant::now();
        let plan = planner::plan_until(&world, &input.view, job.request, &input.spec, input.effort, &job.cancel);
        if plan.is_some() && now_ms() < slow.1.load(Ordering::Relaxed) {
            // The artificial delay is part of the plan's time, and is cut short like the plan itself.
            let until = Instant::now() + Duration::from_millis(slow.0.load(Ordering::Relaxed));
            while Instant::now() < until && !job.cancel.load(Ordering::Relaxed) {
                std::thread::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(5)));
            }
        }
        let service_us = started.elapsed().as_micros() as u64;
        let cancelled = plan.is_none() || job.cancel.load(Ordering::Relaxed);
        crate::trace::event(job.request, "planner.finish", || serde_json::json!({"attempt":job.attempt,"service_us":service_us,"cancelled":cancelled,"priority":plan.as_ref().map(|p| p.priority),"unmet":plan.as_ref().map(|p| p.unmet.len())}));
        let done = Event::JobDone { request: job.request, attempt: job.attempt, plan: plan.unwrap_or_default(), service_us, cancelled };
        if events.send(done).is_err() {
            return;
        }
    }
}

impl Node {
    fn id(&self) -> NodeId {
        self.cfg.id
    }

    /// How long a round waits for bids: `bid_window_ms`, or a little more than a round trip to the farthest
    /// working server where that is longer. A shorter window closes before any bid can arrive, and then
    /// every server believes it has won (design log D169). Bounded, because a server that died silently is
    /// waited for this long until it is suspected (`suspect_ms`).
    fn bid_window_ms(&self) -> u64 {
        let far = self.working().iter().map(|p| self.mon.rtt_floor_us(*p)).max().unwrap_or(0);
        self.cfg.bid_window_ms.max((far / 1_000 * 5 / 4 + 5).min(BID_WINDOW_MAX_MS))
    }

    /// Whether `node` is one of the cluster's servers.
    fn is_member(&self, node: NodeId) -> bool {
        node == self.id() || self.cfg.peers.iter().any(|(p, _)| *p == node)
    }

    fn is_silent(&self) -> bool {
        self.silent.load(Ordering::Relaxed)
    }

    /// Allowed to take new work: reachable, caught up, and eligible in replicated state. In directory
    /// mode also with a settled copy of the directory, which may otherwise be missing resources.
    fn can_serve(&self) -> bool {
        if self.direct() {
            // Directory mode decides nothing through the log, so the log's eligibility does not gate work
            // (design log D88): caught up, not silent, with a settled copy of the directory.
            return !self.is_silent() && self.ready && self.dir.is_settled(self.clock.ms());
        }
        !self.is_silent() && self.ready && self.sm.is_eligible(self.id()) && (self.cfg.resources == ResourceSource::Cloud || self.dir.is_settled(self.clock.ms()))
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Event>) {
        let mut tick = tokio::time::interval(Duration::from_millis(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.log.write("start", serde_json::json!({ "applied": self.paxos.applied_index(), "last_chosen": self.paxos.last_chosen() }));
        // Events that wait their turn. Protocol traffic that keeps the cluster alive (the shared
        // log, pings, disk reports, planner hand-offs) is handled first; client requests, bids and
        // finished plans wait here when the loop is saturated. Otherwise a busy peer that is also
        // catching another one up answers late, is suspected, and work moves for no reason.
        // Each with when it was put here: a new request that has waited too long is refused (D162).
        let mut low: std::collections::VecDeque<(Instant, Event)> = std::collections::VecDeque::new();
        let mut last_backlog_log = 0u64;
        let direct = self.direct();
        loop {
            let mut high: Vec<Event> = Vec::new();
            if low.is_empty() {
                tokio::select! {
                    ev = rx.recv() => {
                        let Some(ev) = ev else { return };
                        route(ev, &mut high, &mut low, direct);
                    }
                    _ = tick.tick() => {}
                }
            } else {
                // Backlog: do not sleep, but give the other tasks a turn.
                tokio::task::yield_now().await;
            }
            for _ in 0..50_000 {
                match rx.try_recv() {
                    Ok(ev) => route(ev, &mut high, &mut low, direct),
                    Err(_) => break,
                }
            }
            // A node that is still catching up cannot take work, and the other peers hold the
            // same client requests. Queueing them here only delays its own recovery.
            if !self.ready && !low.is_empty() {
                let before = low.len();
                let mut dropped = Vec::new();
                low.retain(|(_, ev)| {
                    let shed = sheddable(ev);
                    if let (true, Event::Client { id, .. }) = (shed, ev) {
                        dropped.push(*id);
                    }
                    !shed
                });
                self.counters.shed += (before - low.len()) as u64;
                for id in dropped {
                    self.trace(id, TraceKind::Shed);
                }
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
                let Some((since, ev)) = low.pop_front() else { break };
                n += 1;
                if let Event::Client { id, op: ClientOp::SubmitIncident(_), reply } = &ev {
                    if since.elapsed() > STALE_REQUEST && self.d_refuse_stale(*id, reply) {
                        continue;
                    }
                }
                self.on_event(ev);
            }
            if started.elapsed().as_millis() >= 50 {
                self.log.write("slow_events", serde_json::json!({ "ms": started.elapsed().as_millis() as u64, "events": n }));
            }
            if low.len() > 2_000 && self.clock.ms() >= last_backlog_log + 1_000 {
                last_backlog_log = self.clock.ms();
                self.log.write("backlog", serde_json::json!({ "waiting": low.len() }));
            }
            // Presumed abort (design log D150, D157): a plan is given up only if no `Take` for it has
            // arrived, not merely if none has been handled. Under overload a `Take` waits in `low`
            // behind the load while the timer runs here, so when an abort is due the waiting answers
            // are looked at first (only then: it costs a pass over the backlog).
            if direct && !low.is_empty() && self.d_abort_due(self.clock.ms()) {
                self.answers_waiting = low.iter().filter_map(|(_, ev)| direct::answer_for(ev)).collect();
            }
            let started = Instant::now();
            self.on_tick();
            self.answers_waiting.clear();
            let ticked = started.elapsed();
            self.pump();
            // A slow iteration delays the shared log and can look like a failure, so it is worth recording.
            let total = started.elapsed();
            if total.as_millis() >= 50 {
                self.log.write("slow_loop", serde_json::json!({ "ms": total.as_millis() as u64, "tick_ms": ticked.as_millis() as u64, "applied": self.paxos.applied_index() }));
            }
        }
    }

    /// Drive the shared log to quiescence: send, apply, and repeat while applying produces more
    /// work. Disk writes happen on the log writer thread, so nothing here blocks.
    fn pump(&mut self) {
        loop {
            self.paxos.flush(&mut self.out);
            let out = std::mem::take(&mut self.out);
            if out.msgs.is_empty() && out.applies.is_empty() && out.events.is_empty() {
                break;
            }
            for (to, m) in out.msgs {
                self.trace_paxos(true, to, &m);
                self.net.send(to, PeerMsg::Paxos(m));
            }
            for ev in out.events {
                self.on_paxos_event(ev);
            }
            for a in out.applies {
                self.on_apply(a);
            }
        }
        // Peers apply the same slots, so with one threshold they would all rewrite their logs at
        // the same moment and every slot would wait. Each node is offset by a tenth per ID.
        if self.paxos.applied_index() >= self.paxos.snapshot_index() + snapshot_interval(self.cfg.snapshot_every, self.id()) {
            let t = Instant::now();
            let data = self.sm.snapshot();
            let (bytes, encode_ms) = (data.len(), t.elapsed().as_millis() as u64);
            self.paxos.compact(self.sm.applied, data);
            self.log.write("snapshot", serde_json::json!({ "index": self.sm.applied, "bytes": bytes, "encode_ms": encode_ms }));
        }
    }

    fn on_event(&mut self, ev: Event) {
        let now = self.clock.ms();
        match ev {
            // Not from one of the cluster's other servers: neither heard nor answered (design log D166).
            Event::Peer(from, _) if !self.cfg.peers.iter().any(|(p, _)| *p == from) => self.counters.strangers += 1,
            Event::Peer(from, msg) => {
                // Anything from a peer shows it is alive (failure detection, `duties`).
                self.last_heard.insert(from, now);
                if self.direct() {
                    self.d_heard(from, now);
                }
                self.on_peer(from, msg, now);
            }
            Event::Client { id, op, reply } => {
                crate::trace::event(id, "ipc.node_dequeued", || serde_json::json!({"node":self.id(),"queue":self.mon.queue.load(Ordering::Relaxed)}));
                self.on_client(id, op, reply);
            },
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
            Event::JobDone { request, attempt, plan, service_us, cancelled } => {
                if cancelled {
                    // Stopped because the job is no longer this node's: its partial time says nothing
                    // about the service time, and its result is discarded.
                    self.mon.queue.fetch_sub(1, Ordering::Relaxed);
                    self.counters.jobs_cancelled += 1;
                } else {
                    self.on_job_done(request, attempt, plan, service_us);
                }
            }
            Event::Synced { ticket, micros } => {
                // A slow disk delays the log without any protocol fault, so make it visible.
                if micros >= 100_000 {
                    self.log.write("slow_fsync", serde_json::json!({ "ms": micros / 1000 }));
                    self.counters.slow_fsyncs += 1;
                }
                if micros > 0 {
                    self.mon.record_fsync(micros);
                }
                self.paxos.on_synced(ticket, micros, &mut self.out);
            }
            Event::Shutdown => {}
            Event::Dir { msg, reply, conn } => self.on_dir(msg, &reply, &conn, now),
            Event::Claim(msg) => self.on_claim_answer(msg),
            // No server of this cluster made such a plan (design log D166).
            Event::Take { worker, .. } | Event::NotTaken { worker, .. } if !self.is_member(worker) => self.counters.strangers += 1,
            Event::Take { request, worker, attempt, plan, reply } => {
                self.counters.takes += 1;
                self.trace(request, TraceKind::TakeIn { worker, attempt });
                if self.direct() {
                    // Acknowledged, refused, or (a plan being given up) answered once the log decides (D150).
                    self.d_take(request, worker, attempt, plan, reply);
                } else {
                    // In cloud mode the log has decided already, so nothing changes.
                    self.stats.add(MsgClass::ClientOut, 0);
                    let _ = reply.send(NodeReply::TakeAck { request });
                }
            }
            Event::NotTaken { request, worker, attempt, plan } => {
                self.counters.not_taken_in += 1;
                self.trace(request, TraceKind::NotTakenIn { worker, attempt });
                if self.direct() {
                    if self.d_is_aborted(request, attempt, worker) {
                        // The client took a plan that was given up: this server's plan is not taken
                        // either, and the request waits for the client's retry (D150).
                        self.d_stop(request, "not_taken");
                    } else {
                        self.d_confirm(request, worker, attempt, plan, direct::Source::NotTaken);
                    }
                }
            }
        }
    }

    fn on_peer(&mut self, from: NodeId, msg: PeerMsg, now: u64) {
        match msg {
            PeerMsg::Paxos(m) => {
                self.trace_paxos(false, from, &m);
                if let PaxosMsg::Alive { ready, .. } = &m {
                    self.peer_ready.insert(from, *ready);
                }
                self.paxos.handle(from, m, now, &mut self.out)
            }
            // A server bids for itself only.
            PeerMsg::Bid(b) if b.entry.node != from => self.counters.strangers += 1,
            PeerMsg::Bid(b) if self.direct() => self.d_on_bid(from, b),
            PeerMsg::Bid(b) => self.on_bid(b),
            PeerMsg::Ping { seq, sent_us } => self.net.send(from, PeerMsg::Pong { seq, sent_us }),
            PeerMsg::Pong { seq, sent_us } => {
                self.mon.record_rtt(from, now_us().saturating_sub(sent_us));
                if let Some(p) = self.ping_open.get_mut(&from) {
                    if p.0 == seq {
                        p.1 = true;
                    }
                }
            }
            PeerMsg::Dir(m) => self.on_dir_peer(from, m, now),
            PeerMsg::AlreadyTaken { worker, .. } if !self.is_member(worker) => self.counters.strangers += 1,
            PeerMsg::AlreadyTaken { request, worker, attempt, plan } => {
                if self.direct() {
                    self.d_confirm(request, worker, attempt, plan, direct::Source::Peer);
                }
            }
            PeerMsg::NoBid { request, attempt, exclude, full, critical } => {
                if self.direct() {
                    self.d_on_no_bid(from, request, attempt, exclude, full, critical);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------

    /// Send a command to the shared log and keep retrying until this node sees it applied.
    /// Every command is conditional, so a duplicate caused by a retry is harmless.
    fn submit(&mut self, kind: CmdKind) -> u64 {
        if let Some((request, what)) = trace::about(&kind) {
            self.trace(request, TraceKind::LogProposed { what: what.to_string() });
        }
        self.next_seq += 1;
        let seq = self.next_seq;
        let cmd = Command { origin: self.id(), seq, ts_ms: now_ms(), kind };
        self.dispatch(&cmd);
        self.pending.insert(seq, PendingCmd { cmd, retry_at: self.clock.ms() + CMD_RETRY_MS, tries: 0 });
        seq
    }

    /// Hand a command to this node's proposer. A node that is not caught up, or silent, proposes
    /// nothing of its own; the command waits in `pending`. The proposer ignores a command that it
    /// already holds, so a retry does not queue it twice.
    fn dispatch(&mut self, cmd: &Command) -> bool {
        if !self.ready || self.is_silent() {
            return false;
        }
        self.paxos.propose(cmd.clone());
        true
    }

    fn retry_pending(&mut self, now: u64) {
        let due: Vec<u64> = self.pending.iter().filter(|(_, p)| p.retry_at <= now).map(|(s, _)| *s).collect();
        let can_propose = self.ready && !self.is_silent();
        for seq in due {
            let p = self.pending.get_mut(&seq).unwrap();
            if !can_propose {
                // Waiting to be caught up does not use up the command's tries.
                p.retry_at = now + CMD_RETRY_MS;
                continue;
            }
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
                self.changes = ChangeIndex::from_snapshot(index, &self.sm);
                // In directory mode the log decides nothing about this node's rounds and claims (D90);
                // in cloud mode a round's assignment may be in the snapshot.
                if !self.direct() {
                    self.rounds.clear();
                }
                self.boot_floor = self.boot_floor.max(index);
                self.log.write("snapshot_installed", serde_json::json!({ "index": index, "bytes": data.len() }));
                return;
            }
            Apply::Entry(e) => e,
        };
        // Contests and task claims change the incidents they name (design log D133): each goes to
        // `changes_since` as changed at this index. A close names the parties of the contest it closes,
        // so they are read before it is applied.
        let named: Vec<RequestId> = match &e.cmd.kind {
            CmdKind::MarkReconciling { holder, losers, .. } => std::iter::once(holder.request).chain(losers.iter().map(|l| l.request)).collect(),
            CmdKind::ResolveReconciling { item, .. } => {
                self.sm.reconciling.get(item).map(|r| std::iter::once(r.holder.request).chain(r.losers.iter().map(|l| l.request)).collect()).unwrap_or_default()
            }
            CmdKind::ClaimTask { task, party, .. } | CmdKind::ReleaseTask { task, party, .. } => {
                let mut v = vec![task.incident, party.request];
                if let Some(r) = self.sm.reconciling.get(&Contested::Task(*task)) {
                    v.extend(std::iter::once(r.holder.request).chain(r.losers.iter().map(|l| l.request)));
                }
                v
            }
            _ => Vec::new(),
        };
        let outcome = self.sm.apply(e.index, &e.cmd);
        self.trace_applied(e.index, e.cmd.origin, &e.cmd.kind);
        for r in named {
            self.changes.on_apply(e.index, Some(r), outcome == Outcome::Ok || outcome == Outcome::Conflict, false, &self.sm);
        }
        let traced_request = match &e.cmd.kind {
            CmdKind::Assign { request, .. } | CmdKind::Reassign { request, .. } | CmdKind::Complete { request, .. } | CmdKind::OfferResource { request, .. } | CmdKind::CompleteClaimed { request, .. } | CmdKind::Started { request, .. } | CmdKind::Taken { request, .. } | CmdKind::Aborted { request, .. } => Some(*request),
            _ => None,
        };
        // A new command about a request (D143's release, for one) must be listed above to reach
        // `changes_since` (design log D145).
        self.changes.on_apply(e.index, traced_request, outcome == Outcome::Ok, matches!(e.cmd.kind, CmdKind::Gc { .. }), &self.sm);
        if let Some(request) = traced_request {
            crate::trace::event(request, "agreement.applied", || serde_json::json!({"node":self.id(),"index":e.index,"outcome":format!("{outcome:?}")}));
        }
        let mine = e.cmd.origin == self.id();
        if mine {
            self.pending.remove(&e.cmd.seq);
            if self.expire_inflight == Some(e.cmd.seq) {
                self.expire_inflight = None;
            }
            // A status read's barrier: everything chosen before the read arrived is applied now.
            if let Some((id, target, reply)) = self.reads.remove(&e.cmd.seq) {
                let state = self.sm.request_state(target);
                self.send_reply(&reply, id, OpResult::Status(state));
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
            // Proposed only by the build before design log D84 (directory mode through the log); this build
            // applies it from older logs and proposes `Taken` instead.
            CmdKind::CompleteClaimed { request, attempt, .. } => {
                let my_attempt = self.my_jobs.get(request).map(|j| j.attempt);
                match outcome {
                    Outcome::Ok | Outcome::Duplicate => {
                        self.my_jobs.remove(request);
                        self.rounds.remove(request);
                        self.reply_done(*request);
                    }
                    Outcome::Stale if mine && my_attempt == Some(*attempt) => {
                        self.my_jobs.remove(request);
                        self.counters.jobs_stale += 1;
                    }
                    Outcome::Rejected if mine => {
                        self.log.write("claimed_plan_rejected", serde_json::json!({ "request": request.to_string(), "attempt": attempt }));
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
                    if *node != me && !self.direct() {
                        // Work held by the suspected peer goes back out for bids. (In directory mode
                        // each server does this on its own suspicion, D88.)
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
                    self.last_fault_ok = self.clock.ms();
                    self.log.write("fault_agreed", serde_json::json!({ "fault_id": fault_id, "victim": victim, "duration_ms": duration_ms }));
                    // Obey only a live decision: slots replayed after a restart (`live`) or while
                    // catching up (`ready`) describe a window that has already passed. The duration
                    // counts from now, not from the proposer's timestamp, so clocks that disagree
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
            CmdKind::Gc { .. } => {
                // Someone collected garbage; this node's own turn moves on.
                self.next_gc = self.clock.ms() + GC_MS + self.id() as u64 * 1_000;
            }
            CmdKind::Noop | CmdKind::ExpireLeases { .. } => {}
            CmdKind::MarkReconciling { item, id, by, .. } | CmdKind::ResolveReconciling { item, id, by, .. } => {
                if outcome == Outcome::Ok {
                    let open = matches!(e.cmd.kind, CmdKind::MarkReconciling { .. });
                    self.log.write(if open { "reconciling" } else { "reconciled" }, serde_json::json!({ "item": format!("{item:?}"), "id": [id.epoch, id.n] }));
                }
                self.reply(*by, OpResult::Recorded);
            }
            CmdKind::ClaimTask { task, party, .. } => {
                if outcome == Outcome::Conflict {
                    self.log.write("reconciling", serde_json::json!({ "item": format!("{:?}", Contested::Task(*task)), "loser": party.request.to_string() }));
                }
                let answer = self.task_result(*task, *party, outcome);
                self.reply(party.request, answer);
            }
            CmdKind::ReleaseTask { task, party, by } => {
                let answer = self.task_result(*task, *party, outcome);
                self.reply(*by, answer);
            }
            CmdKind::Started { .. } => {}
            CmdKind::Taken { request, attempt, worker, plan, .. } => {
                if outcome == Outcome::Conflict {
                    self.counters.accept_conflicts += 1;
                    self.log.write("accept_conflict", serde_json::json!({ "request": request.to_string(), "attempt": attempt, "worker": worker }));
                }
                // A server that missed the client's `Take` learns the outcome here (a returning one, too).
                if self.direct() && outcome == Outcome::Ok {
                    match self.confirmed.get_mut(request) {
                        Some(c) => c.recorded = true,
                        None => self.d_confirm(*request, *worker, *attempt, plan.clone(), direct::Source::Log),
                    }
                }
            }
            CmdKind::Aborted { request, attempt, worker } => {
                if self.direct() {
                    self.d_on_aborted(*request, *attempt, *worker, outcome);
                }
            }
        }
    }

    fn on_paxos_event(&mut self, ev: PaxosEvent) {
        match ev {
            PaxosEvent::GapFill { slot } => self.log.write("gap_fill", serde_json::json!({ "slot": slot })),
            PaxosEvent::Amnesic => self.log.write("amnesic", serde_json::json!({})),
            PaxosEvent::VotingResumed { min_round } => self.log.write("voting_resumed", serde_json::json!({ "min_round": min_round })),
            // Logged by `on_apply` as `snapshot_installed`.
            PaxosEvent::SnapshotInstalled { .. } => {}
        }
    }

    // -----------------------------------------------------------------------
    // Client requests
    // -----------------------------------------------------------------------

    fn on_client(&mut self, id: RequestId, op: ClientOp, reply: ReplyTx) {
        match op {
            ClientOp::SubmitIncident(spec) if self.direct() => self.d_submit(id, spec, reply),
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
                // A light write needs no worker election. One peer submitting it is enough, so the
                // peers take turns by rank; a second copy is a duplicate the state machine ignores.
                self.schedule(id, Delayed::Offer(spec));
            }
            // A node that is not caught up does not answer reads (its state may be old); that is
            // decided when its turn comes (`run_delayed`).
            ClientOp::GetStatus(target) => {
                // Directory mode answers from this server's own record first (design log D90).
                if let Some((worker, attempt, _)) = self.direct().then(|| self.d_outcome(target)).flatten() {
                    self.send_reply(&reply, id, OpResult::Status(RequestState::Completed { worker, attempt }));
                    return;
                }
                self.schedule(id, Delayed::Read(target, reply))
            }
            // Answered at once from this node's applied state, by every node that can (design log
            // D142): one that is not caught up, is silent, or has applied less than the client already
            // knows stays quiet, and the client takes another's answer.
            ClientOp::ChangesSince { since, zones, limit } => {
                if !self.ready || self.is_silent() || self.changes.applied() < since {
                    return;
                }
                let limit = (limit as usize).clamp(1, CHANGES_MAX);
                let (changes, upto, more) = self.changes.since(since, &zones, limit, &self.sm);
                self.counters.changes_answered += 1;
                self.send_reply(&reply, id, OpResult::Changes { changes, upto, more });
            }
            // Claims, conflicts and the Reconciling state (design log D132, D134): a light write, so the
            // servers take turns by rank like an offer. Answered once the log holds it.
            ClientOp::Reconcile(report) => {
                if self.reported(&report) {
                    self.send_reply(&reply, id, OpResult::Recorded);
                    return;
                }
                let kind = match report {
                    ContestReport::Open { item, id: cid, holder, losers } => CmdKind::MarkReconciling { item, id: cid, holder, losers, by: id },
                    ContestReport::Close { item, id: cid, how } => CmdKind::ResolveReconciling { item, id: cid, how, by: id },
                };
                self.add_waiter(id, reply, None);
                self.schedule(id, Delayed::Record(kind));
            }
            ClientOp::ClaimTask { task, claimer, acted } => {
                let party = Party { request: id, claimer: Claimer::Client(claimer) };
                if let Some(answer) = self.task_answer(task, party, true) {
                    self.send_reply(&reply, id, answer);
                    return;
                }
                self.add_waiter(id, reply, None);
                self.schedule(id, Delayed::Record(CmdKind::ClaimTask { task, party, acted }));
            }
            ClientOp::ReleaseTask { task, claimer, claim } => {
                let party = Party { request: claim, claimer: Claimer::Client(claimer) };
                if let Some(answer) = self.task_answer(task, party, false) {
                    self.send_reply(&reply, id, answer);
                    return;
                }
                self.add_waiter(id, reply, None);
                self.schedule(id, Delayed::Record(CmdKind::ReleaseTask { task, party, by: id }));
            }
        }
    }

    /// Whether the log already holds this report, so that a retry is answered at once.
    fn reported(&self, report: &ContestReport) -> bool {
        match report {
            ContestReport::Open { item, id, losers, .. } => {
                self.sm.reconciled.get(item).is_some_and(|c| c >= id)
                    || self.sm.reconciling.get(item).is_some_and(|r| r.id == *id && losers.iter().all(|l| r.losers.contains(l)))
            }
            ContestReport::Close { item, id, .. } => self.sm.reconciled.get(item).is_some_and(|c| c >= id),
        }
    }

    /// The answer about a task from this server's state, if it is already settled for `party`: for a
    /// claim (`claiming`), the party holds it or is a loser of its contest; for a release, the party
    /// neither holds it nor is a loser. `None`: the command must go through the log.
    fn task_answer(&self, task: TaskRef, party: Party, claiming: bool) -> Option<OpResult> {
        let holder = self.sm.tasks.get(&task).copied();
        let loser = self.sm.reconciling.get(&Contested::Task(task)).is_some_and(|r| r.losers.contains(&party));
        let outcome = match (claiming, holder == Some(party), loser) {
            (true, true, _) => TaskOutcome::Granted,
            (true, _, true) => TaskOutcome::Contested,
            (false, false, false) if self.sm.task_settled.contains(&(task, party)) || holder.is_some() => TaskOutcome::Released,
            _ => return None,
        };
        Some(OpResult::Task { outcome, holder })
    }

    /// The answer to a task command just applied, from the state it left.
    fn task_result(&self, task: TaskRef, party: Party, outcome: Outcome) -> OpResult {
        let holder = self.sm.tasks.get(&task).copied();
        let loser = self.sm.reconciling.get(&Contested::Task(task)).is_some_and(|r| r.losers.contains(&party));
        let outcome = if holder == Some(party) {
            TaskOutcome::Granted
        } else if loser {
            TaskOutcome::Contested
        } else if !self.task_exists(task) {
            TaskOutcome::NoSuchTask
        } else if matches!(outcome, Outcome::Rejected | Outcome::Stale) {
            TaskOutcome::Refused
        } else {
            TaskOutcome::Released
        };
        OpResult::Task { outcome, holder }
    }

    fn task_exists(&self, task: TaskRef) -> bool {
        self.sm.requests.get(&task.incident).and_then(|r| r.done.as_ref()).is_some_and(|d| (task.index as usize) < d.plan.actions.len())
    }

    /// Queue a client operation for this node's turn (`rank`), and run it at once if that is now.
    fn schedule(&mut self, id: RequestId, op: Delayed) {
        let now = self.clock.ms();
        let due = now + RANK_DELAY_MS * rank(id, self.id(), &self.sm.nodes) as u64;
        self.delayed.push((due, id, op));
        self.run_delayed(now);
    }

    fn run_delayed(&mut self, now: u64) {
        if self.delayed.is_empty() {
            return;
        }
        let (due, wait): (Vec<_>, Vec<_>) = std::mem::take(&mut self.delayed).into_iter().partition(|d| d.0 <= now);
        self.delayed = wait;
        for (_, id, op) in due {
            // Not caught up, or silent: neither reads nor offers (the other peers take them).
            if !self.ready || self.is_silent() {
                continue;
            }
            match op {
                // Another peer's copy was applied first: nothing to do.
                Delayed::Offer(_) if self.sm.offers.contains_key(&id) => {}
                Delayed::Offer(spec) => {
                    self.submit(CmdKind::OfferResource { request: id, spec });
                }
                // A linearizable read: a no-op through the log is the barrier. The answer goes
                // out when it is applied (`on_apply`), from state that includes everything
                // chosen before the read arrived.
                // Another server's copy of the record was applied first: nothing to do.
                Delayed::Taken { .. } if self.sm.requests.get(&id).is_some_and(|r| r.done.is_some()) => {}
                // The plan was given up and the log accepted that first (D150): it can no longer be taken.
                Delayed::Taken { worker, attempt, .. } if self.sm.is_aborted(id, attempt, worker) => {}
                Delayed::Taken { worker, attempt, plan } => {
                    self.submit(CmdKind::Taken { request: id, attempt, worker, plan, claimed: Vec::new() });
                }
                Delayed::Read(target, reply) => {
                    let seq = self.submit(CmdKind::Noop);
                    self.reads.insert(seq, (id, target, reply));
                }
                // Another server's copy was applied first, and this node has answered from it.
                Delayed::Record(_) if !self.waiters.contains_key(&id) => {}
                // A claim for a task whose plan this copy has not applied yet (a volunteer who saw the
                // plan before the log recorded it): wait for the plan a little, rather than have the log
                // answer that there is no such task (design log D139).
                Delayed::Record(CmdKind::ClaimTask { task, .. })
                    if !self.task_exists(task) && self.waiters.get(&id).is_some_and(|w| now.saturating_sub(w.since) < TASK_WAIT_MS) =>
                {
                    self.delayed.push((now + RANK_DELAY_MS, id, op));
                }
                Delayed::Record(kind) => {
                    self.submit(kind);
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
        crate::trace::event(id, "ipc.reply_queued", || serde_json::json!({"node":self.id(),"result":match &result { OpResult::Plan{worker,attempt,..} => serde_json::json!({"kind":"plan","worker":worker,"attempt":attempt}), OpResult::Status(_) => serde_json::json!({"kind":"status"}), _ => serde_json::json!({"kind":"resource"}) }}));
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
        self.can_serve() && exclude != Some(self.id()) && !self.queue_full(false)
    }

    /// Whether the planner queue is at its limit: four times the shared one, eight times for a critical
    /// incident (design log D162). In directory mode this node's share of the bids it has out counts as
    /// queued: a burst is bid for before any of it has reached a queue.
    fn queue_full(&self, critical: bool) -> bool {
        let promised = if self.open_bids.is_empty() { 0 } else { self.open_bids.len() / self.working().len().max(1) };
        self.mon.queue_len().saturating_add(promised as u32) >= self.sm.config.max_queue.saturating_mul(if critical { 8 } else { 4 })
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
        let (bid_window, assign_timeout, me) = (self.bid_window_ms(), self.cfg.assign_timeout_ms, self.id());
        let r = self.rounds.get_mut(&request).unwrap();
        r.bids.clear();
        r.decided = false;
        r.won = false;
        r.bid_at = bid.is_some().then(Instant::now);
        r.deadline = now + bid_window;
        r.fallback_at = now + assign_timeout;
        if let Some(entry) = bid {
            r.bids.insert(me, entry.clone());
            let msg = Bid { request, attempt: r.attempt, round: r.round, entry, exclude: None };
            for (peer, _) in &self.cfg.peers {
                self.net.send(*peer, PeerMsg::Bid(msg.clone()));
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
            // The baselines exchange no messages, so the winner of an overdue round may not have
            // opened it yet. Every peer that sees the work overdue proposes the reassignment for
            // the winner; every replica checks the choice against replicated state as it does for
            // any assignment, and a second copy is stale.
            if let Some(worker) = winner.filter(|w| *w != me && overdue && policy != Policy::Metric && attempt > 1) {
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
        let prev = self.my_jobs.remove(&request).filter(|j| j.attempt == attempt);
        let conflicts = prev.as_ref().map_or(0, |j| j.conflicts);
        let (plans, skip) = prev.map_or((0, BTreeSet::new()), |j| (j.plans, j.skip));
        let cancel = Arc::new(AtomicBool::new(false));
        self.my_jobs.insert(request, MyJob { attempt, conflicts, submitted: None, bid_at, refs: Vec::new(), plans, skip, view_ms: 0, cancel: cancel.clone(), sent: None, sent_at: 0, aborting: false, late_takes: Vec::new(), take_proposed: false });
        crate::trace::event(request, "ipc.planner_queued", || serde_json::json!({"node":self.id(),"attempt":attempt,"queue_before":self.mon.queue.load(Ordering::Relaxed)}));
        self.mon.queue.fetch_add(1, Ordering::Relaxed);
        let _ = self.job_tx.send(Job { request, attempt, cancel });
    }

    /// Snapshot for a job that is about to run, or `None` if the job is no longer ours.
    fn job_input(&mut self, request: RequestId, attempt: u32) -> Option<JobInput> {
        if self.my_jobs.get(&request).map(|j| j.attempt) != Some(attempt) {
            return None;
        }
        if self.direct() {
            // Still this node's? Not if it was stopped (a cheaper late bid, another plan taken) or the
            // outcome is known (design log D91). The incident comes from the client's multicast.
            let spec = self.incident_spec(request);
            if self.my_jobs[&request].cancel.load(Ordering::Relaxed) || self.d_outcome(request).is_some() || spec.is_none() {
                self.my_jobs.remove(&request);
                return None;
            }
            let view = self.dir_view(request);
            return Some(JobInput { spec: spec.unwrap(), view, effort: self.sm.config.plan_effort });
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
        self.mon.record_service(service_us, self.clock.ms());
        if self.my_jobs.get(&request).map(|j| j.attempt) != Some(attempt) {
            self.counters.jobs_stale += 1;
            return;
        }
        self.counters.jobs_done += 1;
        if self.cfg.resources == ResourceSource::Directory {
            self.claim_plan(request, attempt, plan);
            return;
        }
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
    // The directory (design log D77)
    // -----------------------------------------------------------------------

    fn on_dir(&mut self, msg: DirMsg, reply: &ReplyTx, conn: &Arc<ClientConn>, now: u64) {
        match msg {
            DirMsg::Update(u) => {
                if let Applied::Invalid(why) = self.dir.apply(&u, now) {
                    // Counted in the copy's stats; the first ones are worth a line in the log.
                    if self.dir.stats.invalid <= 10 {
                        self.log.write("dir_invalid", serde_json::json!({ "client": u.id(), "why": why }));
                    }
                }
                for n in self.dir.take_notices() {
                    let Notice::DuplicateRegistration { id, kept, other } = n;
                    self.log.write("dir_duplicate", serde_json::json!({ "client": id, "kept": kept, "other": other }));
                }
            }
            // Only a settled copy answers: one that may be missing clients stays quiet, and the
            // client takes another server's answer.
            DirMsg::Query { qid, query } => {
                if self.is_silent() || !self.dir.is_settled(now) {
                    return;
                }
                let answer = DirMsg::QueryResult { qid, server: self.id(), rows: self.dir.query(&query) };
                self.stats.add(MsgClass::DirOut, bincode::serialized_size(&answer).unwrap_or(0) as usize + 4);
                let _ = reply.send(NodeReply::Dir(answer));
            }
            DirMsg::Subscribe { sid, filter } => {
                // The same `sid` again on the same connection: with the same filter it is a repeat and
                // changes nothing; with another filter it replaces the old one and gets a fresh list.
                // (After a reconnect the subscription arrives on a new connection and starts afresh.)
                if let Some(&old) = self.sub_index.get(&(conn.id, sid)) {
                    // The same subscription twice on one connection: a client queues it and also
                    // re-sends it when its link connects (design log D144). Keep the first.
                    if self.dir.filter_of(old) == Some(filter) {
                        return;
                    }
                    self.end_sub(old);
                }
                let id = self.dir.subscribe(filter);
                self.client_subs.insert(id, ClientSub { sid, reply: reply.clone(), conn: conn.clone() });
                self.sub_index.insert((conn.id, sid), id);
                self.subs_to_list.insert(id);
            }
            DirMsg::Unsubscribe { sid } => {
                if let Some(&old) = self.sub_index.get(&(conn.id, sid)) {
                    self.end_sub(old);
                }
            }
            // Messages between servers, or from a server to a client, are not taken from a client.
            DirMsg::QueryResult { .. } | DirMsg::SnapshotReq | DirMsg::SnapshotReply(_) | DirMsg::Subscribed { .. } | DirMsg::Notify { .. } => {}
        }
        self.flush_subs(now);
    }

    /// Push what each client subscription has not seen yet (design log D140). A subscription first gets
    /// the full list of matching rows, once this copy is settled; after that only changes. A copy that
    /// lost track (the subscriber's queue overflowed) sends the full list again. Nothing goes out while
    /// this server is silent or its copy is not settled: the changes wait in the queue, and a server that
    /// was silent lists everything again (`end_silence`). A subscription whose connection has closed ends.
    ///
    /// Two bounds (design log D145):
    /// - A connection that has not yet written `SUB_BACKLOG` rows and changes pushed to it gets no
    ///   more. Its changes wait in the copy's queue (at most `SUB_QUEUE`); past that the queue
    ///   overflows and it is listed again once it reads. So a client that stops reading costs a
    ///   bounded amount of memory.
    /// - Lists are paced: at most about `LIST_BUDGET` rows looked at per call. The others wait for the
    ///   next tick (5 ms), so that listing every subscription after a silence does not stall the loop.
    fn flush_subs(&mut self, now: u64) {
        if self.client_subs.is_empty() || self.is_silent() || !self.dir.is_settled(now) {
            return;
        }
        let me = self.id();
        let mut due: BTreeSet<SubId> = self.dir.take_ready().into_iter().collect();
        due.extend(self.subs_to_list.iter().copied());
        due.append(&mut self.subs_waiting);
        let mut closed = Vec::new();
        let mut budget = LIST_BUDGET;
        for id in due {
            let Some(sub) = self.client_subs.get(&id) else { continue };
            if sub.conn.dir_backlog() >= SUB_BACKLOG {
                self.subs_waiting.insert(id);
                continue;
            }
            let list = self.subs_to_list.contains(&id) || self.dir.overflowed(id);
            if list && budget == 0 {
                self.subs_waiting.insert(id);
                continue;
            }
            let (changes, _) = self.dir.take(id);
            let msg = if list {
                let filter = self.dir.filter_of(id).unwrap_or_default();
                let rows = self.dir.matching(&filter);
                budget = budget.saturating_sub(self.dir.len() + rows.len());
                self.counters.dir_lists_sent += 1;
                DirMsg::Subscribed { sid: sub.sid, server: me, rows }
            } else if changes.is_empty() {
                continue;
            } else {
                self.counters.dir_notifies_sent += 1;
                DirMsg::Notify { sid: sub.sid, server: me, changes }
            };
            self.stats.add(MsgClass::DirOut, bincode::serialized_size(&msg).unwrap_or(0) as usize + 4);
            let reply = NodeReply::Dir(msg);
            sub.conn.queued(&reply);
            if sub.reply.send(reply).is_err() {
                closed.push(id);
            } else {
                self.subs_to_list.remove(&id);
            }
        }
        // Connections that closed without anything to send are found on the expiry timer (`tick`).
        for id in closed {
            self.end_sub(id);
        }
    }

    fn end_sub(&mut self, id: SubId) {
        if let Some(sub) = self.client_subs.remove(&id) {
            self.sub_index.remove(&(sub.conn.id, sub.sid));
        }
        self.subs_to_list.remove(&id);
        self.subs_waiting.remove(&id);
        self.dir.unsubscribe(id);
    }

    /// End the subscriptions of connections whose client has gone, or has closed its side.
    fn drop_closed_subs(&mut self) {
        let closed: Vec<SubId> = self.client_subs.iter().filter(|(_, s)| s.conn.read_closed() || s.reply.is_closed()).map(|(id, _)| *id).collect();
        for id in closed {
            self.end_sub(id);
        }
    }

    fn on_dir_peer(&mut self, from: NodeId, msg: DirMsg, now: u64) {
        match msg {
            DirMsg::SnapshotReq => self.net.send(from, PeerMsg::Dir(DirMsg::SnapshotReply(self.dir.snapshot(now)))),
            DirMsg::SnapshotReply(snap) => {
                let taken = self.dir.restore(&snap, now);
                self.log.write("dir_restored", serde_json::json!({ "from": from, "rows": snap.rows.len(), "taken": taken, "now_rows": self.dir.len() }));
            }
            DirMsg::Update(_) | DirMsg::Query { .. } | DirMsg::QueryResult { .. } | DirMsg::Subscribe { .. } | DirMsg::Unsubscribe { .. } | DirMsg::Subscribed { .. } | DirMsg::Notify { .. } => {}
        }
    }

    /// Directory mode: the planner's input, from this node's copy. Resources this node is claiming
    /// or holds for any request, and those refused to this request, are left out. A resource's
    /// `ResView::id` is its index in the job's `refs`.
    fn dir_view(&mut self, request: RequestId) -> WorldView {
        let mut busy: BTreeSet<ResourceRef> = self.claiming.values().flat_map(|c| c.round.items().copied()).collect();
        busy.extend(self.closed_rounds.iter().filter(|(_, r)| r.state() == RoundState::Held).flat_map(|(_, r)| r.items().copied()));
        let skip = self.my_jobs.get(&request).map(|j| &j.skip);
        let free: Vec<_> = self.dir.free_resources().into_iter().filter(|f| !busy.contains(&f.item) && !skip.is_some_and(|s| s.contains(&f.item))).collect();
        let resources = free.iter().enumerate().map(|(i, f)| ResView { id: i as ResourceId, kind: f.kind, zone: f.zone, quantity: f.quantity, version: f.version }).collect();
        let now = self.clock.ms();
        if let Some(job) = self.my_jobs.get_mut(&request) {
            job.refs = free.iter().map(|f| f.item).collect();
            job.view_ms = now;
        }
        WorldView { now_ms: now_ms(), resources, hazard: self.sm.hazard.clone(), zone_load: self.sm.zone_load.clone() }
    }

    /// Directory mode: claim every resource of the plan from its owner. The plan goes to the log only
    /// once all of them are granted (`check_round`).
    fn claim_plan(&mut self, request: RequestId, attempt: u32, mut plan: Plan) {
        let Some(job) = self.my_jobs.get_mut(&request) else { return };
        job.plans += 1;
        let plan_no = job.plans;
        let claimed: Vec<ResourceRef> = plan.items.iter().filter_map(|it| job.refs.get(it.resource as usize).copied()).collect();
        if claimed.len() != plan.items.len() {
            // The planner named a resource that was not in its view; plan again.
            self.replan(request, attempt);
            return;
        }
        // In the log and in the answer to the client, an item names its owner; `claimed` has the item.
        for (it, r) in plan.items.iter_mut().zip(&claimed) {
            it.resource = r.owner;
        }
        if claimed.is_empty() {
            // Nothing to claim (nothing free, or nothing needed): the plan goes to the client as it is.
            self.d_send_plan(request, attempt, plan, claimed);
            return;
        }
        let (round, sends) = ClaimRound::start(request, attempt, plan_no, Claimer::Server(self.id()), &claimed, RoundConfig::default(), self.clock.ms());
        self.claim_counters.rounds += 1;
        self.claiming.insert(request, Claiming { round, plan, claimed, started: Instant::now(), proposed: false });
        self.send_claims(sends);
    }

    /// Send claims and releases to each resource's address, from this node's copy of the directory.
    /// A claim for an owner the copy does not hold cannot be sent, and counts as refused.
    fn send_claims(&mut self, msgs: Vec<ClaimMsg>) {
        let mut unknown = Vec::new();
        for m in msgs {
            if matches!(m, ClaimMsg::Release { .. }) {
                self.claim_counters.releases += 1;
            }
            match self.dir.get(m.item().owner).map(|row| row.addr.clone()) {
                Some(addr) => self.claim_net.send(&addr, m),
                None => {
                    if let ClaimMsg::Claim { item, request, attempt, plan, .. } = m {
                        unknown.push(ClaimMsg::Refused { item, request, attempt, plan, reason: RefuseReason::NoSuchItem, version: 0, held_for_ms: 0 });
                    }
                }
            }
        }
        for answer in unknown {
            self.on_claim_answer(answer);
        }
    }

    fn on_claim_answer(&mut self, msg: ClaimMsg) {
        let (request, attempt, plan) = match &msg {
            ClaimMsg::Granted { request, attempt, plan, .. } | ClaimMsg::Refused { request, attempt, plan, .. } => (*request, *attempt, *plan),
            ClaimMsg::Claim { .. } | ClaimMsg::Release { .. } | ClaimMsg::Speculative { .. } | ClaimMsg::Withdraw { .. } => return,
        };
        if self.tracing(request) {
            let (granted, reason) = match &msg {
                ClaimMsg::Refused { reason, .. } => (false, Some(format!("{reason:?}"))),
                _ => (true, None),
            };
            let item = msg.item();
            self.trace(request, TraceKind::ClaimAnswer { attempt, owner: item.owner, item: item.item, granted, reason });
        }
        let of = |r: &ClaimRound| (r.request, r.attempt, r.plan) == (request, attempt, plan);
        let releases = if let Some(c) = self.claiming.get_mut(&request).filter(|c| of(&c.round)) {
            c.round.on_answer(&msg)
        } else if let Some((_, r)) = self.closed_rounds.iter_mut().find(|(_, r)| of(r)) {
            r.on_answer(&msg)
        } else if let ClaimMsg::Granted { item, .. } = msg {
            // No round of this node's asked for it any more: a grant nobody counts on is given back.
            vec![ClaimMsg::Release { item, request, attempt, plan, claimer: Claimer::Server(self.id()) }]
        } else {
            Vec::new()
        };
        self.send_claims(releases);
        self.check_round(request);
    }

    fn tick_claims(&mut self, now: u64) {
        if !self.replans.is_empty() {
            let (due, wait): (Vec<_>, Vec<_>) = std::mem::take(&mut self.replans).into_iter().partition(|r| r.0 <= now);
            self.replans = wait;
            for (_, request, attempt) in due {
                if self.my_jobs.get(&request).map(|j| j.attempt) == Some(attempt) {
                    self.enqueue(request, attempt, None);
                }
            }
        }
        let ids: Vec<RequestId> = self.claiming.keys().copied().collect();
        for request in ids {
            let out = self.claiming.get_mut(&request).map_or(Vec::new(), |c| c.round.tick(now));
            self.send_claims(out);
            self.check_round(request);
        }
    }

    /// A round has every grant or has failed. With every grant and at least the margin of the lease
    /// left, the plan goes to the log; with less, or after a refusal, the node plans again.
    fn check_round(&mut self, request: RequestId) {
        let Some(c) = self.claiming.get(&request) else { return };
        if c.proposed {
            return;
        }
        let (attempt, now) = (c.round.attempt, self.clock.ms());
        match c.round.state() {
            RoundState::Claiming | RoundState::Released => {}
            RoundState::Held => {
                self.claim_counters.held += 1;
                self.claim_counters.claim_us += c.started.elapsed().as_micros() as u64;
                let left = c.round.held_until().unwrap_or(0).saturating_sub(now);
                let margin = self.cfg.claim_margin_ms.min(self.sm.config.lease_ms / 2);
                if left >= margin {
                    // Every resource is held, with time to spare: the plan goes straight to the client
                    // (design log D86). Nothing is proposed to the log first.
                    let c = self.claiming.get_mut(&request).unwrap();
                    c.proposed = true;
                    let (plan, claimed) = (c.plan.clone(), c.claimed.clone());
                    self.d_send_plan(request, attempt, plan, claimed);
                } else {
                    // The client could take the plan after the leases have ended: give them back.
                    self.claim_counters.too_late += 1;
                    self.close_round(request, now);
                    self.replan(request, attempt);
                }
            }
            RoundState::Failed => {
                self.claim_counters.failed += 1;
                let refusals = c.round.refusals();
                let read_ago = self.my_jobs.get(&request).map_or(0, |j| now.saturating_sub(j.view_ms));
                for r in &refusals {
                    match r.reason {
                        RefuseReason::Held => {
                            self.claim_counters.refused_held += 1;
                            // The holder had it before this node read the directory: the copy was behind.
                            if r.held_for_ms > read_ago {
                                self.claim_counters.refused_stale += 1;
                            } else {
                                self.claim_counters.refused_contest += 1;
                            }
                        }
                        RefuseReason::Superseded => self.claim_counters.refused_superseded += 1,
                        RefuseReason::NoSuchItem => self.claim_counters.refused_unknown += 1,
                        // A server's claims are never speculative; a contest refuses everyone else.
                        RefuseReason::Stale | RefuseReason::Contested => self.claim_counters.refused_reconciling += 1,
                    }
                }
                if let Some(job) = self.my_jobs.get_mut(&request) {
                    job.skip.extend(refusals.iter().map(|r| r.item));
                }
                // The round has released its other items already.
                self.close_round(request, now);
                if refusals.iter().any(|r| r.reason == RefuseReason::Superseded) {
                    // An owner has seen a newer attempt of this request: this one stops (design log D89).
                    self.d_stop(request, "superseded");
                } else {
                    self.replan(request, attempt);
                }
            }
        }
    }

    /// Release whatever the round may still hold and keep it for late answers.
    fn close_round(&mut self, request: RequestId, now: u64) {
        let Some(mut c) = self.claiming.remove(&request) else { return };
        let out = c.round.release_all();
        self.send_claims(out);
        self.closed_rounds.push((now + 2 * self.sm.config.lease_ms, c.round));
    }

    /// Plan again after a small random wait, at most `MAX_CONFLICT_RETRIES` times (as for a conflict
    /// in cloud mode, D50); after that commit a plan that claims nothing and escalates.
    fn replan(&mut self, request: RequestId, attempt: u32) {
        let Some(job) = self.my_jobs.get(&request).filter(|j| j.attempt == attempt) else { return };
        if job.plans <= MAX_CONFLICT_RETRIES {
            self.claim_counters.replans += 1;
            let due = self.clock.ms() + self.rng.range(REPLAN_BACKOFF_MS.0, REPLAN_BACKOFF_MS.1);
            self.replans.push((due, request, attempt));
            return;
        }
        self.claim_counters.escalations += 1;
        let Some(spec) = self.incident_spec(request) else { return };
        let plan = Plan { priority: spec.severity as u32 * 10_000, unmet: planner::requirements(spec.category, spec.severity), actions: vec![Action::Escalate], ..Plan::default() };
        self.d_send_plan(request, attempt, plan, Vec::new());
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
        // Reads waiting here are answered by the other peers; the client retries.
        self.reads.clear();
        self.log.write("silent_start", serde_json::json!({ "duration_ms": duration_ms }));
    }

    fn end_silence(&mut self) {
        let now = self.clock.ms();
        self.silent.store(false, Ordering::Relaxed);
        self.silent_until = None;
        self.rejoined_at = now;
        self.rejoin_applied = self.paxos.applied_index();
        self.recovery_pending = true;
        self.paxos.rejoin();
        // Nothing was heard during the silence because nothing was listened to: start the
        // suspicion clocks afresh rather than suspect every peer at once.
        for t in self.last_heard.values_mut() {
            *t = now;
        }
        self.suspected.clear();
        // The directory copy missed every update during the silence. It answers no query and takes
        // no work (directory mode) for one heartbeat; meanwhile it takes in the peers' tables
        // (design log D77, D83). Merging both is safe, since no key goes down.
        self.dir.mark_behind(now);
        // Subscribers get the full list again once the copy is settled: the changes queued during the
        // silence do not include those this server missed (design log D140).
        self.subs_to_list.extend(self.client_subs.keys().copied());
        for (peer, _) in &self.cfg.peers {
            self.net.send(*peer, PeerMsg::Dir(DirMsg::SnapshotReq));
        }
        self.log.write("silent_end", serde_json::json!({ "applied": self.rejoin_applied }));
    }

    /// A returning node may not take work until it has heard from a peer and applied
    /// everything that peer had chosen at that moment (that peer and this one are a majority).
    fn check_ready(&mut self, now: u64) {
        if self.ready || self.is_silent() || !self.paxos.caught_up() {
            return;
        }
        self.ready = true;
        let ms = now - self.rejoined_at;
        let applied = self.paxos.applied_index();
        self.counters.recoveries += 1;
        self.counters.last_recovery_ms = ms;
        self.counters.last_recovery_entries = applied.saturating_sub(self.rejoin_applied);
        self.log.write(
            "recovered",
            serde_json::json!({
                "recovery_ms": ms,
                "entries_replayed": applied.saturating_sub(self.rejoin_applied),
                "applied": applied,
                "after_silence": self.recovery_pending,
                "shed": self.counters.shed,
            }),
        );
        self.recovery_pending = false;
        // Pick up any open work that was assigned to us and that we are not already doing. (Directory
        // mode: the log assigns nothing; the others re-bid what this node held, D88.)
        let assigned = if self.direct() { Vec::new() } else { self.sm.assigned_to(self.id()) };
        for (request, attempt) in assigned {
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
        if matches!(self.silent_until, Some(t) if now >= t) {
            self.end_silence();
        }
        // Only a caught-up node that is not silent proposes its own commands or fills gaps; any
        // node votes.
        let active = self.ready && !self.is_silent();
        self.paxos.set_active(active);
        self.paxos.set_can_work(if self.direct() { self.can_serve() } else { active });
        self.paxos.tick(now, &mut self.out);
        self.check_ready(now);
        self.retry_pending(now);
        self.run_delayed(now);
        self.scan_rounds(now);
        if self.direct() {
            self.d_scan(now);
        }
        if now >= self.next_dir_expire {
            self.next_dir_expire = now + DIR_EXPIRE_MS;
            self.dir.expire(now);
            self.drop_closed_subs();
        }
        // Expiries, and subscriptions waiting for this copy to settle.
        self.flush_subs(now);
        if !self.is_silent() {
            self.tick_claims(now);
        }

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
            self.mon.fade_idle_service(now);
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
            self.next_duty = now + DUTY_MS;
            if self.ready && !self.is_silent() {
                self.duties(now);
            }
            self.waiters.retain(|_, w| now < w.since + WAITER_TTL_MS);
            if now >= self.next_sweep {
                self.next_sweep = now + GC_MS;
                let sm = &self.sm;
                self.work_seen.retain(|id| sm.open.contains(id));
                self.lease_seen.retain(|id| sm.resources.get(id).map_or(false, |r| r.lease.is_some()));
            }
            self.tentative.retain(|_, (_, t)| now < *t + 10_000);
            self.closed_rounds.retain(|(until, _)| now < *until);
        }
    }

    /// The periodic jobs a coordinator used to do, now done by every ready, non-silent peer.
    /// Each only proposes a conditional command, so copies from several peers are harmless; the
    /// offsets and turns below only keep the number of copies down.
    fn duties(&mut self, now: u64) {
        let wall = now_ms();
        let me = self.id();

        // Failure detection: a peer this node has heard nothing from (not even `Alive`) for
        // `suspect_ms` is suspected. A timeout is a suspicion, not proof: a wrongly suspected
        // peer asks to be marked eligible again.
        // Directory mode acts on each server's own suspicion, re-bids at once and needs no agreement;
        // it also times overdue work from its own decisions (`direct.rs`, design log D88).
        if self.direct() {
            self.d_duties(now);
        }
        let peers: Vec<NodeId> = if self.direct() { Vec::new() } else { self.cfg.peers.iter().map(|p| p.0).collect() };
        for p in peers {
            if !self.sm.is_eligible(p) {
                continue;
            }
            let quiet = now.saturating_sub(self.last_heard.get(&p).copied().unwrap_or(self.rejoined_at));
            if quiet > self.cfg.suspect_ms && now >= self.suspect_at.get(&p).copied().unwrap_or(0) {
                self.suspect_at.insert(p, now + 1_000);
                self.log.write("suspect", serde_json::json!({ "peer": p, "quiet_ms": quiet }));
                self.submit(CmdKind::MarkIneligible { node: p });
            }
        }

        // Lease expiry. A lease runs for `lease_ms` from when this node saw it granted, on this
        // node's clock (a node that learns of a lease late counts from then). The worker whose plan
        // holds the lease expires it; the others step in only after twice as long.
        if self.expire_inflight.is_none() {
            let lease_ms = self.sm.config.lease_ms;
            let lease_seen = &mut self.lease_seen;
            let sm = &self.sm;
            let holder = |r: &Resource| r.lease.as_ref().and_then(|l| sm.requests.get(&l.request)).map(|q| q.worker);
            let items: Vec<(ResourceId, u64)> = sm
                .resources
                .values()
                .filter(|r| r.lease.is_some())
                .filter(|r| lease_seen.age(r.id, r.version, now) >= if holder(r) == Some(me) { lease_ms } else { 2 * lease_ms })
                .map(|r| (r.id, r.version))
                .collect();
            if !items.is_empty() {
                self.expire_inflight = Some(self.submit(CmdKind::ExpireLeases { items }));
            }
        }

        // Work that has been assigned for too long is offered again: every eligible peer except
        // the stuck worker opens the round for the next attempt, timed on its own clock from
        // when it saw the assignment.
        if self.sm.is_eligible(me) && !self.direct() {
            let timeout = self.sm.config.work_timeout_ms;
            let open: Vec<(RequestId, u32, NodeId)> = self.sm.open.iter().filter_map(|id| self.sm.requests.get(id).map(|r| (*id, r.attempt, r.worker))).collect();
            for (request, attempt, worker) in open {
                if worker != me && self.work_seen.age(request, attempt as u64, now) >= timeout {
                    self.start_round(request, attempt + 1, Some(worker), true);
                }
            }
        }

        // Garbage collection, if nobody has done it for a while (`next_gc` moves on whenever a
        // `Gc` is applied, whoever proposed it).
        if now >= self.next_gc {
            self.next_gc = now + GC_MS + me as u64 * 1_000;
            self.submit(CmdKind::Gc { before_ms: wall.saturating_sub(self.sm.config.retain_ms) });
        }

        // Fault injection: every peer runs the timer, offset by a second per node ID, and proposes
        // only if no fault took effect in the current period. The state machine accepts one
        // pending fault at a time, and only when every peer is eligible.
        let period = self.sm.config.fault_period_ms;
        if period > 0 {
            if self.next_fault == 0 {
                self.next_fault = now.saturating_add(period + me as u64 * 1_000);
            } else if now >= self.next_fault {
                self.next_fault = now.saturating_add(period);
                if self.last_fault_ok == 0 || now >= self.last_fault_ok + period {
                    let victim = self.sm.nodes[self.rng.below(self.sm.nodes.len() as u64) as usize];
                    let max = self.sm.config.fault_max_ms.max(1_001);
                    let duration_ms = self.rng.range(1_000, max);
                    self.submit(CmdKind::FaultInject { fault_id: wall, victim, duration_ms });
                }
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
                if self.is_silent() {
                    AdminResp::Err("this node is silent".into())
                } else {
                    let victim = victim.unwrap_or_else(|| self.sm.nodes[self.rng.below(self.sm.nodes.len() as u64) as usize]);
                    let max = self.sm.config.fault_max_ms.max(1_001);
                    let duration_ms = duration_ms.unwrap_or_else(|| self.rng.range(1_000, max));
                    self.submit(CmdKind::FaultInject { fault_id: now_ms(), victim, duration_ms });
                    AdminResp::Ok
                }
            }
            AdminReq::Confirmed => AdminResp::Confirmed(self.confirmed_rows()),
            AdminReq::Trace { after } => match &mut self.trace {
                Some(t) => {
                    let (next, events) = t.read(after);
                    AdminResp::Trace { enabled: true, next, events, now_ms: now_ms(), newest: t.newest() }
                }
                None => AdminResp::Trace { enabled: false, next: after, events: Vec::new(), now_ms: now_ms(), newest: 0 },
            },
            AdminReq::Reconciling => AdminResp::Reconciling(self.sm.reconcile_view()),
            AdminReq::SetConfig(c) => {
                // Whichever peer receives the change proposes it.
                if let Err(e) = c.validate() {
                    AdminResp::Err(e)
                } else if c.version <= self.sm.config.version {
                    AdminResp::Err(format!("version must be greater than {}", self.sm.config.version))
                } else if self.is_silent() {
                    AdminResp::Err("this node is silent".into())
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
        let pc = self.paxos.counters();
        NodeStatus {
            id: self.id(),
            chosen_upto: self.paxos.chosen_upto(),
            // The state machine's own index, not the core's: the core counts a slot as applied
            // when it hands it over, and the state machine applies it at the end of the event
            // batch. The fingerprint below belongs to this index (design log D75).
            applied: self.sm.applied,
            max_slot_seen: self.paxos.max_slot_seen(),
            base_index: self.paxos.base_index(),
            silent: self.is_silent(),
            ready: self.ready,
            eligible: self.sm.eligible.iter().copied().collect(),
            queue_len: self.mon.queue_len(),
            state_hash: if with_hash { self.sm.hash() } else { 0 },
            config: Some(self.sm.config.clone()),
            cost: select::cost_micros(&self.sm.config.weights, &comps),
            components: comps,
            sent: self.stats.snapshot(),
            proposals: pc.proposals,
            slots_lost: pc.slots_lost,
            paxos_rejects: pc.rejects,
            paxos_resends: pc.resends,
            gap_fills: pc.gap_fills,
            catchup_slots: pc.catchup_slots,
            catchup_snapshots: pc.catchup_snapshots,
            amnesic: self.paxos.amnesic(),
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
            log_bytes: self.paxos.log_bytes(),
            bid_age_us: self.counters.bid_age_us,
            bid_age_n: self.counters.bid_age_n,
            requests_kept: self.sm.requests.len() as u64,
            cpu_centis: crate::loadmon::process_cpu_centis(),
            rss_kb: crate::loadmon::rss_kb(),
            chaos_dropped: self.chaos.dropped.load(Ordering::Relaxed),
            chaos_duplicated: self.chaos.duplicated.load(Ordering::Relaxed),
            dir_rows: self.dir.len() as u64,
            dir_hash: self.dir.hash(),
            dir_settled: self.dir.is_settled(self.clock.ms()),
            dir: self.dir.stats.clone(),
            resource_source: self.cfg.resources.as_str().into(),
            claims: self.claim_counters.clone(),
            late_bids: self.counters.late_bids,
            late_bid_stops: self.counters.late_bid_stops,
            already_taken_replies: self.counters.already_taken_replies,
            rebids_after_suspicion: self.counters.rebids_after_suspicion,
            wrong_suspicions: self.counters.wrong_suspicions,
            jobs_cancelled: self.counters.jobs_cancelled,
            accept_conflicts: self.counters.accept_conflicts,
            takes: self.counters.takes,
            not_taken_in: self.counters.not_taken_in,
            confirmed: self.confirmed_count(),
            // Commands this node still waits to see applied (it stops counting one after 40 tries), and
            // the oldest of those or of the commands still queued in the proposer (which keeps them).
            log_backlog: self.pending.len().max(self.paxos.queued()) as u64,
            log_lag_ms: self.pending.values().map(|p| p.cmd.ts_ms).chain(self.paxos.oldest_queued_ts()).min().map_or(0, |t| now_ms().saturating_sub(t)),
            suspected: self.suspected_list(),
            working: self.working_list(),
            record: self.cfg.record.as_str().into(),
            dir_subscribers: self.client_subs.len() as u64,
            dir_lists_sent: self.counters.dir_lists_sent,
            dir_notifies_sent: self.counters.dir_notifies_sent,
            changes_answered: self.counters.changes_answered,
            reconciling_open: self.sm.reconciling.len() as u64,
            reconciling_incidents: self.sm.incidents.values().filter(|i| i.status == IncidentStatus::Reconciling).count() as u64,
            presumed_aborts: self.counters.presumed_aborts,
            aborts_released: self.counters.aborts_released,
            aborts_overruled: self.counters.aborts_overruled,
            takes_refused: self.counters.takes_refused,
            retries_after_abort: self.counters.retries_after_abort,
            abort_release_ms: self.counters.abort_release_ms,
            aborts_deferred: self.counters.aborts_deferred,
            no_bids: self.counters.no_bids,
            busy_replies: self.counters.busy_replies,
            busy_at_once: self.counters.busy_at_once,
            strangers: self.counters.strangers,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paxos::PaxosMsg;

    fn reply() -> ReplyTx {
        mpsc::unbounded_channel().0
    }
    fn incident() -> IncidentSpec {
        IncidentSpec { reporter: 1, category: Category::Medical, zone: 0, severity: 1, created_ms: 0, ttl_ms: 1 }
    }
    fn bid() -> PeerMsg {
        PeerMsg::Bid(Bid { request: RequestId { client: 1, seq: 1 }, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 }, exclude: None })
    }
    fn paxos(m: PaxosMsg) -> PeerMsg {
        PeerMsg::Paxos(m)
    }
    fn is_urgent(ev: Event) -> bool {
        let (mut high, mut low) = (Vec::new(), std::collections::VecDeque::new());
        route(ev, &mut high, &mut low, false);
        assert_eq!(high.len() + low.len(), 1);
        !high.is_empty()
    }

    #[test]
    fn keep_alive_traffic_is_urgent_and_load_waits() {
        let id = RequestId { client: 1, seq: 1 };
        let ballot = crate::paxos::Ballot { round: 1, node: 2 };
        // What keeps the cluster alive: the shared log, liveness, catch-up, disk reports.
        assert!(is_urgent(Event::Peer(2, paxos(PaxosMsg::Prepare { slot: 1, ballot }))));
        assert!(is_urgent(Event::Peer(2, paxos(PaxosMsg::Accepted { slot: 1, ballot }))));
        assert!(is_urgent(Event::Peer(2, paxos(PaxosMsg::Alive { chosen_upto: 1, applied: 1, max_slot: 1, max_round: 1, ready: true }))));
        assert!(is_urgent(Event::Peer(2, paxos(PaxosMsg::CatchUp { from: 1 }))));
        assert!(is_urgent(Event::Peer(2, paxos(PaxosMsg::Slots { first: 1, values: Vec::new() }))));
        assert!(is_urgent(Event::Peer(2, PeerMsg::Ping { seq: 1, sent_us: 0 })));
        assert!(is_urgent(Event::Peer(2, PeerMsg::Pong { seq: 1, sent_us: 0 })));
        assert!(is_urgent(Event::Synced { ticket: 1, micros: 1 }));
        assert!(is_urgent(Event::Admin(AdminReq::Status, reply())));
        assert!(is_urgent(Event::Shutdown));
        // What is load.
        assert!(!is_urgent(Event::Client { id, op: ClientOp::SubmitIncident(incident()), reply: reply() }));
        assert!(!is_urgent(Event::Peer(2, bid())));
        assert!(!is_urgent(Event::JobDone { request: id, attempt: 1, plan: Plan::default(), service_us: 1, cancelled: false }));
    }

    #[test]
    fn a_catching_up_node_sheds_new_work_only() {
        let id = RequestId { client: 1, seq: 1 };
        let offer = ResourceSpec { owner: 1, kind: ResourceKind::Medic, quantity: 1, zone: 0, ttl_ms: 1 };
        assert!(sheddable(&Event::Client { id, op: ClientOp::SubmitIncident(incident()), reply: reply() }));
        assert!(sheddable(&Event::Client { id, op: ClientOp::OfferResource(offer), reply: reply() }));
        assert!(sheddable(&Event::Peer(2, bid())));
        // A status query is cheap and may be the reason someone is looking at this node.
        assert!(!sheddable(&Event::Client { id, op: ClientOp::GetStatus(id), reply: reply() }));
        // The shared log, and results of this node's own work, are not new work.
        assert!(!sheddable(&Event::Peer(2, paxos(PaxosMsg::CatchUp { from: 1 }))));
        assert!(!sheddable(&Event::JobDone { request: id, attempt: 1, plan: Plan::default(), service_us: 1, cancelled: false }));
    }

    #[test]
    fn rank_is_a_permutation_that_changes_with_the_request() {
        let nodes = [1, 2, 3];
        let mut first = [0usize; 3];
        for seq in 0..1_000 {
            let id = RequestId { client: 7, seq };
            let mut ranks: Vec<usize> = nodes.iter().map(|n| rank(id, *n, &nodes)).collect();
            if let Some(n) = nodes.iter().position(|n| rank(id, *n, &nodes) == 0) {
                first[n] += 1;
            }
            ranks.sort_unstable();
            assert_eq!(ranks, vec![0, 1, 2], "every request orders the three peers");
        }
        for (i, n) in first.iter().enumerate() {
            assert!((250..=400).contains(n), "node {} acts first for {n} of 1000 requests", i + 1);
        }
    }

    /// A node assembled with two peers it cannot reach, and no planner pool.
    fn lone_node(name: &str, id: NodeId) -> (Node, std::sync::mpsc::Receiver<Job>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("rm-node-{name}-{}", now_us()));
        let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, "127.0.0.1:1".to_string())).collect();
        let mut cfg = NodeConfig::new(id, peers, dir.clone());
        cfg.fsync = false;
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let (job_tx, jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        (node, jobs, dir)
    }

    /// A node that is not caught up answers no reads: its state may be old.
    #[tokio::test]
    async fn a_peer_that_is_not_ready_answers_no_status_read() {
        let (mut node, _jobs, dir) = lone_node("read", 1);
        // Find a request this node acts on first, so no rank delay is involved.
        let id = (0..100).map(|seq| RequestId { client: 3, seq }).find(|id| rank(*id, 1, &[1, 2, 3]) == 0).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        assert!(!node.ready);
        node.on_event(Event::Client { id, op: ClientOp::GetStatus(id), reply: tx.clone() });
        node.on_tick();
        assert!(node.reads.is_empty() && node.paxos.queued() == 0, "no barrier while not ready");
        assert!(rx.try_recv().is_err());
        node.ready = true;
        node.on_event(Event::Client { id, op: ClientOp::GetStatus(id), reply: tx });
        node.on_tick();
        assert_eq!(node.reads.len(), 1, "a ready node starts the read with a barrier in the log");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The status must describe one moment: the applied index it reports is the one its state
    /// fingerprint was taken at. A slot the core has handed over but the state machine has not
    /// applied yet (it is applied at the end of the event batch) must not be counted.
    #[tokio::test]
    async fn status_reports_the_index_its_state_hash_belongs_to() {
        let (mut node, _jobs, dir) = lone_node("status", 1);
        let gc = vec![Command { origin: 2, seq: 1, ts_ms: 1, kind: CmdKind::Gc { before_ms: 0 } }];
        let ballot = crate::paxos::Ballot { round: 1, node: 2 };
        node.on_event(Event::Peer(2, PeerMsg::Paxos(PaxosMsg::Chosen { slot: 1, ballot, value: Some(gc) })));
        // A status request handled in the same batch, before the batch is applied.
        let before = node.status(true);
        assert_eq!((before.applied, before.state_hash), (node.sm.applied, node.sm.hash()), "applied {} reported with the state of {}", before.applied, node.sm.applied);
        node.pump();
        let after = node.status(true);
        assert_eq!((after.applied, after.state_hash), (1, node.sm.hash()));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Under a baseline policy nobody bids, so the winner of an overdue round may not know of it.
    /// A peer that sees the work overdue proposes the reassignment for the computed winner.
    #[tokio::test]
    async fn overdue_work_under_a_baseline_is_reassigned_to_the_computed_winner() {
        let (mut node, _jobs, dir) = lone_node("overdue", 1);
        node.ready = true;
        node.sm.config.policy = Policy::StaticId;
        let request = RequestId { client: 1, seq: 1 };
        let assign = CmdKind::Assign { request, incident: incident(), worker: 3, selection: Selection::StaticId };
        node.on_apply(Apply::Entry(crate::paxos::Entry { index: 1, cmd: Command { origin: 3, seq: 1, ts_ms: 0, kind: assign } }));
        // Node 1 sees node 3's work overdue. Without node 3 the static winner is node 2, not node 1.
        node.start_round(request, 2, Some(3), true);
        let proposed: Vec<&CmdKind> = node.pending.values().map(|p| &p.cmd.kind).collect();
        assert!(
            proposed.iter().any(|k| matches!(k, CmdKind::Reassign { request: r, old_attempt: 1, worker: 2, .. } if *r == request)),
            "node 1 proposes the reassignment to node 2: {proposed:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A node returning from a silence heard nothing during it because it listened to nothing. It
    /// must not suspect its peers for that: its suspicion clocks start again when the silence ends.
    #[tokio::test]
    async fn a_returning_peer_does_not_suspect_peers_it_could_not_hear() {
        let (mut node, _jobs, dir) = lone_node("rejoin", 1);
        node.begin_silence(100);
        // Longer than the suspicion timeout (400 ms) since this node last heard anything.
        std::thread::sleep(Duration::from_millis(600));
        node.on_tick();
        assert!(!node.is_silent(), "the silence is over");
        // Caught up at once (as when the backlog is small), and the periodic jobs run.
        node.ready = true;
        let now = node.clock.ms();
        node.duties(now);
        let suspected: Vec<&CmdKind> = node.pending.values().map(|p| &p.cmd.kind).filter(|k| matches!(k, CmdKind::MarkIneligible { .. })).collect();
        assert!(suspected.is_empty(), "healthy peers were suspected: {suspected:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Two peers each believe they won a request (they saw different bids) and both propose the
    /// assignment. The first in the log takes effect; the second is a duplicate and starts nothing.
    #[tokio::test]
    async fn two_winners_for_one_request_assign_once() {
        let (mut node, jobs, dir) = lone_node("two-winners", 1);
        node.sm.config.policy = Policy::StaticId;
        let request = RequestId { client: 1, seq: 1 };
        let assign = |worker| CmdKind::Assign { request, incident: incident(), worker, selection: Selection::StaticId };
        // Node 3 proposed itself; node 2, which missed a bid, proposed itself too.
        node.on_apply(Apply::Entry(crate::paxos::Entry { index: 1, cmd: Command { origin: 3, seq: 1, ts_ms: 0, kind: assign(3) } }));
        node.on_apply(Apply::Entry(crate::paxos::Entry { index: 2, cmd: Command { origin: 2, seq: 1, ts_ms: 0, kind: assign(2) } }));
        assert_eq!(node.sm.stats.assigned.values().sum::<u64>(), 1, "one assignment took effect");
        assert_eq!((node.sm.requests[&request].worker, node.sm.requests[&request].attempt), (3, 1), "the first in the log stands");
        assert!(jobs.try_iter().next().is_none(), "node 1 was not the worker and starts nothing");
        let _ = std::fs::remove_dir_all(dir);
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
            node.on_apply(Apply::Entry(crate::paxos::Entry { index, cmd: Command { origin, seq, ts_ms: 0, kind } }));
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
    fn claim_answers_are_urgent_and_directory_traffic_is_load() {
        let item = ResourceRef { owner: 40, item: 0 };
        let id = RequestId { client: 1, seq: 1 };
        let granted = ClaimMsg::Granted { item, request: id, attempt: 1, plan: 1, lease_ms: 1_000, version: 2 };
        assert!(is_urgent(Event::Claim(granted)), "its lease is already running at the resource");
        assert!(!is_urgent(Event::Dir { msg: DirMsg::Query { qid: 1, query: crate::directory::msg::Query::Online }, reply: reply(), conn: ClientConn::new() }));
        assert!(!is_urgent(Event::Peer(2, PeerMsg::Dir(DirMsg::SnapshotReq))));
    }

    /// A copy that has just started (or just took in a peer's table) may be missing clients for one
    /// heartbeat period, so it does not answer; another server does.
    #[tokio::test]
    async fn only_a_settled_copy_answers_queries() {
        use crate::directory::msg::Query;
        for (heartbeat_ms, answers) in [(60_000, false), (0, true)] {
            let dir = std::env::temp_dir().join(format!("rm-node-query-{heartbeat_ms}-{}", now_us()));
            let mut cfg = NodeConfig::new(1, Vec::new(), dir.clone());
            cfg.fsync = false;
            cfg.dir_heartbeat_ms = heartbeat_ms;
            let (events_tx, _events_rx) = mpsc::unbounded_channel();
            let (job_tx, _jobs) = std::sync::mpsc::channel();
            let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
            let (mut node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
            let (tx, mut rx) = mpsc::unbounded_channel();
            node.on_event(Event::Dir { msg: DirMsg::Query { qid: 7, query: Query::Online }, reply: tx, conn: ClientConn::new() });
            assert_eq!(rx.try_recv().is_ok(), answers, "heartbeat {heartbeat_ms} ms");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    // ----- client subscriptions (design log D140, D145) -----

    /// A lone node whose directory copy settles `heartbeat_ms` after it starts.
    fn dir_node(name: &str, heartbeat_ms: u64) -> (Node, PathBuf) {
        let dir = std::env::temp_dir().join(format!("rm-node-{name}-{}", now_us()));
        let mut cfg = NodeConfig::new(1, Vec::new(), dir.clone());
        cfg.fsync = false;
        cfg.dir_heartbeat_ms = heartbeat_ms;
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let (job_tx, _jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        (node, dir)
    }

    fn dir_user(id: u64, zone: ZoneId) -> crate::directory::msg::Row {
        use crate::directory::msg::{Caps, Role, Row};
        Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: "10.0.0.1:7000".into(), resources: vec![], subscribed: vec![] }
    }

    fn subscribe(sid: u64, zone: ZoneId, reply: ReplyTx) -> Event {
        let filter = crate::directory::Filter { zone: Some(zone), ..Default::default() };
        Event::Dir { msg: DirMsg::Subscribe { sid, filter }, reply, conn: ClientConn::new() }
    }

    fn is_list(r: Option<NodeReply>) -> Option<usize> {
        match r {
            Some(NodeReply::Dir(DirMsg::Subscribed { rows, .. })) => Some(rows.len()),
            _ => None,
        }
    }

    /// A copy that may be missing clients sends no list: the first one waits until it is settled (an
    /// untested rule in the review of 2026-11-17).
    #[tokio::test]
    async fn a_subscription_is_listed_only_once_the_copy_is_settled() {
        let (mut node, dir) = dir_node("sub-settle", 50);
        let (tx, mut rx) = mpsc::unbounded_channel();
        node.on_event(subscribe(1, 3, tx));
        node.on_tick();
        assert!(rx.try_recv().is_err(), "no list from a copy that is not settled");
        std::thread::sleep(Duration::from_millis(60));
        node.on_tick();
        assert_eq!(is_list(rx.try_recv().ok()), Some(0));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A silent server pushes nothing; when it returns it sends the full list, not the changes it
    /// queued (an untested rule in the review of 2026-11-17).
    #[tokio::test]
    async fn a_silent_server_pushes_nothing_and_lists_again_when_it_returns() {
        let (mut node, dir) = dir_node("sub-silent", 0);
        let (tx, mut rx) = mpsc::unbounded_channel();
        node.on_event(subscribe(1, 3, tx));
        assert_eq!(is_list(rx.try_recv().ok()), Some(0));
        node.begin_silence(60_000);
        let now = node.clock.ms();
        node.dir.apply(&crate::directory::msg::Update::Publish(dir_user(7, 3)), now);
        node.flush_subs(now);
        node.on_tick();
        assert!(rx.try_recv().is_err(), "a silent server pushes nothing");
        node.begin_silence(0);
        node.on_tick();
        node.on_tick();
        assert_eq!(is_list(rx.try_recv().ok()), Some(1), "the full list after the silence");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A subscriber whose queue overflowed gets the full list, not the changes that are left (an
    /// untested rule in the review of 2026-11-17).
    #[tokio::test]
    async fn a_subscriber_whose_queue_overflowed_gets_the_full_list() {
        use crate::directory::SUB_QUEUE;
        let (mut node, dir) = dir_node("sub-overflow", 0);
        let (tx, mut rx) = mpsc::unbounded_channel();
        node.on_event(subscribe(1, 3, tx));
        assert_eq!(is_list(rx.try_recv().ok()), Some(0));
        let now = node.clock.ms();
        let n = SUB_QUEUE as u64 + 10;
        for i in 0..n {
            node.dir.apply(&crate::directory::msg::Update::Publish(dir_user(1_000 + i, 3)), now);
        }
        node.flush_subs(now);
        assert_eq!(is_list(rx.try_recv().ok()), Some(n as usize));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Lists are paced (design log D145): after a silence a server owes every subscription a full list,
    /// and sends only about `LIST_BUDGET` rows' worth per turn of its loop, the rest on later ticks.
    #[tokio::test]
    async fn lists_owed_after_a_silence_are_paced_over_ticks() {
        let (mut node, dir) = dir_node("sub-paced", 0);
        let now = node.clock.ms();
        for i in 0..5_000u64 {
            node.dir.apply(&crate::directory::msg::Update::Publish(dir_user(1 + i, 3)), now);
        }
        // Thirty subscriptions made during a silence are all owed a list when it ends.
        node.begin_silence(60_000);
        let mut rxs = Vec::new();
        for sid in 0..30 {
            let (tx, rx) = mpsc::unbounded_channel();
            node.on_event(subscribe(sid, 3, tx));
            rxs.push(rx);
        }
        node.begin_silence(0);
        node.on_tick();
        let lists = |rxs: &mut Vec<mpsc::UnboundedReceiver<NodeReply>>| rxs.iter_mut().filter_map(|rx| is_list(rx.try_recv().ok())).count();
        // Each list here looks at 10,000 rows (the table and the list): five fit in one turn.
        let first = lists(&mut rxs);
        assert!((1..=6).contains(&first), "{first} of 30 lists in one turn of the loop");
        for _ in 0..10 {
            node.on_tick();
        }
        assert_eq!(first + lists(&mut rxs), 30, "every subscription is listed within a few ticks");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Review of 2026-11-17, problem 9: a subscriber that reads nothing (its process is stopped, or its
    /// network stalls) must not grow the server's memory without bound. Its pushes stop at a limit,
    /// and it is listed again once it reads.
    #[tokio::test]
    async fn a_stalled_subscriber_costs_bounded_memory() {
        use crate::directory::SUB_QUEUE;
        let (mut node, dir) = dir_node("sub-stalled", 0);
        let (tx, rx) = mpsc::unbounded_channel();
        node.on_event(subscribe(1, 3, tx));
        let (other, _other_rx) = mpsc::unbounded_channel();
        for i in 0..30_000u64 {
            node.on_event(Event::Dir { msg: DirMsg::Update(crate::directory::msg::Update::Publish(dir_user(10_000 + i, 3))), reply: other.clone(), conn: ClientConn::new() });
        }
        assert!(rx.len() <= SUB_QUEUE + 2, "{} messages queued for a subscriber that reads nothing", rx.len());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// An installed snapshot rebuilds the change index: every incident in it counts as changed at the
    /// snapshot's index (design log D142; an untested rule in the review of 2026-11-17).
    #[tokio::test]
    async fn an_installed_snapshot_rebuilds_the_change_index() {
        let (mut node, _jobs, dir) = lone_node("snap-index", 1);
        let mut sm = StateMachine::new(&[1, 2, 3]);
        for seq in 1..=3 {
            let incident = IncidentSpec { reporter: 1, category: Category::Medical, zone: 2, severity: 1, created_ms: 0, ttl_ms: 1_000_000 };
            sm.apply(seq, &Command { origin: 1, seq: 0, ts_ms: 1_000, kind: CmdKind::Started { request: RequestId { client: 5, seq }, attempt: 1, worker: 2, incident } });
        }
        node.on_apply(Apply::Snapshot(7, Arc::new(sm.snapshot())));
        node.ready = true;
        let (tx, mut rx) = mpsc::unbounded_channel();
        node.on_client(RequestId { client: 9, seq: 1 }, ClientOp::ChangesSince { since: 0, zones: vec![], limit: 100 }, tx);
        match rx.try_recv() {
            Ok(NodeReply::Response { result: OpResult::Changes { changes, upto, more }, .. }) => {
                assert_eq!(changes.iter().map(|c| (c.incident.id.seq, c.changed_at)).collect::<Vec<_>>(), vec![(1, 7), (2, 7), (3, 7)]);
                assert_eq!((upto, more), (7, false));
            }
            other => panic!("{other:?}"),
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Found by the recovery measurement (D83): a copy returning from a silence held only the rows
    /// that had not expired, and counted as settled until a peer's table arrived.
    #[tokio::test]
    async fn a_copy_returning_from_a_silence_answers_no_query_for_a_heartbeat() {
        use crate::directory::msg::Query;
        let dir = std::env::temp_dir().join(format!("rm-node-behind-{}", now_us()));
        let mut cfg = NodeConfig::new(1, Vec::new(), dir.clone());
        cfg.fsync = false;
        cfg.dir_heartbeat_ms = 50;
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let (job_tx, _jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (mut node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        std::thread::sleep(Duration::from_millis(60));
        assert!(node.dir.is_settled(node.clock.ms()), "settled one heartbeat after starting");
        node.begin_silence(0);
        node.on_tick();
        assert!(!node.is_silent());
        let (tx, mut rx) = mpsc::unbounded_channel();
        node.on_event(Event::Dir { msg: DirMsg::Query { qid: 1, query: Query::Online }, reply: tx, conn: ClientConn::new() });
        assert!(rx.try_recv().is_err(), "no answer right after the silence");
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
