//! Shared data types: identifiers, the incident/resource model, replicated
//! commands, and every message that crosses the network.

use serde::{Deserialize, Serialize};

use crate::directory::msg::{ClaimMsg, Claimer, ClientId, DirMsg, ResourceRef};
use crate::directory::DirStats;
use crate::paxos::PaxosMsg;

pub type NodeId = u8;
/// A Raft term (used only by `src/raft`, kept for comparison).
pub type Term = u64;
pub type Index = u64;
pub type ZoneId = u16;
pub type ResourceId = u64;

/// Identifies one client operation. It stays the same across client retries and
/// whichever peer answers, which is what makes retries idempotent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RequestId {
    pub client: u64,
    pub seq: u64,
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:x}:{}", self.client, self.seq)
    }
}

// ---------------------------------------------------------------------------
// Incident and resource model
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Category {
    BlockedRoad,
    PowerOutage,
    LabIncident,
    Flooding,
    NetworkOutage,
    Medical,
    Technical,
}

impl Category {
    pub const ALL: [Category; 7] =
        [Category::BlockedRoad, Category::PowerOutage, Category::LabIncident, Category::Flooding, Category::NetworkOutage, Category::Medical, Category::Technical];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ResourceKind {
    Medic,
    FirstAidKit,
    Technician,
    Electrician,
    Generator,
    Pump,
    Vehicle,
    NetworkKit,
    HazmatKit,
    Security,
}

impl ResourceKind {
    pub const ALL: [ResourceKind; 10] = [
        ResourceKind::Medic,
        ResourceKind::FirstAidKit,
        ResourceKind::Technician,
        ResourceKind::Electrician,
        ResourceKind::Generator,
        ResourceKind::Pump,
        ResourceKind::Vehicle,
        ResourceKind::NetworkKit,
        ResourceKind::HazmatKit,
        ResourceKind::Security,
    ];
}

/// What a client sends when reporting an incident.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentSpec {
    pub reporter: u64,
    pub category: Category,
    pub zone: ZoneId,
    /// 1 (minor) to 5 (critical).
    pub severity: u8,
    pub created_ms: u64,
    pub ttl_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IncidentStatus {
    /// Reported; a worker is computing the response plan.
    Open,
    /// A response plan has been committed.
    Planned,
    /// A resource or task of this incident is held by two parties who both acted on it, and the shared
    /// log records the contest (design log D131-D133). Shown on all three servers until it is resolved;
    /// the status then goes back to `Planned` or `Open`. Added last, so older encodings still read.
    Reconciling,
}

// ---------------------------------------------------------------------------
// Claims, conflicts and the Reconciling state (design log D130-D139)
// ---------------------------------------------------------------------------

/// One claim on an item: the request it was made for and who made it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Party {
    pub request: RequestId,
    pub claimer: Claimer,
}

/// Names one contest. Contests on one item only go up: an owner's are `(its incarnation, its own
/// counter)`, a task's are `(0, the log index that opened it)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ContestId {
    pub epoch: u64,
    pub n: u64,
}

/// A response task: one action of the plan taken for an incident (`plan.actions[index]`), which a
/// volunteer can claim (design log D134).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TaskRef {
    pub incident: RequestId,
    pub index: u32,
}

/// What can be contested: a resource (decided by its owner) or a response task (decided by the log).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Contested {
    Resource(ResourceRef),
    Task(TaskRef),
}

/// How a contest ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Resolution {
    /// Every loser undid what it did and withdrew.
    Withdrawn,
    /// The losers' own leases ran out, so nobody but the holder counts on the item any more.
    LeaseEnded,
    /// A newer contest on the same item replaced it.
    Superseded,
    /// The incident was collected, and its tasks with it.
    Collected,
}

/// What an owner tells the shared log about a contest on one of its items (design log D132).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContestReport {
    Open { item: Contested, id: ContestId, holder: Party, losers: Vec<Party> },
    Close { item: Contested, id: ContestId, how: Resolution },
}

/// The answer to a task claim or release.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskOutcome {
    /// The task is this party's.
    Granted,
    /// Someone else holds it; the claim was not acted on, so it is simply refused.
    Refused,
    /// Someone else holds it and this claim was acted on: the task is `Reconciling`.
    Contested,
    /// The party gave the task up (or withdrew from the contest).
    Released,
    /// The incident has no such task (yet), or it was collected.
    NoSuchTask,
}

/// One open contest, as `rm-ctl reconciling` shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileRow {
    pub item: Contested,
    pub id: ContestId,
    pub holder: Party,
    pub losers: Vec<Party>,
    /// The log timestamp of the command that opened it.
    pub since_ms: u64,
}

/// A server's view of the Reconciling state: open contests, and counts since it started.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileView {
    pub applied: Index,
    pub open: Vec<ReconcileRow>,
    pub opened: u64,
    pub closed: u64,
    /// Incidents whose status is `Reconciling` now.
    pub incidents: Vec<RequestId>,
    pub tasks_held: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    /// The incident ID is the ID of the request that reported it.
    pub id: RequestId,
    pub spec: IncidentSpec,
    pub status: IncidentStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceSpec {
    pub owner: u64,
    pub kind: ResourceKind,
    pub quantity: u32,
    pub zone: ZoneId,
    pub ttl_ms: u64,
}

/// A time-limited reservation of a resource for one incident.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub request: RequestId,
    pub expires_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resource {
    pub id: ResourceId,
    pub spec: ResourceSpec,
    /// Incremented on every change; a plan is accepted only against the versions it read.
    pub version: u64,
    pub lease: Option<Lease>,
    pub expires_ms: u64,
}

// ---------------------------------------------------------------------------
// Response plan
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Dispatch,
    SecureArea,
    Treat,
    Evacuate,
    RestorePower,
    PumpWater,
    Contain,
    RestoreNetwork,
    ClearRoad,
    Repair,
    Escalate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanItem {
    pub resource: ResourceId,
    /// The resource version the planner read. Checked again when the plan is committed.
    pub version: u64,
    pub kind: ResourceKind,
    pub zone: ZoneId,
    /// Expected travel cost to the incident, averaged over the simulated scenarios.
    pub eta: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Plan {
    pub priority: u32,
    /// Assigned resources, nearest first (this is the prioritized responder list).
    pub items: Vec<PlanItem>,
    /// Zones from the primary responder to the incident.
    pub route: Vec<ZoneId>,
    pub actions: Vec<Action>,
    /// Required resource kinds that could not be assigned.
    pub unmet: Vec<ResourceKind>,
    /// Number of travel-time scenarios evaluated.
    pub rounds: u32,
}

// ---------------------------------------------------------------------------
// Shared (replicated) configuration
// ---------------------------------------------------------------------------

/// How the worker for a request is ranked. The agreement layer is the same for all three.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Policy {
    /// Peers exchange measured costs and the lowest cost wins (our proposal).
    Metric,
    /// The highest-ID eligible peer wins (Bully-style baseline).
    StaticId,
    /// A peer chosen by a hash of the request (uniform-random baseline).
    Random,
}

impl std::str::FromStr for Policy {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "metric" | "bid" | "bids" => Ok(Policy::Metric),
            "static" | "staticid" | "static-id" | "id" => Ok(Policy::StaticId),
            "random" | "uniform" => Ok(Policy::Random),
            _ => Err(format!("unknown policy {s}")),
        }
    }
}

/// Index of each term in the cost function (survey Equation 1).
pub const W_QUEUE: usize = 0;
pub const W_CPU: usize = 1;
pub const W_DELAY: usize = 2;
pub const W_SERVICE: usize = 3;
pub const W_IO: usize = 4;
pub const W_RELIABILITY: usize = 5;

/// Configuration that every peer must agree on. It lives in the replicated
/// state, so a change is ordered with the commands it affects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedConfig {
    pub version: u32,
    pub policy: Policy,
    /// Bucket width for the tie rule, in millionths of the cost range.
    pub bucket_micros: u32,
    /// Cost weights in per-mille; they sum to 1000.
    pub weights: [u32; 6],
    /// Normalization limits: a measurement at or above its limit maps to 1.0.
    pub max_queue: u32,
    pub rtt_limit_us: u32,
    pub service_limit_us: u32,
    pub io_limit_us: u32,
    pub lease_ms: u64,
    /// Number of travel-time scenarios the planner evaluates (the load knob).
    pub plan_effort: u32,
    /// An assignment older than this is reassigned even if its worker looks alive.
    pub work_timeout_ms: u64,
    /// Period of automatic fault injection; 0 disables it.
    pub fault_period_ms: u64,
    pub fault_max_ms: u64,
    /// How long completed request records are kept for duplicate detection.
    pub retain_ms: u64,
}

impl SharedConfig {
    /// Reject settings under which the cluster cannot assign work at all. Client- and
    /// operator-supplied values end up in the replicated log, so they are checked before use.
    pub fn validate(&self) -> Result<(), String> {
        if self.bucket_micros == 0 {
            return Err("bucket must be greater than 0".into());
        }
        if self.max_queue == 0 {
            return Err("max-queue must be at least 1".into());
        }
        if self.weights.iter().any(|w| *w > 1_000_000) || self.weights.iter().all(|w| *w == 0) {
            return Err("weights must not all be zero (and each at most 1000000)".into());
        }
        if self.rtt_limit_us == 0 || self.service_limit_us == 0 || self.io_limit_us == 0 {
            return Err("normalization limits must be greater than 0".into());
        }
        if self.lease_ms == 0 || self.work_timeout_ms < 100 || self.retain_ms < 1_000 {
            return Err("lease-ms must be > 0, work-timeout >= 100 ms, retain-ms >= 1000 ms".into());
        }
        if self.plan_effort == 0 || self.plan_effort > 100_000 {
            return Err("effort must be between 1 and 100000".into());
        }
        Ok(())
    }
}

impl Default for SharedConfig {
    fn default() -> Self {
        SharedConfig {
            version: 1,
            policy: Policy::Metric,
            bucket_micros: 50_000,
            // Service time first (design log D42, D63): with one slow peer 759 against 672 req/s and
            // p99 80 against 186 ms over 30 runs each; no difference on a healthy cluster.
            weights: [250, 100, 50, 500, 50, 50],
            max_queue: 16,
            rtt_limit_us: 20_000,
            service_limit_us: 200_000,
            io_limit_us: 20_000,
            lease_ms: 1_000,
            plan_effort: 300,
            work_timeout_ms: 5_000,
            fault_period_ms: 0,
            fault_max_ms: 20_000,
            retain_ms: 60_000,
        }
    }
}

// ---------------------------------------------------------------------------
// Worker selection
// ---------------------------------------------------------------------------

/// One peer's bid for one attempt at one request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BidEntry {
    pub node: NodeId,
    /// Cost in millionths; lower is better.
    pub cost: u32,
    /// Which local measurement sample produced the cost.
    pub sample_version: u64,
    /// Random tie-break value, fixed for the attempt.
    pub nonce: u64,
}

/// The evidence recorded with an assignment so every replica can re-check the winner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Selection {
    Metric {
        bids: Vec<BidEntry>,
        /// Eligible peers whose bid did not arrive before the deadline.
        missing: Vec<NodeId>,
        bucket_micros: u32,
        config_version: u32,
    },
    StaticId,
    Random,
}

// ---------------------------------------------------------------------------
// Replicated commands
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    /// Proposing node and its local sequence number; lets the proposer see its command apply.
    pub origin: NodeId,
    pub seq: u64,
    /// Proposer's wall clock. The state machine uses only this, never a local clock.
    pub ts_ms: u64,
    pub kind: CmdKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CmdKind {
    /// Changes nothing. Fills a gap in the shared log, and serves as the barrier for a status
    /// read: everything chosen before the read started is applied before it.
    Noop,
    /// AssignIfUnassigned: create attempt 1 unless the request already exists.
    Assign {
        request: RequestId,
        incident: IncidentSpec,
        worker: NodeId,
        selection: Selection,
    },
    /// ReassignIfCurrent: move the request to a new worker if `old_attempt` is still current.
    Reassign {
        request: RequestId,
        old_attempt: u32,
        worker: NodeId,
        selection: Selection,
    },
    /// CompleteIfCurrent: accept a plan if the attempt is current and resource versions match.
    Complete {
        request: RequestId,
        attempt: u32,
        plan: Plan,
    },
    /// ExpireIfVersion, batched: release each lease whose resource version still matches.
    ExpireLeases {
        items: Vec<(ResourceId, u64)>,
    },
    OfferResource {
        request: RequestId,
        spec: ResourceSpec,
    },
    MarkIneligible {
        node: NodeId,
    },
    MarkEligible {
        node: NodeId,
    },
    /// The peers' agreed choice of which node goes silent, and for how long.
    FaultInject {
        fault_id: u64,
        victim: NodeId,
        duration_ms: u64,
    },
    SetConfig(SharedConfig),
    /// Drop completed request records and expired items older than `before_ms`.
    Gc {
        before_ms: u64,
    },
    /// Directory mode (design log D82): accept a plan if the attempt is current. Every resource in it
    /// was claimed from its owner, which granted it, before this was proposed; `claimed[i]` names
    /// `plan.items[i]`. The log checks no resource and keeps no lease: the owners hold them.
    CompleteClaimed {
        request: RequestId,
        attempt: u32,
        plan: Plan,
        claimed: Vec<ResourceRef>,
    },
    /// Directory mode (design log D84-): a record, written in the background, that `worker` started
    /// planning `attempt`. Nobody waits for it, and it is never refused because of order: two for one
    /// attempt (a late bid) are both recorded.
    Started {
        request: RequestId,
        attempt: u32,
        worker: NodeId,
        incident: IncidentSpec,
    },
    /// Directory mode: the client took this plan. Proposed by the taken worker when the client's `Take`
    /// arrives (with `claimed`, as `CompleteClaimed` has it), or by another server that holds the
    /// outcome if it has not been applied after a while (with `claimed` empty).
    Taken {
        request: RequestId,
        attempt: u32,
        worker: NodeId,
        plan: Plan,
        claimed: Vec<ResourceRef>,
    },
    // Claims, conflicts and the Reconciling state (design log D131-D134). Added last.
    /// Open a contest on `item`, or add losers to the one with this `id`. Reported by the item's owner,
    /// or opened by the log itself for a task. `by` is the request that carried the report (its answer).
    MarkReconciling {
        item: Contested,
        id: ContestId,
        holder: Party,
        losers: Vec<Party>,
        by: RequestId,
    },
    /// Close the contest `id` on `item` (and any older one). A close may reach the log before its open;
    /// the open is then stale.
    ResolveReconciling {
        item: Contested,
        id: ContestId,
        how: Resolution,
        by: RequestId,
    },
    /// ClaimIfFree for a response task. `party.request` is the request that carried the claim. A claim
    /// made offline that was `acted` on, for a task someone else holds, opens a contest instead.
    ClaimTask {
        task: TaskRef,
        party: Party,
        acted: bool,
    },
    /// The holder gives the task up, or a loser withdraws from its contest.
    ReleaseTask {
        task: TaskRef,
        party: Party,
        by: RequestId,
    },
    /// Directory mode, presumed abort (design log D143, D150): `worker` gives up its plan for `attempt`
    /// because the client's `Take` did not arrive in time. AbortIfNotTaken: accepted only if no plan of
    /// the request has been taken. The first of `Taken` and `Aborted` for one plan wins; the worker
    /// releases its claims only once its `Aborted` is accepted, so a `Take` that wins the race still
    /// finds them held. An accepted abort leaves the request waiting for the client's retry.
    Aborted {
        request: RequestId,
        attempt: u32,
        worker: NodeId,
    },
}

/// Result of applying one command to the state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Ok,
    /// The command had already taken effect; the stored result stands.
    Duplicate,
    /// The attempt named by the command has been superseded.
    Stale,
    /// A resource version did not match; the worker must plan again.
    Conflict,
    Rejected,
}

// ---------------------------------------------------------------------------
// Network messages
// ---------------------------------------------------------------------------

/// Everything that travels on a TCP connection is one of these.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Frame {
    Peer {
        from: NodeId,
        msg: PeerMsg,
    },
    Client(ClientMsg),
    Reply(NodeReply),
    /// To and from a resource client's own listener: claims and their answers (design log D78).
    Claim(ClaimMsg),
    /// Between peers (clients), never through a server (Phase 2, design log D100).
    P2p(crate::peer::msg::P2pFrame),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PeerMsg {
    /// The shared log: per-slot Paxos, `Alive`, catch-up.
    Paxos(PaxosMsg),
    Bid(Bid),
    Ping {
        seq: u64,
        sent_us: u64,
    },
    Pong {
        seq: u64,
        sent_us: u64,
    },
    /// The directory between servers: a returning server asks a peer for its table.
    Dir(DirMsg),
    /// Directory mode: the answer to a bid for a request whose outcome this server already knows. The
    /// bidder treats it like the client's `Take`.
    AlreadyTaken {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
        plan: Plan,
    },
    /// Directory mode (design log D162): this server takes part in the attempt's round and bids nothing,
    /// so that nobody waits the bid window for it. `full`: its planner queue is at its limit, for a
    /// `critical` incident too if that is set.
    NoBid {
        request: RequestId,
        attempt: u32,
        exclude: Option<NodeId>,
        full: bool,
        critical: bool,
    },
}

/// BID(requestId, attempt, nodeId, cost, sampleVersion, nonce) from the survey,
/// plus a round number for retries that happen before any assignment commits.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Bid {
    pub request: RequestId,
    pub attempt: u32,
    pub round: u32,
    pub entry: BidEntry,
    /// Directory mode: the server this attempt leaves out (the previous worker), so that a server that
    /// has not suspected it yet can join the round. No log record names the previous worker any more.
    pub exclude: Option<NodeId>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ClientOp {
    SubmitIncident(IncidentSpec),
    OfferResource(ResourceSpec),
    /// Authoritative status of an earlier request.
    GetStatus(RequestId),
    /// Incidents that changed in the shared log after index `since`, for a client catching up after
    /// being offline (design log D142). `zones` empty means every zone. At most about `limit` come back;
    /// `OpResult::Changes::more` then says to ask again from its `upto`. Added last, so older encodings
    /// still read.
    ChangesSince {
        since: Index,
        zones: Vec<ZoneId>,
        limit: u32,
    },
    /// An owner's report about a contest on one of its items, for the shared log (design log D132).
    Reconcile(ContestReport),
    /// Claim a response task (design log D134). `acted`: a claim made offline that the claimer already
    /// acted on.
    ClaimTask {
        task: TaskRef,
        claimer: ClientId,
        acted: bool,
    },
    /// Give a task up, or withdraw from its contest. `claim` is the request the claim was made with.
    ReleaseTask {
        task: TaskRef,
        claimer: ClientId,
        claim: RequestId,
    },
}

/// One incident in a `ChangesSince` answer: its record, where it last changed in the log, and the plan
/// that was taken for it, if one was (the assignment of responders and resources).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentChange {
    pub incident: Incident,
    pub changed_at: Index,
    pub outcome: Option<IncidentOutcome>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentOutcome {
    pub worker: NodeId,
    pub attempt: u32,
    pub plan: Plan,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ClientMsg {
    Request {
        id: RequestId,
        op: ClientOp,
    },
    Admin(AdminReq),
    /// A client's own row (publish, heartbeat, leave) or a directory query.
    Dir(DirMsg),
    /// The client middleware took this plan for `request` (the first to arrive). Sent to every server
    /// before the plan is handed to the application, and again until each acknowledges.
    Take {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
        plan: Plan,
    },
    /// The answer to a plan that arrived after another was taken: it names the plan that was taken.
    NotTaken {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
        plan: Plan,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum NodeReply {
    Response {
        id: RequestId,
        node: NodeId,
        result: OpResult,
    },
    Admin(AdminResp),
    /// The answer to a directory query, from this server's copy.
    Dir(DirMsg),
    /// A server has the client's `Take` for this request.
    TakeAck {
        request: RequestId,
    },
    /// The plan the client took for this request was given up by the cloud (presumed abort, design log
    /// D150): its resources were released, and nothing records it as taken. The client asks again with
    /// the same request ID for a new plan. Can come after a `TakeAck` from a server that had not yet
    /// learnt of the abort.
    TakeRefused {
        request: RequestId,
        worker: NodeId,
        attempt: u32,
    },
    /// This server will not see to the request now: its planner queue is at its limit, and it knows of no
    /// server that bid for it (design log D162). Nothing is kept for the request; the client may ask again
    /// with the same request ID, not sooner than `retry_after_ms`. Another server may still send a plan.
    Busy {
        request: RequestId,
        node: NodeId,
        retry_after_ms: u32,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RequestState {
    Unknown,
    Assigned { worker: NodeId, attempt: u32 },
    Completed { worker: NodeId, attempt: u32 },
    /// Directory mode: the newest plan was given up (presumed abort, design log D150); the request waits
    /// for the client's retry.
    Aborted { worker: NodeId, attempt: u32 },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OpResult {
    Plan { plan: Plan, worker: NodeId, attempt: u32 },
    ResourceOffered { resource: ResourceId },
    Status(RequestState),
    /// The answer to `ChangesSince`, oldest change first. Ask again with `since = upto` to continue.
    /// `upto` is never lower than the `since` that was asked (design log D142).
    Changes { changes: Vec<IncidentChange>, upto: Index, more: bool },
    /// A `Reconcile` report is in the shared log.
    Recorded,
    /// The answer to `ClaimTask` or `ReleaseTask`, with who holds the task now.
    Task { outcome: TaskOutcome, holder: Option<Party> },
}

/// Control-plane requests. These are answered even while a node is "silent",
/// so that the demo can observe a node during its simulated failure.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AdminReq {
    Status,
    /// Status without the state fingerprint, which costs a full encoding of the state. For
    /// sampling a node during a run without disturbing what is being measured.
    Sample,
    /// Ignore all peer and client traffic for this long.
    Silence {
        duration_ms: u64,
    },
    /// Spin extra CPU threads to create artificial load.
    Burn {
        threads: u32,
        duration_ms: u64,
    },
    /// Add a fixed delay to every plan this node computes, making it a slow worker
    /// without taking CPU from other processes on the same machine.
    Slow {
        delay_ms: u64,
        duration_ms: u64,
    },
    /// Ask the cluster to agree on a victim now (`None` lets the peer asked pick one).
    Fault {
        victim: Option<NodeId>,
        duration_ms: Option<u64>,
    },
    SetConfig(SharedConfig),
    /// Make this node's links to its peers lossy for a while: each outgoing peer message is
    /// dropped with probability `drop_permille` / 1000, and otherwise sent twice with
    /// probability `dup_permille` / 1000.
    Chaos {
        drop_permille: u32,
        dup_permille: u32,
        duration_ms: u64,
    },
    /// Directory mode: this server's own records of confirmed requests, for `rm-ctl check`.
    Confirmed,
    /// Trace events after this position (`--trace-every`).
    Trace {
        after: u64,
    },
    /// The open contests and the incidents in `Reconciling`, from this server's state (D133).
    Reconciling,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AdminResp {
    Status(Box<NodeStatus>),
    Ok,
    Err(String),
    Confirmed(Vec<ConfirmedRow>),
    /// `enabled` is false if this node was started without `--trace-every`.
    Trace {
        enabled: bool,
        next: u64,
        events: Vec<TraceEvent>,
        /// This server's clock when it answered, in ms, so that a viewer can place `t_ms` in its own time.
        now_ms: u64,
        /// The newest position this trace has given out. Below the reader's position: the server restarted.
        newest: u64,
    },
    Reconciling(ReconcileView),
}

/// One step of one request on one server, for the live view (`node/trace.rs`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceEvent {
    pub seq: u64,
    pub t_ms: u64,
    pub request: RequestId,
    pub kind: TraceKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum TraceKind {
    /// The client's request reached this server. `retry`: this server had it already.
    RequestIn { retry: bool, incident: IncidentSpec },
    /// This server's own bid, and the six normalized measurements behind it.
    BidOut { attempt: u32, cost: u32, components: [u32; 6] },
    BidIn { attempt: u32, from: NodeId, cost: u32 },
    /// This server's decision from the bids it holds. `late`: a bid after the decision changed it.
    Decided { attempt: u32, winner: Option<NodeId>, bids: Vec<(NodeId, u32)>, late: bool, nonces: Vec<(NodeId, String)>, bucket: u32, exclude: Option<NodeId> },
    PlanStart { attempt: u32 },
    /// A resource's owner answered this server's claim.
    ClaimAnswer { attempt: u32, owner: u64, item: u32, granted: bool, reason: Option<String> },
    PlanSent { attempt: u32, plan: Plan },
    TakeIn { worker: NodeId, attempt: u32 },
    NotTakenIn { worker: NodeId, attempt: u32 },
    /// This server asked for a record in the shared log.
    LogProposed { what: String },
    /// A traced request's record reached this server's copy of the log, at this position.
    LogApplied { position: Index, origin: NodeId, what: String },
    /// How many records of each kind one slot of the log has held on this server, since the last
    /// such event for that slot. Not about one request.
    LogSlot { position: Index, started: u32, taken: u32, other: u32, kinds: Vec<(String, u32)> },
    /// This server began to suspect `peer` after `quiet_ms` without a message, and bid again, without
    /// it, `rebid` unfinished requests it believed `peer` had won.
    Suspect { peer: NodeId, quiet_ms: u64, rebid: u32 },
    /// This server dropped the request unread because it is still catching up; the other servers have it.
    Shed,
    /// This server heard from `peer` again, `after_ms` after it began to suspect it.
    Heard { peer: NodeId, after_ms: u64, wrong: bool },
    /// A shared-log (Paxos) message about one sampled slot, sent (`out`) to or received from `peer`.
    /// `round` and `by` are the ballot; `value` counts the records it carries, by kind.
    Paxos { out: bool, peer: NodeId, phase: String, slot: Index, round: u64, by: NodeId, value: Option<Vec<(String, u32)>> },
}

/// One request a server knows the outcome of: which plan the client took. `plan_hash` stands for the
/// plan itself, so that copies on different servers can be compared.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmedRow {
    pub request: RequestId,
    pub worker: NodeId,
    pub attempt: u32,
    pub plan_hash: u64,
}

/// Per-class message counters: `(messages, bytes)`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NetCounters {
    pub vote: (u64, u64),
    pub append: (u64, u64),
    pub snapshot: (u64, u64),
    pub bid: (u64, u64),
    pub forward: (u64, u64),
    pub ping: (u64, u64),
    pub client_in: (u64, u64),
    pub client_out: (u64, u64),
    /// Directory messages from clients (rows, heartbeats, leaves, queries), counted as received.
    pub dir_in: (u64, u64),
    /// Directory messages sent: query answers to clients, tables to and from peers.
    pub dir_out: (u64, u64),
    /// Claims and releases sent to resources.
    pub claim: (u64, u64),
    /// Every frame this server read, on any connection and whatever it is, counted before decoding:
    /// from clients, from the other servers, admin requests, frames skipped while silent, frames that
    /// do not decode, and claim answers (design log D104).
    pub wire_in: (u64, u64),
    /// Every frame this server wrote: to the other servers, to clients (replies, admin answers,
    /// directory pushes) and to resources (claims).
    pub wire_out: (u64, u64),
    /// Frames read that decoded as `Frame::P2p`. The servers never carry P2P (D100), so this stays 0.
    pub p2p_in: (u64, u64),
}

/// What a server's directory-mode worker did with claims (design log D82).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClaimCounters {
    /// Claim rounds started (one per plan that needs resources), and how they ended.
    pub rounds: u64,
    pub held: u64,
    pub failed: u64,
    /// Refused items, by reason.
    pub refused_held: u64,
    pub refused_superseded: u64,
    pub refused_unknown: u64,
    /// The `refused_held` split by when the holder got the item: before this node read its copy of the
    /// directory (the copy was stale: it still showed the item free), or after (two claimers at once).
    pub refused_stale: u64,
    pub refused_contest: u64,
    /// Refused because the item is in a contest (`Reconciling`, design log D131).
    pub refused_reconciling: u64,
    /// Rounds that held every item with less than the margin left: released, and planned again.
    pub too_late: u64,
    /// Plans the log accepted after this server's count of the lease had run out.
    pub late_acceptances: u64,
    /// Plans the log did not accept (stale, rejected, or another attempt's plan was accepted).
    pub not_accepted: u64,
    /// Plans made again after a failed or too-late round, and requests given up on (escalated).
    pub replans: u64,
    pub escalations: u64,
    /// Release messages sent.
    pub releases: u64,
    /// Time from starting a round to holding every item, summed over `held` rounds.
    pub claim_us: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NodeStatus {
    pub id: NodeId,
    /// Every slot up to here is chosen and known to this node.
    pub chosen_upto: Index,
    /// Every slot up to here is applied.
    pub applied: Index,
    /// Highest slot seen in any message.
    pub max_slot_seen: Index,
    /// Slots at or below this were compacted into the snapshot.
    pub base_index: Index,
    pub silent: bool,
    /// Locally caught up and allowed to bid.
    pub ready: bool,
    pub eligible: Vec<NodeId>,
    pub queue_len: u32,
    /// Fingerprint of the replicated state at `applied`.
    pub state_hash: u64,
    pub config: Option<SharedConfig>,
    /// Latest cost sample: total and the six normalized components.
    pub cost: u32,
    pub components: [u32; 6],
    pub sent: NetCounters,
    /// Shared log: own proposals started (phase 1, retries included), own proposals whose slot
    /// went to another value (collisions), rejections received, gaps filled.
    pub proposals: u64,
    pub slots_lost: u64,
    pub paxos_rejects: u64,
    /// Times a phase was sent again to the servers that had not answered it in time (design log D168).
    pub paxos_resends: u64,
    pub gap_fills: u64,
    /// Slots and snapshots received through catch-up.
    pub catchup_slots: u64,
    pub catchup_snapshots: u64,
    /// The disk was lost; this node does not vote yet.
    pub amnesic: bool,
    pub jobs_done: u64,
    pub jobs_stale: u64,
    pub jobs_conflict: u64,
    pub bid_rounds: u64,
    pub bid_retries: u64,
    pub recoveries: u64,
    pub last_recovery_ms: u64,
    /// Slots applied between rejoining and being caught up, for the latest recovery.
    pub last_recovery_entries: u64,
    /// Client requests and bids dropped while this node was catching up.
    pub shed: u64,
    pub fsync_us: u64,
    /// Log syncs that took 100 ms or longer.
    pub slow_fsyncs: u64,
    // Counters taken from the replicated state (identical on caught-up peers).
    pub incidents: u64,
    pub resources: u64,
    pub requests_open: u64,
    pub assigned_by_node: Vec<(NodeId, u64)>,
    pub completed_by_node: Vec<(NodeId, u64)>,
    pub reassignments: u64,
    pub conflicts: u64,
    pub stale_completions: u64,
    pub rejected: u64,
    pub log_bytes: u64,
    /// Bid age: time from making a winning bid to starting the work, summed over `bid_age_n` jobs.
    pub bid_age_us: u64,
    pub bid_age_n: u64,
    /// Request records held for duplicate detection (open and completed).
    pub requests_kept: u64,
    /// CPU time this process has used, in hundredths of a second, and its resident memory.
    /// Both are 0 where they cannot be read (memory: anywhere but Linux).
    pub cpu_centis: u64,
    pub rss_kb: u64,
    /// Peer messages dropped and duplicated on purpose (`AdminReq::Chaos`).
    pub chaos_dropped: u64,
    pub chaos_duplicated: u64,
    /// The directory copy (design log D77): live rows, the fingerprint of their keys, and whether
    /// one heartbeat period has passed since the copy started or took in a peer's table.
    pub dir_rows: u64,
    pub dir_hash: u64,
    pub dir_settled: bool,
    pub dir: DirStats,
    /// Where this node plans from: "cloud" (resources in the log) or "directory".
    pub resource_source: String,
    pub claims: ClaimCounters,
    // Directory mode without the log in the request path (design log D84-).
    /// Bids for an attempt that arrived after this server had decided it, and the plans they stopped.
    pub late_bids: u64,
    pub late_bid_stops: u64,
    /// Bids answered with `AlreadyTaken`.
    pub already_taken_replies: u64,
    /// Requests bid again because their worker was suspected, and suspicions that proved wrong (the
    /// peer was heard from again within 2 s).
    pub rebids_after_suspicion: u64,
    pub wrong_suspicions: u64,
    /// Plans stopped while the planner was running them.
    pub jobs_cancelled: u64,
    /// `Taken` records that named a different plan than the one already recorded (should stay 0).
    pub accept_conflicts: u64,
    /// `Take` and `NotTaken` messages received from clients.
    pub takes: u64,
    pub not_taken_in: u64,
    /// Requests this server knows the outcome of (its own records).
    pub confirmed: u64,
    /// This node's commands waiting for the log, and how long the oldest has waited.
    pub log_backlog: u64,
    pub log_lag_ms: u64,
    /// Peers this server suspects now, and the servers it counts as candidates.
    pub suspected: Vec<NodeId>,
    pub working: Vec<NodeId>,
    /// "background" or "off" (`rm-node --record`).
    pub record: String,
    /// Client subscriptions held by this server, and the `Subscribed` and `Notify` messages it has
    /// pushed to them (design log D140).
    pub dir_subscribers: u64,
    pub dir_lists_sent: u64,
    pub dir_notifies_sent: u64,
    /// `ChangesSince` reads answered (design log D142).
    pub changes_answered: u64,
    /// Contests open in this server's state, and incidents in `Reconciling` (design log D133).
    pub reconciling_open: u64,
    pub reconciling_incidents: u64,
    /// Presumed abort (design log D150): plans this server gave up because no `Take` came within
    /// `take_timeout_ms`; those the log accepted (claims released) and those a `Take` won in the log;
    /// `Take`s answered with `TakeRefused`; client retries that started a new attempt after an abort;
    /// and the time from sending a plan to releasing it, summed over the released ones.
    pub presumed_aborts: u64,
    pub aborts_released: u64,
    pub aborts_overruled: u64,
    pub takes_refused: u64,
    pub retries_after_abort: u64,
    pub abort_release_ms: u64,
    /// Aborts that were due but waited, because the plan's `Take` (or another answer) had arrived and
    /// was still queued behind the load (design log D157).
    pub aborts_deferred: u64,
    /// Overload (design log D162): `NoBid`s sent to the peers, requests answered with `Busy`, and those
    /// of them answered without a round (every server's queue was known to be full, or the request had
    /// waited too long in this server's event queue).
    pub no_bids: u64,
    pub busy_replies: u64,
    pub busy_at_once: u64,
    /// Messages ignored because they name a server that is not part of the cluster, or a bid that is not
    /// its sender's own (design log D166).
    pub strangers: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_configuration_is_valid_and_broken_ones_are_named() {
        assert!(SharedConfig::default().validate().is_ok());
        let broken: [(&str, fn(&mut SharedConfig)); 6] = [
            ("bucket", |c| c.bucket_micros = 0),
            ("max-queue", |c| c.max_queue = 0),
            ("weights", |c| c.weights = [0; 6]),
            ("limits", |c| c.service_limit_us = 0),
            ("lease", |c| c.lease_ms = 0),
            ("effort", |c| c.plan_effort = 0),
        ];
        for (word, change) in broken {
            let mut c = SharedConfig::default();
            change(&mut c);
            let err = c.validate().expect_err(word);
            assert!(err.contains(word), "the message for {word} should name it: {err}");
        }
    }
}
