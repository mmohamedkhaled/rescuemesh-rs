//! The shared log: every slot of the log is decided by its own single-decree Paxos instance
//! among the three peers, and any peer may propose. There is no coordinator.

pub mod storage;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::types::{CmdKind, Command, Index, NodeId};
use crate::util::SplitMix64;
use storage::{Record, Storage};

/// Gap fills running at once, at most.
const MAX_GAP_FILLS: usize = 16;
/// A lag behind a peer is worth a catch-up request once it lasts this long, or at once if it is
/// this many slots.
const CATCHUP_LAG_MS: u64 = 100;
const CATCHUP_URGENT: u64 = 64;
/// Catch-up batches a peer may be sent beyond what it has acknowledged (D31).
const MAX_INFLIGHT_BATCHES: usize = 2;
const SNAPSHOT_RESEND_MS: u64 = 2_000;
/// How often the time a phase is given doubles, at most (200 ms to 1.6 s), and the wait after a rejection
/// (design log D168).
const PHASE_DOUBLINGS: u32 = 3;
const BACKOFF_DOUBLINGS: u32 = 5;
/// How far a proposer that has lost its last slots raises its ballots, and the longest it lets the others
/// go first after a loss (design log D170).
const LOSS_ROUNDS: u32 = 16;
const LOSS_PAUSE_MS: u64 = 200;
/// Rounds are reserved on the disk this many at a time (design log D171).
const ROUND_BLOCK: u64 = 65_536;
/// A peer heard after this long is sent what it has not answered at once.
const PEER_BACK_MS: u64 = 500;

/// What this node is sending to one peer that is catching up.
#[derive(Default)]
struct Serve {
    /// Next slot to send.
    next: Slot,
    /// Last slot of each batch sent and not yet acknowledged.
    unacked: VecDeque<Slot>,
    last_from: Slot,
    last_send: u64,
    snap_sent: u64,
}

/// A position in the log.
pub type Slot = Index;
/// What one slot holds: a batch of one or more commands, applied in order.
pub type Value = Vec<Command>;

/// A proposal number. Compared by round, then node, so no two peers ever use the same ballot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Ballot {
    pub round: u64,
    pub node: NodeId,
}

/// `Alive.ready`: the sender can take work (`set_can_work`). Directory mode counts a peer as a candidate
/// only once it says so (design log D88, D160).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PaxosMsg {
    Prepare { slot: Slot, ballot: Ballot },
    Promise { slot: Slot, ballot: Ballot, accepted: Option<(Ballot, Value)> },
    Accept { slot: Slot, ballot: Ballot, value: Value },
    Accepted { slot: Slot, ballot: Ballot },
    Reject { slot: Slot, ballot: Ballot, highest: Ballot },
    Chosen { slot: Slot, ballot: Ballot, value: Option<Value> },
    Compacted { slot: Slot, snapshot: Slot },
    Alive { chosen_upto: Slot, applied: Slot, max_slot: Slot, max_round: u64, ready: bool },
    CatchUp { from: Slot },
    Slots { first: Slot, values: Vec<Value> },
    Snapshot { index: Slot, data: Vec<u8> },
}

/// One command of an applied slot. `index` is the slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub index: Index,
    pub cmd: Command,
}

/// Something the application must apply, in order.
#[derive(Clone, Debug)]
pub enum Apply {
    Entry(Entry),
    /// Replace the whole state machine with this snapshot.
    Snapshot(Index, Arc<Vec<u8>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaxosEvent {
    GapFill { slot: Slot },
    SnapshotInstalled { index: Index },
    Amnesic,
    VotingResumed { min_round: u64 },
}

#[derive(Default)]
pub struct Out {
    pub msgs: Vec<(NodeId, PaxosMsg)>,
    pub applies: Vec<Apply>,
    pub events: Vec<PaxosEvent>,
}

#[derive(Clone, Debug)]
pub struct PaxosConfig {
    pub id: NodeId,
    /// The other members of the (fixed) group.
    pub peers: Vec<NodeId>,
    /// Most commands in one proposal.
    pub max_batch: usize,
    /// Own proposals in flight at once (gap fills not counted).
    pub max_inflight: usize,
    /// A phase without a majority of answers is sent again after this long, then twice that and so on.
    pub phase_timeout_ms: u64,
    /// Random wait before retrying a slot after a rejection; it doubles with each further one.
    pub backoff_ms: (u64, u64),
    /// A gap is filled after this long, plus 50 ms per node ID.
    pub gap_ms: u64,
    pub alive_ms: u64,
    pub catchup_retry_ms: u64,
    /// Chosen slots kept behind a snapshot for peers that are only slightly behind.
    pub keep_tail: u64,
    /// After a lost disk: wait this long, once caught up from both peers, before voting.
    pub amnesia_wait_ms: u64,
}

impl PaxosConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        PaxosConfig {
            id,
            peers,
            max_batch: 512,
            max_inflight: 1,
            phase_timeout_ms: 200,
            backoff_ms: (5, 50),
            gap_ms: 150,
            alive_ms: 50,
            catchup_retry_ms: 200,
            keep_tail: 2_000,
            amnesia_wait_ms: 2_000,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PaxosCounters {
    /// Own proposals started (phase 1), retries included.
    pub proposals: u64,
    /// Times a phase was sent again, to the peers that had not answered it in time.
    pub resends: u64,
    /// Own proposals whose slot went to another value (collisions).
    pub slots_lost: u64,
    pub rejects: u64,
    pub gap_fills: u64,
    pub catchup_slots: u64,
    pub catchup_snapshots: u64,
}

/// What this node, as an acceptor, has promised and accepted for one slot.
#[derive(Clone, Debug, Default)]
struct Acceptor {
    promised: Ballot,
    accepted: Option<(Ballot, Value)>,
}

/// Whether this node's acceptor may answer `Prepare` and `Accept`.
enum Voting {
    Yes,
    /// Started with an empty disk and has heard from nobody: a new cluster, or a lost disk.
    Fresh,
    /// The disk was lost while the cluster had history. `first`: each peer's `chosen_upto` as
    /// first heard; `ready_at`: when voting resumes, once caught up from both.
    Amnesic {
        first: BTreeMap<NodeId, Slot>,
        ready_at: Option<u64>,
    },
}

enum Phase {
    Prepare,
    /// Phase 2 with this value.
    Accept(Value),
    /// Waiting until this time to retry phase 1 with a higher ballot.
    Wait(u64),
}

/// One proposal this node is running for one slot.
struct Proposal {
    ballot: Ballot,
    /// This node's batch (empty once it gave way to an accepted value; `[Noop]` for a gap fill).
    own: Value,
    gap: bool,
    phase: Phase,
    promises: BTreeMap<NodeId, Option<(Ballot, Value)>>,
    accepted_by: BTreeSet<NodeId>,
    /// When this phase was first sent, when it is sent again, and how often it has been.
    since: u64,
    deadline: u64,
    resends: u32,
    /// Rejections of this slot's ballots so far.
    rejects: u32,
}

pub struct Paxos {
    cfg: PaxosConfig,
    storage: Box<dyn Storage>,
    now: u64,

    // Acceptor.
    acceptors: BTreeMap<Slot, Acceptor>,
    /// Ballots whose round is below this are refused (set after a lost disk).
    min_round: u64,
    voting: Voting,
    /// Readiness: `rejoin` was called, and the first `chosen_upto` heard from a peer since.
    rejoined: bool,
    bookmark: Option<Slot>,

    // Learner.
    /// Chosen values for slots above `base`.
    chosen: BTreeMap<Slot, Value>,
    base: Slot,
    snap_index: Slot,
    snapshot: Option<Arc<Vec<u8>>>,
    /// Every slot up to here is chosen (and known here).
    chosen_upto: Slot,
    applied: Slot,
    /// Highest slot and round seen in any message or record.
    max_slot: Slot,
    max_round: u64,

    // Durability: an acknowledgement that depends on write number `n` waits until `durable >= n`.
    writes: u64,
    durable: u64,
    unsynced: bool,
    next_ticket: u64,
    /// Sync requests in flight: `(ticket, writes covered)`.
    pending_syncs: VecDeque<(u64, u64)>,
    held: Vec<(u64, NodeId, PaxosMsg)>,
    /// Messages this node sends to itself, handled before any public call returns.
    loopback: VecDeque<PaxosMsg>,
    last_sync_us: u64,

    // Proposer.
    /// Own commands waiting for a slot.
    queue: VecDeque<Command>,
    /// `(origin, seq)` of every own command that is queued or in flight.
    keys: HashSet<(NodeId, u64)>,
    inflight: BTreeMap<Slot, Proposal>,
    last_proposed: Slot,
    /// The highest round this node may propose with: a durable `Record::Rounds` covers it. The next block, and
    /// the write that must be durable first (design log D171).
    reserved: u64,
    reserving: Option<(u64, u64)>,
    /// How often the time a new phase is given is doubled: what the recent ones needed (design log D168).
    patience: u32,
    /// How long a phase takes until a majority has answered (smoothed), the slots this node has lost since it
    /// last won one, and until when it lets the others go first (design log D170).
    phase_took: u64,
    losses: u32,
    paused_until: u64,
    active: bool,
    can_work: bool,
    rng: SplitMix64,
    /// When each slot was first seen as a gap.
    gap_since: BTreeMap<Slot, u64>,

    // Liveness and catch-up.
    next_alive: u64,
    /// When each peer was last heard.
    heard: BTreeMap<NodeId, u64>,
    /// Latest `chosen_upto` reported by each peer.
    peer_upto: BTreeMap<NodeId, Slot>,
    /// A peer that is ahead: `(peer, its chosen_upto, since when)`.
    behind: Option<(NodeId, Slot, u64)>,
    /// Latest catch-up request: `(peer, from, when)`.
    catchup_req: Option<(NodeId, Slot, u64)>,
    serving: BTreeMap<NodeId, Serve>,

    counters: PaxosCounters,
    /// Every slot this node learned, in order (for the safety checks of the tests).
    #[cfg(test)]
    pub learned: Vec<(Slot, Value)>,
}

impl Paxos {
    /// Load persistent state. Returns the snapshot the application must restore first, if any.
    pub fn new(cfg: PaxosConfig, mut storage: Box<dyn Storage>, now: u64, seed: u64) -> (Self, Option<(Index, Arc<Vec<u8>>)>) {
        let cfg_id = cfg.id;
        let p = storage.load().expect("paxos storage loads");
        let (snap_index, snapshot) = match p.snapshot {
            Some((i, d)) => (i, Some(Arc::new(d))),
            None => (0, None),
        };
        let restore = snapshot.clone().map(|d| (snap_index, d));
        // Reserved rounds say nothing about promises: a disk with nothing else is as good as empty.
        let empty_disk = snapshot.is_none() && p.records.iter().all(|r| matches!(r, Record::Rounds { .. }));
        let mut node = Paxos {
            cfg,
            storage,
            now,
            acceptors: BTreeMap::new(),
            min_round: 0,
            voting: if empty_disk { Voting::Fresh } else { Voting::Yes },
            rejoined: false,
            bookmark: None,
            chosen: BTreeMap::new(),
            base: p.base,
            snap_index,
            snapshot,
            chosen_upto: snap_index,
            applied: snap_index,
            max_slot: snap_index,
            max_round: 0,
            writes: 0,
            durable: 0,
            unsynced: false,
            next_ticket: 0,
            pending_syncs: VecDeque::new(),
            held: Vec::new(),
            loopback: VecDeque::new(),
            last_sync_us: 0,
            queue: VecDeque::new(),
            keys: HashSet::new(),
            inflight: BTreeMap::new(),
            last_proposed: 0,
            reserved: 0,
            reserving: None,
            patience: 0,
            phase_took: 0,
            losses: 0,
            paused_until: 0,
            active: true,
            can_work: true,
            rng: SplitMix64::new(seed ^ ((cfg_id as u64) << 56)),
            gap_since: BTreeMap::new(),
            next_alive: 0,
            heard: BTreeMap::new(),
            peer_upto: BTreeMap::new(),
            behind: None,
            catchup_req: None,
            serving: BTreeMap::new(),
            counters: PaxosCounters::default(),
            #[cfg(test)]
            learned: Vec::new(),
        };
        for r in p.records {
            match r {
                Record::Promise { slot, ballot } => {
                    node.see(slot, ballot.round);
                    let a = node.acceptors.entry(slot).or_default();
                    a.promised = a.promised.max(ballot);
                }
                Record::Accept { slot, ballot, value } => {
                    node.see(slot, ballot.round);
                    let a = node.acceptors.entry(slot).or_default();
                    a.promised = a.promised.max(ballot);
                    if a.accepted.as_ref().map_or(true, |(old, _)| ballot >= *old) {
                        a.accepted = Some((ballot, value));
                    }
                }
                Record::Chosen { slot, value } => {
                    node.see(slot, 0);
                    if slot > node.base {
                        node.chosen.insert(slot, value);
                    }
                }
                Record::Floor { round } => {
                    node.min_round = node.min_round.max(round);
                    node.max_round = node.max_round.max(round);
                    node.voting = Voting::Yes;
                }
                // Any round up to there may have been used, also one that nothing on this disk shows.
                Record::Rounds { upto } => node.max_round = node.max_round.max(upto),
                Record::Forgot => node.voting = Voting::Amnesic { first: BTreeMap::new(), ready_at: None },
            }
        }
        let chosen = &node.chosen;
        node.acceptors.retain(|s, _| *s > snap_index && !chosen.contains_key(s));
        node.advance_chosen_upto();
        (node, restore)
    }

    // ----- accessors -----

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }
    pub fn applied_index(&self) -> Index {
        self.applied
    }
    pub fn chosen_upto(&self) -> Slot {
        self.chosen_upto
    }
    pub fn max_slot_seen(&self) -> Slot {
        self.max_slot
    }
    /// The highest slot known here to be chosen.
    pub fn last_chosen(&self) -> Slot {
        self.chosen.keys().next_back().copied().unwrap_or(0).max(self.snap_index)
    }
    pub fn base_index(&self) -> Slot {
        self.base
    }
    pub fn snapshot_index(&self) -> Slot {
        self.snap_index
    }
    pub fn last_sync_us(&self) -> u64 {
        self.last_sync_us
    }
    pub fn log_bytes(&self) -> u64 {
        self.storage.log_bytes()
    }
    pub fn counters(&self) -> &PaxosCounters {
        &self.counters
    }

    fn majority(&self) -> usize {
        (self.cfg.peers.len() + 1) / 2 + 1
    }

    /// Note a slot and round mentioned by any message or record.
    fn see(&mut self, slot: Slot, round: u64) {
        self.max_slot = self.max_slot.max(slot);
        self.max_round = self.max_round.max(round);
    }

    fn advance_chosen_upto(&mut self) {
        while self.chosen.contains_key(&(self.chosen_upto + 1)) {
            self.chosen_upto += 1;
        }
    }

    // ----- sending and durability -----

    fn send(&mut self, to: NodeId, msg: PaxosMsg, out: &mut Out) {
        if to == self.cfg.id {
            self.loopback.push_back(msg);
        } else {
            out.msgs.push((to, msg));
        }
    }

    /// Record a write; it is durable after the next sync completes.
    fn write(&mut self, rec: Record) {
        self.storage.append(&rec);
        self.writes += 1;
        self.unsynced = true;
    }

    /// Send an acknowledgement that claims the latest write is stored, once it is on disk.
    fn reply_durable(&mut self, to: NodeId, msg: PaxosMsg, out: &mut Out) {
        if self.writes <= self.durable {
            self.send(to, msg, out);
        } else {
            self.held.push((self.writes, to, msg));
        }
    }

    fn release_held(&mut self, out: &mut Out) {
        if self.held.is_empty() {
            return;
        }
        let durable = self.durable;
        let (ready, wait): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held).into_iter().partition(|h| h.0 <= durable);
        self.held = wait;
        for (_, to, msg) in ready {
            self.send(to, msg, out);
        }
    }

    fn drain_loopback(&mut self, out: &mut Out) {
        while let Some(msg) = self.loopback.pop_front() {
            let id = self.cfg.id;
            self.handle_inner(id, msg, out);
        }
    }

    /// Make the writes so far durable, or ask the storage to and return at once. Also handles
    /// this node's messages to itself.
    pub fn flush(&mut self, out: &mut Out) {
        self.apply_chosen(out);
        self.start_proposals(out);
        for _ in 0..16 {
            self.drain_loopback(out);
            if self.unsynced {
                self.unsynced = false;
                self.next_ticket += 1;
                if self.storage.sync_async(self.next_ticket) {
                    self.pending_syncs.push_back((self.next_ticket, self.writes));
                } else {
                    self.last_sync_us = self.storage.sync();
                    self.durable = self.writes;
                }
            }
            if self.reserving.is_some() {
                self.start_proposals(out);
            }
            self.release_held(out);
            if self.loopback.is_empty() && !self.unsynced {
                break;
            }
        }
    }

    /// The storage finished the sync request `ticket` (asynchronous storage only).
    pub fn on_synced(&mut self, ticket: u64, micros: u64, out: &mut Out) {
        if micros > 0 {
            self.last_sync_us = micros;
        }
        while let Some(&(t, writes)) = self.pending_syncs.front() {
            if t > ticket {
                break;
            }
            self.pending_syncs.pop_front();
            self.durable = self.durable.max(writes);
        }
        self.release_held(out);
        self.drain_loopback(out);
    }

    // ----- readiness -----

    /// This node returns from a silence or a restart: it is not caught up until it has applied
    /// what the first peer it hears from had chosen.
    pub fn rejoin(&mut self) {
        self.rejoined = true;
        self.bookmark = None;
    }

    /// Caught up since the last `rejoin`: a peer was heard, and everything it had chosen then is
    /// applied here. That peer and this node are a majority.
    pub fn caught_up(&self) -> bool {
        if self.cfg.peers.is_empty() {
            return true;
        }
        self.bookmark.map_or(false, |b| self.applied >= b)
    }

    /// The disk was lost: this node does not vote yet.
    pub fn amnesic(&self) -> bool {
        matches!(self.voting, Voting::Amnesic { .. })
    }

    /// A node that started with an empty disk learns from its first `Alive` whether the cluster is
    /// new (vote at once) or whether it lost its disk: a peer has chosen slots.
    fn note_alive_for_voting(&mut self, from: NodeId, chosen_upto: Slot, out: &mut Out) {
        if matches!(self.voting, Voting::Fresh) {
            if chosen_upto == 0 {
                self.voting = Voting::Yes;
            } else {
                self.forgot(out);
            }
        }
        if let Voting::Amnesic { first, .. } = &mut self.voting {
            first.entry(from).or_insert(chosen_upto);
        }
    }

    /// The disk was lost. A restart must not hide it: what is learned from now on is on the disk, so it would not
    /// look empty the next time.
    fn forgot(&mut self, out: &mut Out) {
        self.voting = Voting::Amnesic { first: BTreeMap::new(), ready_at: None };
        self.write(Record::Forgot);
        out.events.push(PaxosEvent::Amnesic);
    }

    /// After a lost disk: vote again once caught up from both peers and `amnesia_wait_ms` later,
    /// refusing every ballot from before (rounds up to the highest seen).
    fn check_amnesia(&mut self, out: &mut Out) {
        let peers = self.cfg.peers.len();
        let (applied, now, wait) = (self.applied, self.now, self.cfg.amnesia_wait_ms);
        let Voting::Amnesic { first, ready_at } = &mut self.voting else { return };
        match *ready_at {
            None => {
                if first.len() == peers && first.values().all(|c| applied >= *c) {
                    *ready_at = Some(now + wait);
                }
            }
            Some(at) if now >= at => {
                self.min_round = self.max_round + 1;
                self.max_round = self.min_round;
                self.write(Record::Floor { round: self.min_round });
                self.voting = Voting::Yes;
                out.events.push(PaxosEvent::VotingResumed { min_round: self.min_round });
            }
            Some(_) => {}
        }
    }

    // ----- proposing -----

    /// A ballot must never carry two values. A proposer asks the others before its own disk has the ballot (that
    /// would cost a sync per slot), so after a power loss it may not remember one that they promised and accepted.
    /// So it uses no round above a bound that is on its disk, and starts above that bound after a restart (D171).
    fn round_is_reserved(&mut self, round: u64) -> bool {
        let bound = self.reserving.map_or(self.reserved, |(upto, _)| upto);
        if round + ROUND_BLOCK / 2 > bound {
            let upto = round.saturating_add(ROUND_BLOCK);
            self.write(Record::Rounds { upto });
            self.reserving = Some((upto, self.writes));
        }
        if let Some((upto, _)) = self.reserving.filter(|(_, write)| *write <= self.durable) {
            self.reserved = upto;
            self.reserving = None;
        }
        round <= self.reserved
    }

    /// The round of this node's next ballot.
    fn next_round(&self, gap: bool) -> u64 {
        // Equal rounds are decided by the node ID, so a node that has lost its last slots bids higher.
        self.max_round + 1 + if gap { 0 } else { self.losses.min(LOSS_ROUNDS) as u64 }
    }

    /// Queue a command for the log. Returns false if it is already queued or in flight.
    pub fn propose(&mut self, cmd: Command) -> bool {
        if !self.keys.insert((cmd.origin, cmd.seq)) {
            return false;
        }
        self.queue.push_back(cmd);
        true
    }

    /// Commands waiting for a proposal of their own.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// The proposer's timestamp of the oldest command still waiting for a proposal of its own.
    pub fn oldest_queued_ts(&self) -> Option<u64> {
        self.queue.iter().map(|c| c.ts_ms).min()
    }

    /// An inactive node (not caught up, or silent) votes and learns but starts no proposals of
    /// its own and fills no gaps. Proposals already in flight continue.
    pub fn set_active(&mut self, active: bool) {
        self.active = active;
    }

    #[cfg(test)]
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// What `Alive` says to the peers: whether this node can take work. A node that is active but cannot
    /// work yet (its directory copy is still filling) takes part in the log and is no candidate: a peer that
    /// counted it would wait the whole bid window for a bid that does not come (design log D160).
    pub fn set_can_work(&mut self, can_work: bool) {
        self.can_work = can_work;
    }

    fn broadcast(&mut self, msg: PaxosMsg, out: &mut Out) {
        for i in 0..self.cfg.peers.len() {
            let p = self.cfg.peers[i];
            self.send(p, msg.clone(), out);
        }
        let id = self.cfg.id;
        self.send(id, msg, out);
    }

    fn own_inflight(&self) -> usize {
        self.inflight.values().filter(|p| !p.gap).count()
    }

    /// Start proposals for queued commands, one slot per proposal, up to the limit.
    fn start_proposals(&mut self, out: &mut Out) {
        while self.active && self.now >= self.paused_until && !self.queue.is_empty() && self.own_inflight() < self.cfg.max_inflight {
            if !self.round_is_reserved(self.next_round(false)) {
                break;
            }
            let mut slot = 1 + self.max_slot.max(self.last_proposed).max(self.chosen_upto).max(self.snap_index);
            while self.inflight.contains_key(&slot) || self.chosen.contains_key(&slot) {
                slot += 1;
            }
            self.last_proposed = slot;
            let n = self.queue.len().min(self.cfg.max_batch);
            let own: Value = self.queue.drain(..n).collect();
            self.begin(slot, own, false, out);
        }
    }

    /// Phase 1 for `slot` with a ballot above every round seen.
    fn begin(&mut self, slot: Slot, own: Value, gap: bool, out: &mut Out) {
        let ballot = Ballot { round: self.next_round(gap), node: self.cfg.id };
        self.max_round = ballot.round;
        self.max_slot = self.max_slot.max(slot);
        self.counters.proposals += 1;
        let deadline = self.now + self.phase_ms(0);
        let p = Proposal { ballot, own, gap, phase: Phase::Prepare, promises: BTreeMap::new(), accepted_by: BTreeSet::new(), since: self.now, deadline, resends: 0, rejects: 0 };
        self.inflight.insert(slot, p);
        self.broadcast(PaxosMsg::Prepare { slot, ballot }, out);
    }

    /// Phase 1 again, with a higher ballot.
    fn retry(&mut self, slot: Slot, out: &mut Out) {
        if !self.round_is_reserved(self.next_round(true)) {
            return; // It waits (`Phase::Wait`) and is tried again at the next tick.
        }
        let ballot = Ballot { round: self.next_round(true), node: self.cfg.id };
        self.max_round = ballot.round;
        self.counters.proposals += 1;
        let (now, deadline) = (self.now, self.now + self.phase_ms(0));
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        (p.since, p.resends) = (now, 0);
        p.ballot = ballot;
        p.phase = Phase::Prepare;
        p.promises.clear();
        p.accepted_by.clear();
        p.deadline = deadline;
        self.broadcast(PaxosMsg::Prepare { slot, ballot }, out);
    }

    /// Give up the current ballot for `slot`, which lost to a higher one, and try again after a random
    /// pause, longer each time: the other proposer needs a round trip or two to finish.
    fn back_off(&mut self, slot: Slot) {
        let (lo, hi) = self.cfg.backoff_ms;
        let wait = self.rng.range(lo, hi.max(lo + 1));
        if let Some(p) = self.inflight.get_mut(&slot) {
            let wait = wait << p.rejects.min(BACKOFF_DOUBLINGS);
            p.rejects += 1;
            p.phase = Phase::Wait(self.now + wait);
        }
    }

    /// The time a phase is given before it is sent again for the `resends + 1`st time.
    fn phase_ms(&self, resends: u32) -> u64 {
        self.cfg.phase_timeout_ms << (self.patience + resends).min(PHASE_DOUBLINGS)
    }

    /// The current phase of `slot` has not been answered by a majority in time. Nothing says that the
    /// ballot lost (a rejection would), so it is kept, and the same message is sent again to the peers that
    /// have not answered: an answer to the earlier one still counts. A higher ballot here would throw those
    /// answers away, and with a round trip longer than the timeout nothing would ever be chosen (D168).
    fn resend(&mut self, slot: Slot, out: &mut Out) {
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        let (msg, answered): (_, BTreeSet<NodeId>) = match &p.phase {
            Phase::Prepare => (PaxosMsg::Prepare { slot, ballot: p.ballot }, p.promises.keys().copied().collect()),
            Phase::Accept(value) => (PaxosMsg::Accept { slot, ballot: p.ballot, value: value.clone() }, p.accepted_by.clone()),
            Phase::Wait(_) => return,
        };
        p.resends += 1;
        let resends = p.resends;
        self.counters.resends += 1;
        let deadline = self.now + self.phase_ms(resends);
        self.inflight.get_mut(&slot).unwrap().deadline = deadline;
        // This node's own acceptor is asked again too: it may not have been voting yet (`Voting`).
        let me = self.cfg.id;
        for i in 0..self.cfg.peers.len() {
            let peer = self.cfg.peers[i];
            if !answered.contains(&peer) {
                self.send(peer, msg.clone(), out);
            }
        }
        if !answered.contains(&me) {
            self.send(me, msg, out);
        }
    }

    /// A phase has its majority after `resends` further sends: the next one is given the time this one
    /// needed, and less again once a phase is answered well within the next shorter time.
    fn answered(&mut self, since: u64, resends: u32) {
        self.phase_took = (self.phase_took * 3 + (self.now - since) + 3) / 4;
        if resends > 0 {
            self.patience = (self.patience + 1).min(PHASE_DOUBLINGS);
        } else if self.patience > 0 && (self.now - since) * 2 < self.cfg.phase_timeout_ms << (self.patience - 1) {
            self.patience -= 1;
        }
    }

    /// A peer that was quiet is heard again: what it has not answered is sent to it now, and the next
    /// phase is given the ordinary time.
    fn note_heard(&mut self, from: NodeId) {
        let now = self.now;
        let quiet = self.heard.insert(from, now).is_some_and(|at| now - at >= PEER_BACK_MS);
        if quiet {
            self.patience = 0;
            for p in self.inflight.values_mut() {
                p.deadline = p.deadline.min(now);
            }
        }
    }

    /// Put commands back at the front of the queue, unless they were chosen meanwhile.
    fn requeue(&mut self, own: Value) {
        for cmd in own.into_iter().rev() {
            if self.keys.contains(&(cmd.origin, cmd.seq)) {
                self.queue.push_front(cmd);
            }
        }
    }

    fn on_promise(&mut self, from: NodeId, slot: Slot, ballot: Ballot, accepted: Option<(Ballot, Value)>, out: &mut Out) {
        let majority = self.majority();
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        if p.ballot != ballot || !matches!(p.phase, Phase::Prepare) {
            return;
        }
        p.promises.insert(from, accepted);
        if p.promises.len() < majority {
            return;
        }
        let (since, resends) = (p.since, p.resends);
        self.answered(since, resends);
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        // A value accepted by any member of this majority may already be chosen: propose the one
        // with the highest ballot. Only if there is none is this node free to propose its own.
        let adopted = p.promises.values().flatten().max_by_key(|(b, _)| *b).map(|(_, v)| v.clone());
        let value = match adopted {
            Some(v) => {
                let own = std::mem::take(&mut p.own);
                p.phase = Phase::Accept(v.clone());
                self.requeue(own);
                v
            }
            None => {
                // A proposer that gave way earlier has no batch left for this slot; it still
                // must not leave it empty (an empty slot applies nothing).
                if p.own.is_empty() {
                    p.own = vec![Command { origin: self.cfg.id, seq: 0, ts_ms: 0, kind: CmdKind::Noop }];
                }
                let v = p.own.clone();
                p.phase = Phase::Accept(v.clone());
                v
            }
        };
        let (now, deadline) = (self.now, self.now + self.phase_ms(0));
        let p = self.inflight.get_mut(&slot).unwrap();
        p.accepted_by.clear();
        (p.since, p.deadline, p.resends) = (now, deadline, 0);
        self.broadcast(PaxosMsg::Accept { slot, ballot, value }, out);
    }

    fn on_accepted(&mut self, from: NodeId, slot: Slot, ballot: Ballot, out: &mut Out) {
        let majority = self.majority();
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        let Phase::Accept(value) = &p.phase else { return };
        if p.ballot != ballot {
            return;
        }
        p.accepted_by.insert(from);
        if p.accepted_by.len() < majority {
            return;
        }
        let value = value.clone();
        let have = p.accepted_by.clone();
        let (since, resends) = (p.since, p.resends);
        self.answered(since, resends);
        // Peers that accepted this ballot already hold the value; the others need it.
        for i in 0..self.cfg.peers.len() {
            let peer = self.cfg.peers[i];
            let value = if have.contains(&peer) { None } else { Some(value.clone()) };
            self.send(peer, PaxosMsg::Chosen { slot, ballot, value }, out);
        }
        self.learn(slot, value, out);
    }

    fn on_reject(&mut self, slot: Slot, ballot: Ballot, highest: Ballot) {
        self.see(slot, highest.round);
        let Some(p) = self.inflight.get_mut(&slot) else { return };
        if p.ballot != ballot || matches!(p.phase, Phase::Wait(_)) {
            return;
        }
        self.counters.rejects += 1;
        self.back_off(slot);
    }

    fn on_chosen(&mut self, slot: Slot, ballot: Ballot, value: Option<Value>, out: &mut Out) {
        self.see(slot, ballot.round);
        let value = value.or_else(|| self.acceptors.get(&slot).and_then(|a| a.accepted.as_ref()).filter(|(b, _)| *b == ballot).map(|(_, v)| v.clone()));
        if let Some(value) = value {
            self.learn(slot, value, out);
        }
    }

    /// The slot is behind the answering peer's snapshot: its value is chosen but not known here.
    fn on_compacted(&mut self, from: NodeId, slot: Slot, snapshot: Slot) {
        self.see(snapshot, 0);
        if let Some(p) = self.inflight.remove(&slot) {
            if !p.gap {
                self.requeue(p.own);
            }
        }
        if snapshot > self.chosen_upto && self.behind.map_or(true, |(_, t, _)| t < snapshot) {
            // Far behind: catch up from that peer at once.
            self.behind = Some((from, snapshot, 0));
        }
    }

    /// `slot` is chosen with `value`.
    fn learn(&mut self, slot: Slot, value: Value, out: &mut Out) {
        if slot > self.base && slot > self.snap_index && !self.chosen.contains_key(&slot) {
            self.see(slot, 0);
            if matches!(self.voting, Voting::Fresh) {
                // A slot is chosen already, so the cluster is not new.
                self.forgot(out);
            }
            self.storage.append(&Record::Chosen { slot, value: value.clone() });
            self.unsynced = true;
            self.acceptors.remove(&slot);
            #[cfg(test)]
            self.learned.push((slot, value.clone()));
            let id = self.cfg.id;
            let mut mine = false;
            for cmd in value.iter().filter(|c| c.origin == id) {
                mine |= self.keys.remove(&(cmd.origin, cmd.seq));
            }
            if mine {
                let keys = &self.keys;
                self.queue.retain(|c| keys.contains(&(c.origin, c.seq)));
            }
            self.chosen.insert(slot, value);
            self.advance_chosen_upto();
            self.apply_chosen(out);
        }
        if let Some(p) = self.inflight.remove(&slot) {
            let won = self.chosen.get(&slot).map_or(false, |v| *v == p.own);
            if !p.gap && !p.own.is_empty() && !won {
                self.counters.slots_lost += 1;
                self.requeue(p.own);
                // Everybody who lost learned it at this moment: they would all propose the next slot
                // together, and the same one could lose again and again.
                self.losses += 1;
                let pause = self.rng.below((2 * self.phase_took).clamp(1, LOSS_PAUSE_MS) + 1);
                self.paused_until = self.now + pause;
            } else if won && !p.gap {
                self.losses = 0;
            }
            self.start_proposals(out);
        }
    }

    fn apply_chosen(&mut self, out: &mut Out) {
        while self.applied < self.chosen_upto {
            self.applied += 1;
            let slot = self.applied;
            for cmd in &self.chosen[&slot] {
                out.applies.push(Apply::Entry(Entry { index: slot, cmd: cmd.clone() }));
            }
        }
    }

    // ----- time -----

    pub fn tick(&mut self, now: u64, out: &mut Out) {
        self.now = self.now.max(now);
        let now = self.now;
        let mut timed_out = Vec::new();
        let mut retry = Vec::new();
        for (slot, p) in &self.inflight {
            match p.phase {
                Phase::Wait(at) if now >= at => retry.push(*slot),
                Phase::Prepare | Phase::Accept(_) if now >= p.deadline => timed_out.push(*slot),
                _ => {}
            }
        }
        for slot in timed_out {
            self.resend(slot, out);
        }
        for slot in retry {
            self.retry(slot, out);
        }
        // Reserved before it is needed, so that no command waits for it.
        self.round_is_reserved(self.next_round(false));
        if now >= self.next_alive {
            self.next_alive = now + self.cfg.alive_ms;
            let msg = PaxosMsg::Alive { chosen_upto: self.chosen_upto, applied: self.applied, max_slot: self.max_slot, max_round: self.max_round, ready: self.can_work };
            for i in 0..self.cfg.peers.len() {
                let p = self.cfg.peers[i];
                self.send(p, msg.clone(), out);
            }
        }
        self.start_proposals(out);
        self.maybe_catch_up(out);
        self.fill_gaps(out);
        self.check_amnesia(out);
        self.drain_loopback(out);
    }

    /// A gap is a slot that is not chosen while a higher slot is; it blocks applying. Its
    /// proposer may have died, or its `Chosen` message was lost. If no peer is known to have the
    /// slot, this node runs Paxos on it after `gap_ms` (plus 50 ms per node ID, so the peers do
    /// not all try at once), proposing a no-op. Phase 1 makes it finish any value that may
    /// already have been chosen.
    fn fill_gaps(&mut self, out: &mut Out) {
        let top = self.chosen.keys().next_back().copied().unwrap_or(0);
        if !self.active || top <= self.chosen_upto + 1 {
            self.gap_since.clear();
            return;
        }
        let now = self.now;
        let wait = (self.cfg.gap_ms + 50 * self.cfg.id as u64) << self.patience;
        let (upto, chosen) = (self.chosen_upto, &self.chosen);
        self.gap_since.retain(|s, _| *s > upto && !chosen.contains_key(s));
        let missing: Vec<Slot> = (self.chosen_upto + 1..top).filter(|s| !self.chosen.contains_key(s)).take(MAX_GAP_FILLS).collect();
        for slot in missing {
            if self.peer_has(slot) || self.inflight.contains_key(&slot) {
                continue;
            }
            let since = *self.gap_since.entry(slot).or_insert(now);
            let filling = self.inflight.values().filter(|p| p.gap).count();
            if now >= since + wait && filling < MAX_GAP_FILLS && self.round_is_reserved(self.next_round(true)) {
                self.counters.gap_fills += 1;
                out.events.push(PaxosEvent::GapFill { slot });
                let noop = Command { origin: self.cfg.id, seq: 0, ts_ms: 0, kind: CmdKind::Noop };
                self.begin(slot, vec![noop], true, out);
            }
        }
    }

    /// Some peer reported that it has every slot up to `slot`, so catching up from it is enough.
    fn peer_has(&self, slot: Slot) -> bool {
        self.peer_upto.values().any(|c| *c >= slot)
    }

    // ----- catch-up -----

    fn on_alive(&mut self, from: NodeId, chosen_upto: Slot, max_slot: Slot, max_round: u64, out: &mut Out) {
        self.note_alive_for_voting(from, chosen_upto, out);
        self.see(max_slot, max_round);
        if self.rejoined && self.bookmark.is_none() {
            self.bookmark = Some(chosen_upto);
        }
        self.peer_upto.insert(from, chosen_upto);
        if chosen_upto <= self.chosen_upto {
            return;
        }
        let stale = self.catchup_req.map_or(false, |(_, _, at)| self.now >= at + self.cfg.catchup_retry_ms);
        self.behind = match self.behind {
            None => Some((from, chosen_upto, self.now)),
            Some((p, target, since)) if chosen_upto > target || (p != from && stale) => Some((from, chosen_upto.max(target), since)),
            keep => keep,
        };
    }

    /// Ask a peer that is ahead for the slots this node is missing. A small lag is normal while
    /// slots are being chosen (their `Chosen` messages are on their way), so a request is made
    /// only if the lag lasts 100 ms or is large.
    fn maybe_catch_up(&mut self, out: &mut Out) {
        let Some((peer, target, since)) = self.behind else { return };
        if self.chosen_upto >= target {
            self.behind = None;
            return;
        }
        if self.now < since + CATCHUP_LAG_MS && target - self.chosen_upto < CATCHUP_URGENT {
            return;
        }
        let from = self.chosen_upto + 1;
        let due = match self.catchup_req {
            Some((p, f, at)) if p == peer && f == from => self.now >= at + self.cfg.catchup_retry_ms,
            _ => true,
        };
        if due {
            self.catchup_req = Some((peer, from, self.now));
            self.send(peer, PaxosMsg::CatchUp { from }, out);
        }
    }

    /// Serve a peer's catch-up request: the chosen slots from `from` on, at most two batches
    /// beyond what it has acknowledged (D31), or the snapshot if those slots were compacted.
    fn on_catch_up(&mut self, to: NodeId, from: Slot, out: &mut Out) {
        let now = self.now;
        let retry = self.cfg.catchup_retry_ms;
        let s = self.serving.entry(to).or_default();
        // A request names the first slot the peer is missing: every batch before it arrived.
        while s.unacked.front().map_or(false, |last| *last < from) {
            s.unacked.pop_front();
        }
        let repeat = from == s.last_from && now >= s.last_send + retry;
        if s.unacked.is_empty() || repeat || from > s.next {
            s.next = from;
            s.unacked.clear();
        }
        s.last_from = from;
        if from <= self.base {
            let Some(data) = self.snapshot.clone() else { return };
            if s.snap_sent == 0 || now >= s.snap_sent + SNAPSHOT_RESEND_MS {
                s.snap_sent = now;
                let index = self.snap_index;
                self.send(to, PaxosMsg::Snapshot { index, data: data.as_ref().clone() }, out);
            }
            return;
        }
        let max = self.cfg.max_batch.max(1);
        let mut batches = Vec::new();
        while s.unacked.len() < MAX_INFLIGHT_BATCHES && s.next <= self.chosen_upto {
            let first = s.next;
            let mut values = Vec::new();
            let mut commands = 0;
            while s.next <= self.chosen_upto && values.len() < max && commands < max {
                let v = &self.chosen[&s.next];
                commands += v.len();
                values.push(v.clone());
                s.next += 1;
            }
            s.unacked.push_back(s.next - 1);
            s.last_send = now;
            batches.push(PaxosMsg::Slots { first, values });
        }
        for b in batches {
            self.send(to, b, out);
        }
    }

    fn on_slots(&mut self, first: Slot, values: Vec<Value>, out: &mut Out) {
        for (i, value) in values.into_iter().enumerate() {
            let slot = first + i as u64;
            if slot > self.base && slot > self.snap_index && !self.chosen.contains_key(&slot) {
                self.counters.catchup_slots += 1;
                self.learn(slot, value, out);
            }
        }
        self.maybe_catch_up(out);
    }

    fn on_snapshot(&mut self, index: Slot, data: Vec<u8>, out: &mut Out) {
        if index > self.applied {
            self.install(index, Arc::new(data), out);
        }
        self.maybe_catch_up(out);
    }

    /// Replace everything up to `index` with a peer's snapshot. Chosen slots above it are kept
    /// (D47): they are final.
    fn install(&mut self, index: Slot, data: Arc<Vec<u8>>, out: &mut Out) {
        self.counters.catchup_snapshots += 1;
        self.see(index, 0);
        self.snapshot = Some(data.clone());
        self.snap_index = index;
        self.base = index;
        self.applied = index;
        self.chosen_upto = self.chosen_upto.max(index);
        self.chosen.retain(|s, _| *s > index);
        self.acceptors.retain(|s, _| *s > index);
        self.gap_since.retain(|s, _| *s > index);
        let keep = self.keep_records();
        self.storage.save_snapshot(index, index, &data, &keep);
        self.unsynced = true;
        out.applies.push(Apply::Snapshot(index, data));
        out.events.push(PaxosEvent::SnapshotInstalled { index });
        let done: Vec<Slot> = self.inflight.range(..=index).map(|(s, _)| *s).collect();
        for slot in done {
            if let Some(p) = self.inflight.remove(&slot) {
                if !p.gap {
                    self.requeue(p.own);
                }
            }
        }
        self.advance_chosen_upto();
        self.apply_chosen(out);
    }

    /// The records that describe the current state for slots above the base.
    fn keep_records(&self) -> Vec<Record> {
        let mut keep = Vec::new();
        if self.min_round > 0 {
            keep.push(Record::Floor { round: self.min_round });
        }
        let upto = self.reserving.map_or(self.reserved, |(upto, _)| upto);
        if upto > 0 {
            keep.push(Record::Rounds { upto });
        }
        if self.amnesic() {
            keep.push(Record::Forgot);
        }
        for (slot, a) in &self.acceptors {
            match &a.accepted {
                Some((ballot, value)) => {
                    keep.push(Record::Accept { slot: *slot, ballot: *ballot, value: value.clone() });
                    if a.promised > *ballot {
                        keep.push(Record::Promise { slot: *slot, ballot: a.promised });
                    }
                }
                None if a.promised != Ballot::default() => keep.push(Record::Promise { slot: *slot, ballot: a.promised }),
                None => {}
            }
        }
        for (slot, value) in &self.chosen {
            keep.push(Record::Chosen { slot: *slot, value: value.clone() });
        }
        keep
    }

    // ----- snapshots -----

    /// Record a snapshot of the state machine taken at `index` and drop what it covers, keeping
    /// `keep_tail` chosen slots behind it for peers that are only slightly behind.
    pub fn compact(&mut self, index: Index, data: Vec<u8>) {
        if index <= self.snap_index || index > self.applied {
            return;
        }
        let base = self.base.max(index.saturating_sub(self.cfg.keep_tail));
        self.chosen.retain(|s, _| *s > base);
        self.acceptors.retain(|s, _| *s > index);
        self.base = base;
        self.snap_index = index;
        let keep = self.keep_records();
        self.storage.save_snapshot(index, base, &data, &keep);
        self.snapshot = Some(Arc::new(data));
        // The rewrite covers every write so far; the next flush confirms it.
        self.unsynced = true;
    }

    // ----- message handling -----

    pub fn handle(&mut self, from: NodeId, msg: PaxosMsg, now: u64, out: &mut Out) {
        self.now = self.now.max(now);
        self.note_heard(from);
        self.handle_inner(from, msg, out);
        self.drain_loopback(out);
    }

    fn handle_inner(&mut self, from: NodeId, msg: PaxosMsg, out: &mut Out) {
        match msg {
            PaxosMsg::Prepare { slot, ballot } => self.on_prepare(from, slot, ballot, out),
            PaxosMsg::Accept { slot, ballot, value } => self.on_accept(from, slot, ballot, value, out),
            PaxosMsg::Promise { slot, ballot, accepted } => self.on_promise(from, slot, ballot, accepted, out),
            PaxosMsg::Accepted { slot, ballot } => self.on_accepted(from, slot, ballot, out),
            PaxosMsg::Reject { slot, ballot, highest } => self.on_reject(slot, ballot, highest),
            PaxosMsg::Chosen { slot, ballot, value } => self.on_chosen(slot, ballot, value, out),
            PaxosMsg::Compacted { slot, snapshot } => self.on_compacted(from, slot, snapshot),
            PaxosMsg::Alive { chosen_upto, max_slot, max_round, .. } => self.on_alive(from, chosen_upto, max_slot, max_round, out),
            PaxosMsg::CatchUp { from: first } => self.on_catch_up(from, first, out),
            PaxosMsg::Slots { first, values } => self.on_slots(first, values, out),
            PaxosMsg::Snapshot { index, data } => self.on_snapshot(index, data, out),
        }
    }

    /// The answer for a slot whose outcome this node already knows, if it does.
    fn known_outcome(&self, slot: Slot) -> Option<PaxosMsg> {
        if let Some(value) = self.chosen.get(&slot) {
            return Some(PaxosMsg::Chosen { slot, ballot: Ballot::default(), value: Some(value.clone()) });
        }
        if slot <= self.snap_index {
            return Some(PaxosMsg::Compacted { slot, snapshot: self.snap_index });
        }
        None
    }

    fn voting(&self) -> bool {
        matches!(self.voting, Voting::Yes)
    }

    fn on_prepare(&mut self, from: NodeId, slot: Slot, ballot: Ballot, out: &mut Out) {
        self.see(slot, ballot.round);
        if let Some(reply) = self.known_outcome(slot) {
            self.send(from, reply, out);
            return;
        }
        if !self.voting() {
            return;
        }
        let floor = Ballot { round: self.min_round, node: 0 };
        let a = self.acceptors.entry(slot).or_default();
        if ballot > a.promised && ballot >= floor {
            a.promised = ballot;
            let accepted = a.accepted.clone();
            self.write(Record::Promise { slot, ballot });
            self.reply_durable(from, PaxosMsg::Promise { slot, ballot, accepted }, out);
        } else if ballot == a.promised && from == ballot.node {
            // The same proposer asking again (a duplicated or retried message).
            let accepted = a.accepted.clone();
            self.reply_durable(from, PaxosMsg::Promise { slot, ballot, accepted }, out);
        } else {
            let highest = a.promised.max(floor);
            self.send(from, PaxosMsg::Reject { slot, ballot, highest }, out);
        }
    }

    fn on_accept(&mut self, from: NodeId, slot: Slot, ballot: Ballot, value: Value, out: &mut Out) {
        self.see(slot, ballot.round);
        if let Some(reply) = self.known_outcome(slot) {
            self.send(from, reply, out);
            return;
        }
        if !self.voting() {
            return;
        }
        let floor = Ballot { round: self.min_round, node: 0 };
        let a = self.acceptors.entry(slot).or_default();
        if ballot >= a.promised && ballot >= floor {
            // A copy of the message (it was sent again) changes nothing on the disk.
            if a.accepted.as_ref().map_or(true, |(b, v)| *b != ballot || *v != value) {
                a.promised = ballot;
                a.accepted = Some((ballot, value.clone()));
                self.write(Record::Accept { slot, ballot, value });
            }
            self.reply_durable(from, PaxosMsg::Accepted { slot, ballot }, out);
        } else {
            let highest = a.promised.max(floor);
            self.send(from, PaxosMsg::Reject { slot, ballot, highest }, out);
        }
    }
}
