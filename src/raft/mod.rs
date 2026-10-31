//! Raft, written for this project: leader election, log replication,
//! persistence, snapshots, and linearizable reads.
//!
//! **Kept for comparison only.** `rm-node` no longer uses it: the cloud has no coordinator and
//! orders commands with the shared log in `crate::paxos` (design log D73). This module, its
//! tests and `examples/raft_in_memory.rs` and `examples/election_baselines.rs` stay as the
//! historical comparison; the last build that ran on Raft is the tag `raft-final`.
//!
//! The core is a plain state machine with no I/O of its own. The caller feeds
//! it ticks and messages and collects the results from [`Out`]. That keeps the
//! protocol testable under a simulated network (see `tests.rs`).
//!
//! Calling convention for one batch of input:
//!   1. `tick` / `handle` / `propose` any number of times
//!   2. `replicate`  queue AppendEntries for peers that are behind
//!   3. `flush`      start making the log durable
//!   4. send `out.msgs`, apply `out.applies`
//!
//! Durability rule: a peer must never learn that this node stored an entry
//! before the entry is on disk. The same holds for the term and the vote: while
//! a write of them is in flight, every outgoing message is held back (`gate`),
//! so a vote or term is never revealed before it is on disk. An
//! acknowledgement of stored entries is held back inside the core until the
//! storage reports those entries durable, so everything in `out.msgs` is
//! always safe to send. Storage may be synchronous (`flush` blocks) or
//! asynchronous (a writer thread reports back through `on_synced`).

pub mod storage;
#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::types::{CmdKind, Command, Index, NodeId, Term};
use crate::util::SplitMix64;
use storage::Storage;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub term: Term,
    pub index: Index,
    pub cmd: Command,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftMsg {
    /// "Would you vote for me in `term`?" Sent before the term is actually raised.
    PreVote {
        term: Term,
        last_index: Index,
        last_term: Term,
    },
    PreVoteResp {
        term: Term,
        for_term: Term,
        granted: bool,
    },
    RequestVote {
        term: Term,
        last_index: Index,
        last_term: Term,
        /// The current leader asked this candidate to take over. A voter then does not refuse
        /// on the grounds that it still hears from a leader.
        transfer: bool,
    },
    RequestVoteResp {
        term: Term,
        granted: bool,
    },
    Append {
        term: Term,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
        commit: Index,
        seq: u64,
    },
    /// On failure, `match_index` is a hint: the highest index worth retrying from.
    AppendResp {
        term: Term,
        success: bool,
        match_index: Index,
        seq: u64,
    },
    Snapshot {
        term: Term,
        last_index: Index,
        last_term: Term,
        data: Vec<u8>,
        seq: u64,
    },
    SnapshotResp {
        term: Term,
        match_index: Index,
        seq: u64,
    },
    /// Leadership transfer: "you hold my whole log; start an election now."
    TimeoutNow {
        term: Term,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    /// Collecting pre-votes; the term has not been raised yet.
    PreCandidate,
    Candidate,
    Leader,
}

impl Role {
    pub fn name(&self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::PreCandidate => "pre-candidate",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

#[derive(Clone, Debug)]
pub struct RaftConfig {
    pub id: NodeId,
    /// The other members of the (fixed) group.
    pub peers: Vec<NodeId>,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub heartbeat_ms: u64,
    /// Ask for pre-votes before raising the term, so a node that was cut off
    /// cannot disrupt a working leader when it returns.
    pub pre_vote: bool,
    /// A leader steps down when it loses contact with a majority, and peers
    /// ignore vote requests while they still hear from a leader.
    pub check_quorum: bool,
    /// Most entries carried by one AppendEntries.
    pub max_batch: usize,
    /// Entries kept behind a snapshot so a slightly lagging peer needs no snapshot.
    pub keep_tail: u64,
}

impl RaftConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        RaftConfig { id, peers, election_min_ms: 150, election_max_ms: 300, heartbeat_ms: 50, pre_vote: true, check_quorum: true, max_batch: 512, keep_tail: 2_000 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RaftEvent {
    ElectionStarted {
        term: Term,
        pre_vote: bool,
    },
    /// `waited_ms` runs from this node's first timeout to its win.
    BecameLeader {
        term: Term,
        waited_ms: u64,
    },
    SteppedDown {
        term: Term,
    },
    LeaderChanged {
        leader: Option<NodeId>,
        term: Term,
    },
    SnapshotInstalled {
        index: Index,
    },
}

/// Something the application must apply, in order.
#[derive(Clone, Debug)]
pub enum Apply {
    Entry(Entry),
    /// Replace the whole state machine with this snapshot.
    Snapshot(Index, Arc<Vec<u8>>),
}

#[derive(Default)]
pub struct Out {
    pub msgs: Vec<(NodeId, RaftMsg)>,
    pub applies: Vec<Apply>,
    pub events: Vec<RaftEvent>,
    /// Reads whose leadership check has passed: `(token, read_index)`.
    pub reads: Vec<(u64, Index)>,
}

#[derive(Clone, Debug)]
struct Progress {
    id: NodeId,
    /// Next entry to send. Advanced optimistically when entries are sent.
    next: Index,
    /// Highest entry known to be stored on the peer.
    matched: Index,
    last_ack_ms: u64,
    acked_seq: u64,
    snap_sent_ms: u64,
    /// Highest index the peer is believed to hold. Used only to pace sending (it may be a
    /// guess); `matched` is what commitment counts.
    acked: Index,
    /// The position this peer last made us back up to, and when.
    backed_up: (Index, u64),
}

const SNAPSHOT_RESEND_MS: u64 = 2_000;
/// Batches a peer may be sent beyond what it has acknowledged. Without a limit, a peer that is
/// far behind is sent its whole backlog at once (every call to `replicate` adds another batch),
/// which floods the link and the peer, and costs the leader the time to copy it all.
const MAX_INFLIGHT: u64 = 2;

pub struct Raft {
    cfg: RaftConfig,
    storage: Box<dyn Storage>,

    // Persistent state.
    term: Term,
    voted_for: Option<NodeId>,
    /// Entries with index in `(base_index, base_index + log.len()]`.
    log: Vec<Entry>,
    base_index: Index,
    base_term: Term,
    snap_index: Index,
    snap_term: Term,
    snapshot: Option<Arc<Vec<u8>>>,

    // Volatile state.
    commit: Index,
    applied: Index,
    /// Highest local entry known to be on disk.
    durable: Index,
    unsynced: bool,
    /// Incremented whenever stored entries are discarded; older sync reports no longer apply.
    epoch: u64,
    next_ticket: u64,
    /// Sync requests in flight: `(ticket, last index covered, epoch)`.
    pending_syncs: VecDeque<(u64, Index, u64)>,
    /// Acknowledgements waiting for `durable` to reach their index.
    held: Vec<(Index, NodeId, RaftMsg)>,
    /// Ticket of the newest term/vote write that is not yet durable.
    meta_pending: Option<u64>,
    /// Messages produced while a term/vote write was in flight.
    meta_held: Vec<(NodeId, RaftMsg)>,
    role: Role,
    leader: Option<NodeId>,
    election_deadline: u64,
    last_leader_contact: u64,
    /// The leader's commit index as of the last accepted message from it.
    leader_commit_seen: Index,
    votes: u32,
    election_started_at: Option<u64>,

    // Leader state.
    progress: Vec<Progress>,
    became_leader_at: u64,
    next_heartbeat: u64,
    hb_seq: u64,
    commit_changed: bool,
    pending_reads: Vec<(u64, Index, u64)>,
    /// Leadership is being handed to this peer; given up at the deadline.
    transfer: Option<(NodeId, u64)>,

    rng: SplitMix64,
    last_sync_us: u64,
}

impl Raft {
    /// Load persistent state. Returns the snapshot the application must restore first, if any.
    pub fn new(cfg: RaftConfig, mut storage: Box<dyn Storage>, now: u64, seed: u64) -> (Self, Option<(Index, Arc<Vec<u8>>)>) {
        let p = storage.load().expect("raft storage loads");
        let (snap_index, snap_term, snapshot) = match p.snapshot {
            Some((i, t, d)) => (i, t, Some(Arc::new(d))),
            None => (0, 0, None),
        };
        let restore = snapshot.clone().map(|d| (snap_index, d));
        let durable = p.base_index + p.entries.len() as u64;
        let mut r = Raft {
            storage,
            term: p.term,
            voted_for: p.voted_for,
            log: p.entries,
            base_index: p.base_index,
            base_term: p.base_term,
            snap_index,
            snap_term,
            snapshot,
            commit: snap_index,
            applied: snap_index,
            durable,
            unsynced: false,
            epoch: 0,
            next_ticket: 0,
            pending_syncs: VecDeque::new(),
            held: Vec::new(),
            meta_pending: None,
            meta_held: Vec::new(),
            role: Role::Follower,
            leader: None,
            election_deadline: 0,
            last_leader_contact: 0,
            leader_commit_seen: 0,
            votes: 0,
            election_started_at: None,
            progress: cfg.peers.iter().map(|&id| Progress { id, next: 1, matched: 0, last_ack_ms: 0, acked_seq: 0, snap_sent_ms: 0, acked: 0, backed_up: (0, 0) }).collect(),
            became_leader_at: 0,
            next_heartbeat: 0,
            hb_seq: 0,
            commit_changed: false,
            pending_reads: Vec::new(),
            transfer: None,
            rng: SplitMix64::new(seed ^ ((cfg.id as u64) << 56)),
            last_sync_us: 0,
            cfg,
        };
        r.reset_election_deadline(now);
        (r, restore)
    }

    // ----- accessors -----

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }
    pub fn term(&self) -> Term {
        self.term
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn commit_index(&self) -> Index {
        self.commit
    }
    pub fn applied_index(&self) -> Index {
        self.applied
    }
    pub fn last_index(&self) -> Index {
        self.base_index + self.log.len() as u64
    }
    pub fn base_index(&self) -> Index {
        self.base_index
    }
    pub fn snapshot_index(&self) -> Index {
        self.snap_index
    }
    pub fn last_leader_contact(&self) -> u64 {
        self.last_leader_contact
    }
    pub fn leader_commit_seen(&self) -> Index {
        self.leader_commit_seen
    }
    pub fn last_sync_us(&self) -> u64 {
        self.last_sync_us
    }
    pub fn log_bytes(&self) -> u64 {
        self.storage.log_bytes()
    }
    /// When the leader last heard from `peer` (leader only; 0 otherwise).
    pub fn last_ack_ms(&self, peer: NodeId) -> u64 {
        self.progress.iter().find(|p| p.id == peer).map_or(0, |p| p.last_ack_ms)
    }
    /// True once an entry from the current term has committed.
    pub fn committed_in_term(&self) -> bool {
        self.term_at(self.commit) == Some(self.term)
    }
    pub fn config_mut(&mut self) -> &mut RaftConfig {
        &mut self.cfg
    }

    fn majority(&self) -> usize {
        (self.cfg.peers.len() + 1) / 2 + 1
    }

    fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.base_index {
            Some(self.base_term)
        } else if index > self.base_index && index <= self.last_index() {
            Some(self.log[(index - self.base_index - 1) as usize].term)
        } else {
            None
        }
    }

    fn last_term(&self) -> Term {
        self.log.last().map_or(self.base_term, |e| e.term)
    }

    fn reset_election_deadline(&mut self, now: u64) {
        self.election_deadline = now + self.rng.range(self.cfg.election_min_ms, self.cfg.election_max_ms.max(self.cfg.election_min_ms + 1));
    }

    fn set_leader(&mut self, leader: Option<NodeId>, out: &mut Out) {
        if self.leader != leader {
            self.leader = leader;
            out.events.push(RaftEvent::LeaderChanged { leader, term: self.term });
        }
    }

    /// A leader exists as far as this node can tell.
    fn leader_recent(&self, now: u64) -> bool {
        self.role == Role::Leader || (self.last_leader_contact > 0 && now < self.last_leader_contact + self.cfg.election_min_ms)
    }

    fn log_up_to_date(&self, last_index: Index, last_term: Term) -> bool {
        // Compare the last entry's term first, then its index (Raft's election restriction).
        (last_term, last_index) >= (self.last_term(), self.last_index())
    }

    fn save_meta(&mut self) {
        self.next_ticket += 1;
        let ticket = self.next_ticket;
        if self.storage.save_meta_async(self.term, self.voted_for, ticket) {
            self.meta_pending = Some(ticket);
        }
    }

    /// While a term/vote write is in flight, keep every outgoing message back.
    /// They all carry a term, and some are votes; none may be seen before the write is durable.
    fn gate(&mut self, out: &mut Out) {
        if self.meta_pending.is_some() && !out.msgs.is_empty() {
            self.meta_held.append(&mut out.msgs);
        }
    }

    fn become_follower(&mut self, term: Term, now: u64, out: &mut Out) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.save_meta();
        }
        if self.role == Role::Leader {
            out.events.push(RaftEvent::SteppedDown { term: self.term });
            self.pending_reads.clear();
        }
        self.transfer = None;
        self.role = Role::Follower;
        self.reset_election_deadline(now);
    }

    // ----- time -----

    pub fn tick(&mut self, now: u64, out: &mut Out) {
        self.tick_inner(now, out);
        self.gate(out);
    }

    fn tick_inner(&mut self, now: u64, out: &mut Out) {
        if self.role == Role::Leader {
            if matches!(self.transfer, Some((_, deadline)) if now >= deadline) {
                // The target did not take over in time; carry on as leader.
                self.transfer = None;
            }
            if self.cfg.check_quorum && now > self.became_leader_at + self.cfg.election_max_ms {
                let active = self.progress.iter().filter(|p| now <= p.last_ack_ms + self.cfg.election_max_ms).count();
                if active + 1 < self.majority() {
                    // We can no longer reach a majority, so we cannot commit anything.
                    self.become_follower(self.term, now, out);
                    self.set_leader(None, out);
                    return;
                }
            }
            if now >= self.next_heartbeat {
                self.hb_seq += 1;
                self.broadcast(now, out);
            }
        } else if now >= self.election_deadline {
            self.start_election(now, out);
        }
    }

    fn start_election(&mut self, now: u64, out: &mut Out) {
        self.election_started_at.get_or_insert(now);
        self.reset_election_deadline(now);
        self.set_leader(None, out);
        self.votes = 1;
        if self.cfg.pre_vote {
            self.role = Role::PreCandidate;
            out.events.push(RaftEvent::ElectionStarted { term: self.term + 1, pre_vote: true });
            let msg = RaftMsg::PreVote { term: self.term + 1, last_index: self.last_index(), last_term: self.last_term() };
            for p in &self.cfg.peers {
                out.msgs.push((*p, msg.clone()));
            }
            if self.votes as usize >= self.majority() {
                self.campaign(now, out, false);
            }
        } else {
            self.campaign(now, out, false);
        }
    }

    fn campaign(&mut self, now: u64, out: &mut Out, transfer: bool) {
        self.term += 1;
        self.voted_for = Some(self.cfg.id);
        self.save_meta();
        self.role = Role::Candidate;
        self.votes = 1;
        out.events.push(RaftEvent::ElectionStarted { term: self.term, pre_vote: false });
        let msg = RaftMsg::RequestVote { term: self.term, last_index: self.last_index(), last_term: self.last_term(), transfer };
        for p in &self.cfg.peers {
            out.msgs.push((*p, msg.clone()));
        }
        if self.votes as usize >= self.majority() {
            self.become_leader(now, out);
        }
    }

    fn become_leader(&mut self, now: u64, out: &mut Out) {
        self.role = Role::Leader;
        self.became_leader_at = now;
        let next = self.last_index() + 1;
        for p in &mut self.progress {
            p.next = next;
            p.matched = 0;
            p.last_ack_ms = now;
            p.acked_seq = 0;
            p.snap_sent_ms = 0;
            // Assume the peer is up to date; its first answer corrects this.
            p.acked = next - 1;
            p.backed_up = (0, 0);
        }
        let waited_ms = now - self.election_started_at.take().unwrap_or(now);
        out.events.push(RaftEvent::BecameLeader { term: self.term, waited_ms });
        self.set_leader(Some(self.cfg.id), out);
        // An entry from the new term lets earlier entries commit (Raft section 5.4.2).
        self.append_local(Command { origin: self.cfg.id, seq: 0, ts_ms: 0, kind: CmdKind::Noop });
        self.hb_seq += 1;
        self.broadcast(now, out);
    }

    // ----- proposals and replication -----

    fn append_local(&mut self, cmd: Command) -> Index {
        let e = Entry { term: self.term, index: self.last_index() + 1, cmd };
        self.storage.append(std::slice::from_ref(&e));
        self.log.push(e);
        self.unsynced = true;
        self.last_index()
    }

    /// Append a command to the log. Fails with the known leader if this node is not the leader.
    pub fn propose(&mut self, cmd: Command) -> Result<Index, Option<NodeId>> {
        // During a transfer nothing new is accepted, so that the target's log can match ours.
        if self.role != Role::Leader || self.transfer.is_some() {
            return Err(self.leader);
        }
        Ok(self.append_local(cmd))
    }

    /// Hand leadership to `target` without waiting for a timeout: stop accepting commands, wait
    /// until the target holds the whole log, then tell it to start an election at once. If the
    /// target has not taken over after one election timeout, this node carries on as leader.
    pub fn transfer_leadership(&mut self, target: NodeId, now: u64, out: &mut Out) -> Result<(), &'static str> {
        if self.role != Role::Leader {
            return Err("this node is not the coordinator");
        }
        if !self.cfg.peers.contains(&target) {
            return Err("the target must be one of the other peers");
        }
        self.transfer = Some((target, now + self.cfg.election_max_ms));
        self.maybe_timeout_now(out);
        self.gate(out);
        Ok(())
    }

    pub fn transferring(&self) -> bool {
        self.transfer.is_some()
    }

    fn maybe_timeout_now(&mut self, out: &mut Out) {
        let Some((target, _)) = self.transfer else { return };
        let last = self.last_index();
        if self.progress.iter().any(|p| p.id == target && p.matched == last) {
            out.msgs.push((target, RaftMsg::TimeoutNow { term: self.term }));
        }
    }

    /// Queue AppendEntries for every peer that is missing entries or the latest commit index.
    pub fn replicate(&mut self, now: u64, out: &mut Out) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.last_index();
        for i in 0..self.progress.len() {
            if self.commit_changed || self.progress[i].next <= last {
                self.send_append(i, now, out, false);
            }
        }
        self.commit_changed = false;
        self.gate(out);
    }

    fn broadcast(&mut self, now: u64, out: &mut Out) {
        self.next_heartbeat = now + self.cfg.heartbeat_ms;
        for i in 0..self.progress.len() {
            self.send_append(i, now, out, true);
        }
        self.commit_changed = false;
    }

    /// `force` (heartbeats) sends even when the peer's window is full, but then without entries.
    fn send_append(&mut self, i: usize, now: u64, out: &mut Out, force: bool) {
        let (peer, next) = (self.progress[i].id, self.progress[i].next);
        if next <= self.base_index {
            // The entries this peer needs were compacted away; send the snapshot instead.
            let p = &mut self.progress[i];
            if p.snap_sent_ms == 0 || now >= p.snap_sent_ms + SNAPSHOT_RESEND_MS {
                p.snap_sent_ms = now;
                let data = self.snapshot.as_ref().map(|d| d.as_ref().clone()).unwrap_or_default();
                out.msgs.push((peer, RaftMsg::Snapshot { term: self.term, last_index: self.snap_index, last_term: self.snap_term, data, seq: self.hb_seq }));
            } else if force {
                // While the snapshot is on its way the peer still needs to hear from its leader,
                // or it times out and starts elections. An empty Append at our base does that; if
                // the peer turns out to hold that entry, it also tells us no snapshot is needed.
                out.msgs.push((
                    peer,
                    RaftMsg::Append { term: self.term, prev_index: self.base_index, prev_term: self.base_term, entries: Vec::new(), commit: self.commit, seq: self.hb_seq },
                ));
            }
            return;
        }
        let window_full = next > self.progress[i].acked + MAX_INFLIGHT * self.cfg.max_batch as u64;
        if window_full && next <= self.last_index() && !force {
            return;
        }
        let prev_index = next - 1;
        let prev_term = self.term_at(prev_index).expect("prev entry retained");
        // A heartbeat into a full window carries no entries. If what was sent before is still on
        // its way, the peer accepts it; if it was lost, the peer rejects it and we back up.
        let hi = if window_full { prev_index } else { self.last_index().min(prev_index + self.cfg.max_batch as u64) };
        let from = (next - self.base_index - 1) as usize;
        let to = (hi - self.base_index) as usize;
        let entries = self.log[from..to].to_vec();
        self.progress[i].next = hi + 1;
        out.msgs.push((peer, RaftMsg::Append { term: self.term, prev_index, prev_term, entries, commit: self.commit, seq: self.hb_seq }));
    }

    /// Make appended entries durable, or ask the storage to and return at once.
    pub fn flush(&mut self, out: &mut Out) {
        if self.unsynced {
            self.unsynced = false;
            self.next_ticket += 1;
            if self.storage.sync_async(self.next_ticket) {
                self.pending_syncs.push_back((self.next_ticket, self.last_index(), self.epoch));
            } else {
                self.last_sync_us = self.storage.sync();
                self.durable = self.last_index();
            }
        }
        self.after_durable(out);
        self.gate(out);
    }

    /// The storage finished the sync request `ticket` (asynchronous storage only).
    /// `micros` is zero when the report only covers a term/vote write.
    pub fn on_synced(&mut self, ticket: u64, micros: u64, out: &mut Out) {
        if micros > 0 {
            self.last_sync_us = micros;
        }
        if self.meta_pending.is_some_and(|m| ticket >= m) {
            self.meta_pending = None;
            out.msgs.append(&mut self.meta_held);
        }
        while let Some(&(t, index, epoch)) = self.pending_syncs.front() {
            if t > ticket {
                break;
            }
            self.pending_syncs.pop_front();
            // A report from before a truncation says nothing about the entries stored since.
            if epoch == self.epoch {
                self.durable = self.durable.max(index.min(self.last_index()));
            }
        }
        self.after_durable(out);
        // A log sync can finish before a term/vote write that was queued after it. What it
        // releases may carry the new term, so it waits for that write like everything else.
        self.gate(out);
    }

    /// Release acknowledgements that are now backed by disk, and count this node towards commit.
    fn after_durable(&mut self, out: &mut Out) {
        if !self.held.is_empty() {
            let durable = self.durable;
            let mut i = 0;
            while i < self.held.len() {
                if self.held[i].0 <= durable {
                    let (_, to, msg) = self.held.remove(i);
                    out.msgs.push((to, msg));
                } else {
                    i += 1;
                }
            }
        }
        if self.role == Role::Leader {
            self.maybe_commit(out);
        }
    }

    /// Send an acknowledgement that claims entries up to `need` are stored.
    ///
    /// If they are not on disk yet, the full acknowledgement waits, but the
    /// leader is told at once what *is* durable. That keeps the two concerns
    /// apart: a slow disk delays commitment, while liveness (heartbeat replies,
    /// leadership confirmation for reads) continues. Without this, a follower
    /// with a slow disk looks dead and the leader steps down.
    fn ack(&mut self, to: NodeId, msg: RaftMsg, need: Index, out: &mut Out) {
        if need <= self.durable {
            out.msgs.push((to, msg));
            return;
        }
        let seq = match &msg {
            RaftMsg::AppendResp { seq, .. } | RaftMsg::SnapshotResp { seq, .. } => *seq,
            _ => 0,
        };
        out.msgs.push((to, RaftMsg::AppendResp { term: self.term, success: true, match_index: self.durable.min(need), seq }));
        // A newer acknowledgement to the same peer covers an older one.
        if matches!(msg, RaftMsg::AppendResp { .. }) {
            self.held.retain(|(n, t, m)| !(*t == to && *n <= need && matches!(m, RaftMsg::AppendResp { .. })));
        }
        self.held.push((need, to, msg));
    }

    /// Stored entries were discarded: forget promises and reports about them.
    fn discard_epoch(&mut self) {
        self.epoch += 1;
        self.held.clear();
    }

    fn maybe_commit(&mut self, out: &mut Out) {
        let mut m: Vec<Index> = self.progress.iter().map(|p| p.matched).collect();
        m.push(self.durable);
        m.sort_unstable_by(|a, b| b.cmp(a));
        let n = m[self.majority() - 1];
        // Only entries from the current term commit by counting replicas.
        if n > self.commit && self.term_at(n) == Some(self.term) {
            self.commit = n;
            self.commit_changed = true;
            self.advance_apply(out);
            self.check_reads(out);
        }
    }

    fn advance_apply(&mut self, out: &mut Out) {
        while self.applied < self.commit {
            self.applied += 1;
            let e = self.log[(self.applied - self.base_index - 1) as usize].clone();
            out.applies.push(Apply::Entry(e));
        }
    }

    // ----- linearizable reads -----

    /// Ask to read at the current commit index. The token comes back in `out.reads`
    /// once a majority has confirmed that this node is still the leader.
    pub fn read_index(&mut self, token: u64, now: u64, out: &mut Out) -> Result<(), Option<NodeId>> {
        if self.role != Role::Leader {
            return Err(self.leader);
        }
        if !self.committed_in_term() {
            // Until an entry of this term commits, the commit index may be behind.
            return Err(Some(self.cfg.id));
        }
        self.hb_seq += 1;
        self.pending_reads.push((token, self.commit, self.hb_seq));
        self.broadcast(now, out);
        self.check_reads(out);
        self.gate(out);
        Ok(())
    }

    fn check_reads(&mut self, out: &mut Out) {
        if self.pending_reads.is_empty() {
            return;
        }
        let majority = self.majority();
        let progress = &self.progress;
        self.pending_reads.retain(|&(token, index, seq)| {
            let acks = progress.iter().filter(|p| p.acked_seq >= seq).count() + 1;
            if acks >= majority {
                out.reads.push((token, index));
                false
            } else {
                true
            }
        });
    }

    // ----- snapshots -----

    /// Record a snapshot of the state machine taken at `index` and drop old log entries.
    pub fn compact(&mut self, index: Index, data: Vec<u8>) {
        if index <= self.snap_index || index > self.applied {
            return;
        }
        let snap_term = self.term_at(index).expect("snapshot index retained");
        let new_base = self.base_index.max(index.saturating_sub(self.cfg.keep_tail));
        let new_base_term = self.term_at(new_base).expect("base retained");
        self.log.drain(..(new_base - self.base_index) as usize);
        self.base_index = new_base;
        self.base_term = new_base_term;
        self.snap_index = index;
        self.snap_term = snap_term;
        self.storage.save_snapshot((index, snap_term), (new_base, new_base_term), &data, &self.log);
        self.snapshot = Some(Arc::new(data));
        // The rewrite covers every retained entry; the next flush confirms it.
        self.unsynced = true;
    }

    // ----- message handling -----

    pub fn handle(&mut self, from: NodeId, msg: RaftMsg, now: u64, out: &mut Out) {
        self.handle_inner(from, msg, now, out);
        self.gate(out);
    }

    fn handle_inner(&mut self, from: NodeId, msg: RaftMsg, now: u64, out: &mut Out) {
        match msg {
            RaftMsg::PreVote { term, last_index, last_term } => {
                let granted = term > self.term && !self.leader_recent(now) && self.log_up_to_date(last_index, last_term);
                out.msgs.push((from, RaftMsg::PreVoteResp { term: self.term, for_term: term, granted }));
            }
            RaftMsg::PreVoteResp { term, for_term, granted } => {
                if term > self.term {
                    self.become_follower(term, now, out);
                    self.set_leader(None, out);
                } else if self.role == Role::PreCandidate && granted && for_term == self.term + 1 {
                    self.votes += 1;
                    if self.votes as usize >= self.majority() {
                        // A delayed pre-vote must not consume the actual ballot's timeout.
                        // The real election starts now and needs a full election interval.
                        self.reset_election_deadline(now);
                        self.campaign(now, out, false);
                    }
                }
            }
            RaftMsg::RequestVote { term, last_index, last_term, transfer } => {
                if self.cfg.check_quorum && !transfer && term > self.term && self.leader_recent(now) {
                    // We still hear from a leader; do not let this request depose it.
                    return;
                }
                if term > self.term {
                    self.become_follower(term, now, out);
                    self.set_leader(None, out);
                }
                let granted = term == self.term
                    && matches!(self.role, Role::Follower | Role::PreCandidate)
                    && self.voted_for.map_or(true, |v| v == from)
                    && self.log_up_to_date(last_index, last_term);
                if granted {
                    self.role = Role::Follower;
                    if self.voted_for != Some(from) {
                        self.voted_for = Some(from);
                        self.save_meta();
                    }
                    self.reset_election_deadline(now);
                }
                out.msgs.push((from, RaftMsg::RequestVoteResp { term: self.term, granted }));
            }
            RaftMsg::RequestVoteResp { term, granted } => {
                if term > self.term {
                    self.become_follower(term, now, out);
                    self.set_leader(None, out);
                } else if self.role == Role::Candidate && term == self.term && granted {
                    self.votes += 1;
                    if self.votes as usize >= self.majority() {
                        self.become_leader(now, out);
                    }
                }
            }
            RaftMsg::Append { term, prev_index, prev_term, entries, commit, seq } => {
                if term < self.term {
                    out.msgs.push((from, RaftMsg::AppendResp { term: self.term, success: false, match_index: 0, seq }));
                    return;
                }
                self.accept_leader(from, term, now, out);
                // Recorded even if the consistency check below fails: a returning node
                // must know how far behind it is before it may call itself caught up.
                self.leader_commit_seen = commit;

                // Entries at or below our base are committed and already covered by the snapshot.
                if prev_index >= self.base_index && self.term_at(prev_index) != Some(prev_term) {
                    let hint = self.last_index().min(prev_index.saturating_sub(1));
                    out.msgs.push((from, RaftMsg::AppendResp { term: self.term, success: false, match_index: hint, seq }));
                    return;
                }
                let match_index = prev_index + entries.len() as u64;
                let mut fresh: Vec<Entry> = Vec::new();
                for e in entries {
                    if e.index <= self.base_index {
                        continue;
                    }
                    if fresh.is_empty() && e.index <= self.last_index() {
                        if self.term_at(e.index) == Some(e.term) {
                            continue;
                        }
                        // A conflicting suffix from an old leader; it was never committed.
                        assert!(e.index > self.commit, "refusing to truncate committed entries");
                        self.storage.truncate_from(e.index);
                        self.log.truncate((e.index - self.base_index - 1) as usize);
                        self.durable = self.durable.min(self.last_index());
                        self.discard_epoch();
                    }
                    fresh.push(e);
                }
                if !fresh.is_empty() {
                    self.storage.append(&fresh);
                    self.log.extend(fresh);
                    self.unsynced = true;
                }
                let new_commit = commit.min(match_index);
                if new_commit > self.commit {
                    self.commit = new_commit;
                    self.advance_apply(out);
                }
                let need = match_index.min(self.last_index());
                self.ack(from, RaftMsg::AppendResp { term: self.term, success: true, match_index, seq }, need, out);
            }
            RaftMsg::AppendResp { term, success, match_index, seq } => {
                if term > self.term {
                    self.become_follower(term, now, out);
                    self.set_leader(None, out);
                    return;
                }
                if self.role != Role::Leader || term != self.term {
                    return;
                }
                let Some(i) = self.progress.iter().position(|p| p.id == from) else { return };
                let last = self.last_index();
                let p = &mut self.progress[i];
                p.last_ack_ms = now;
                p.acked_seq = p.acked_seq.max(seq);
                if success {
                    if match_index > p.matched {
                        p.matched = match_index;
                    }
                    p.acked = p.acked.max(match_index);
                    if p.next <= p.matched {
                        p.next = p.matched + 1;
                    }
                    let behind = p.next <= last;
                    self.maybe_commit(out);
                    self.check_reads(out);
                    if matches!(self.transfer, Some((target, _)) if target == from) {
                        self.maybe_timeout_now(out);
                    }
                    if behind {
                        self.send_append(i, now, out, false);
                    }
                } else {
                    // A rejection that points below what this peer once acknowledged means it lost
                    // entries it had stored (for example an operating-system crash without fsync).
                    // Forget the old claim, or the leader would keep re-sending the same too-high
                    // position and the two would answer each other forever.
                    if match_index < p.matched {
                        p.matched = 0;
                    }
                    let retry = (p.matched + 1).max(p.next.min(match_index + 1));
                    // Everything sent beyond a rejected position is rejected with the same hint.
                    // Backing up once is enough: answering each of those rejections with another
                    // resend starts a parallel stream of duplicates per rejection.
                    let repeat = p.backed_up.1 != 0 && p.backed_up.0 == retry && now < p.backed_up.1 + 2 * self.cfg.heartbeat_ms;
                    if retry != p.next && !repeat {
                        p.backed_up = (retry, now);
                        p.acked = retry - 1;
                        p.next = retry;
                        self.send_append(i, now, out, false);
                    }
                }
            }
            RaftMsg::Snapshot { term, last_index, last_term, data, seq } => {
                if term < self.term {
                    out.msgs.push((from, RaftMsg::SnapshotResp { term: self.term, match_index: 0, seq }));
                    return;
                }
                self.accept_leader(from, term, now, out);
                if last_index > self.commit && self.term_at(last_index) == Some(last_term) {
                    // We already hold the snapshot's last entry, so our log agrees with the leader's
                    // up to there. Keep it and what follows: we may have acknowledged those entries,
                    // and the leader may have counted them towards a majority. The snapshot only
                    // tells us that everything up to its end is committed.
                    self.commit = last_index;
                    self.advance_apply(out);
                } else if last_index > self.commit {
                    let data = Arc::new(data);
                    self.log.clear();
                    self.base_index = last_index;
                    self.base_term = last_term;
                    self.snap_index = last_index;
                    self.snap_term = last_term;
                    self.storage.save_snapshot((last_index, last_term), (last_index, last_term), &data, &[]);
                    self.snapshot = Some(data.clone());
                    self.commit = last_index;
                    self.applied = last_index;
                    self.discard_epoch();
                    self.durable = 0;
                    self.unsynced = true;
                    out.applies.push(Apply::Snapshot(last_index, data));
                    out.events.push(RaftEvent::SnapshotInstalled { index: last_index });
                }
                self.leader_commit_seen = self.leader_commit_seen.max(last_index);
                let need = self.commit;
                self.ack(from, RaftMsg::SnapshotResp { term: self.term, match_index: self.commit, seq }, need, out);
            }
            RaftMsg::SnapshotResp { term, match_index, seq } => {
                if term > self.term {
                    self.become_follower(term, now, out);
                    self.set_leader(None, out);
                    return;
                }
                if self.role != Role::Leader || term != self.term {
                    return;
                }
                let Some(i) = self.progress.iter().position(|p| p.id == from) else { return };
                let p = &mut self.progress[i];
                p.last_ack_ms = now;
                p.acked_seq = p.acked_seq.max(seq);
                p.matched = p.matched.max(match_index);
                p.next = p.matched + 1;
                p.snap_sent_ms = 0;
                p.acked = p.matched;
                self.maybe_commit(out);
                self.check_reads(out);
                self.send_append(i, now, out, false);
            }
            RaftMsg::TimeoutNow { term } => {
                // Only from the leader we follow, in its term. No pre-vote: the leader itself asked.
                if term == self.term && self.role == Role::Follower && self.leader == Some(from) {
                    self.election_started_at.get_or_insert(now);
                    self.reset_election_deadline(now);
                    self.set_leader(None, out);
                    self.campaign(now, out, true);
                }
            }
        }
    }

    /// Common handling for a message from a leader whose term is at least ours.
    fn accept_leader(&mut self, from: NodeId, term: Term, now: u64, out: &mut Out) {
        if term > self.term || self.role != Role::Follower {
            self.become_follower(term, now, out);
        }
        self.set_leader(Some(from), out);
        self.last_leader_contact = now;
        self.election_started_at = None;
        self.reset_election_deadline(now);
    }
}
