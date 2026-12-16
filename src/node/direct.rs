//! Directory mode without the shared log in the request path (design log D84-D92).
//!
//! The instructor's model (2026-11-01): every server that gets a request bids its cost; the lowest cost
//! is then known to all, and the server that knows it is the cheapest starts planning at once, with no
//! further round to confirm the assignment. Here:
//!
//! - Bidding is as before (same cost, same 20 ms window, same winner rule), but the candidates are this
//!   server's own list of working servers, and the winner starts planning when it decides (D84).
//! - A bid that arrives after the decision is not ignored: the winner is computed again over every bid.
//!   A server that was planning and is no longer the winner stops, unless its plan is already out (D85).
//! - The planning server claims its resources (the owners decide, D78) and sends its plan straight to
//!   the client. The client middleware takes the first plan that arrives and tells every server
//!   (`Take`); a later plan gets `NotTaken` (D86). A server that already knows the outcome answers a
//!   bid with `AlreadyTaken` (D87).
//! - Each server acts on its own suspicion: it re-bids the requests of a server it suspects, leaving
//!   that server out (D88). A wrong suspicion costs duplicate work only, because the client takes one
//!   plan.
//! - The shared log only records what happened (`Started`, `Taken`), for a returning server (D90).
//! - A plan the client never takes is given up (presumed abort, D143, D150): its worker proposes
//!   `Aborted` after `take_timeout_ms`, and releases its claims only once the log accepts it. The first
//!   of `Taken` and `Aborted` for one plan wins in the log, so a late `Take` either still finds the
//!   claims held or is refused (`TakeRefused`). The request then waits for the client's retry, which
//!   starts the next attempt.
//!
//! Cloud mode keeps the path through the log in `node.rs`, unchanged.

use super::*;

/// An incident of this severity or more is critical: under overload it is refused last (design log D162).
const CRITICAL_SEVERITY: u8 = 4;

/// How long a peer's word that its queue is full is believed, and how often a server that refuses
/// requests at once repeats its own (design log D162).
const FULL_HINT_MS: u64 = 50;
const FULL_SAY_MS: u64 = 10;

/// How often the time allowed for an attempt's work doubles, attempt by attempt (design log D165).
const OVERDUE_DOUBLINGS: u32 = 3;

/// A suspected peer heard from again within this long was suspected wrongly (counted, D88).
const WRONG_SUSPICION_MS: u64 = 2_000;

/// What this server knows about one request it has not seen confirmed.
pub(super) struct DReq {
    /// The incident, from the client's multicast. A server without it does not bid.
    pub(super) spec: Option<IncidentSpec>,
    pub(super) attempts: BTreeMap<u32, DRound>,
    /// When this server first heard of the request, on its own clock.
    pub(super) first_ms: u64,
}

impl DReq {
    fn new(now: u64) -> Self {
        DReq { spec: None, attempts: BTreeMap::new(), first_ms: now }
    }
}

/// One attempt's bidding round. It stays open after the decision, until the request is confirmed.
pub(super) struct DRound {
    /// The server this attempt leaves out (the previous worker).
    pub(super) exclude: Option<NodeId>,
    pub(super) bids: BTreeMap<NodeId, BidEntry>,
    /// The servers that take part and bid nothing (design log D162), this one among them.
    pub(super) declined: BTreeSet<NodeId>,
    /// This server has taken part: it sent its bid (or could not bid) and started its window.
    pub(super) open: bool,
    pub(super) deadline: u64,
    /// When this server decided (or last changed its mind), on its own clock, and whom it believes won.
    pub(super) decided_at: Option<u64>,
    pub(super) winner: Option<NodeId>,
    /// When this server made its bid (for the bid-age measurement).
    pub(super) bid_at: Option<Instant>,
}

impl DRound {
    fn new(exclude: Option<NodeId>) -> Self {
        DRound { exclude, bids: BTreeMap::new(), declined: BTreeSet::new(), open: false, deadline: 0, decided_at: None, winner: None, bid_at: None }
    }
}

/// The plan the client took for a request.
pub(super) struct Confirmed {
    pub(super) worker: NodeId,
    pub(super) attempt: u32,
    pub(super) plan: Plan,
    pub(super) at_ms: u64,
    /// The connection of the client's `Take`, if it came from the client: refused on it if the log
    /// later accepts this plan's abort (design log D150).
    pub(super) take_reply: Option<ReplyTx>,
    /// The log has recorded this outcome. Once the log forgets it (`retain_ms`, at the same index on every
    /// replica) it is no longer listed, although this cache, on its own clock, may keep it longer (D174).
    pub(super) recorded: bool,
}

/// How this server learned the outcome of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    /// The client's `Take`.
    Client,
    /// The client's answer to this server's own late plan.
    NotTaken,
    /// A peer's answer to this server's bid.
    Peer,
    /// A `Taken` record applied from the shared log.
    Log,
}

/// The winner over every bid except the excluded server's, by the usual rule (`winner_metric`). Adding a
/// bid can only leave the winner as it was or make the new bidder the winner: the minimum of a larger
/// set is the old minimum or the new element (D85).
pub(super) fn late_winner(bids: &BTreeMap<NodeId, BidEntry>, exclude: Option<NodeId>, bucket: u32) -> Option<NodeId> {
    let valid: Vec<BidEntry> = bids.values().filter(|b| Some(b.node) != exclude).cloned().collect();
    select::winner_metric(&valid, bucket)
}

impl Node {
    /// Directory mode: the request path without the log.
    pub(super) fn direct(&self) -> bool {
        self.cfg.resources == ResourceSource::Directory
    }

    /// This server's own list of working servers: itself if it can take work, and every peer it does
    /// not suspect that has said it is ready.
    pub(super) fn working(&self) -> BTreeSet<NodeId> {
        let mut w: BTreeSet<NodeId> = self.cfg.peers.iter().map(|p| p.0).filter(|p| self.peer_ready.get(p) == Some(&true) && !self.suspected.contains_key(p)).collect();
        if self.can_serve() {
            w.insert(self.id());
        }
        w
    }

    pub(super) fn working_list(&self) -> Vec<NodeId> {
        if self.direct() {
            self.working().into_iter().collect()
        } else {
            Vec::new()
        }
    }

    pub(super) fn suspected_list(&self) -> Vec<NodeId> {
        let mut v: Vec<NodeId> = self.suspected.keys().copied().collect();
        v.sort_unstable();
        v
    }

    pub(super) fn confirmed_count(&self) -> u64 {
        self.confirmed.len() as u64
    }

    /// All retained outcomes this server can return, including snapshot-restored
    /// state. The volatile cache alone loses older rows on a snapshot restart.
    pub(super) fn confirmed_rows(&self) -> Vec<ConfirmedRow> {
        let mut known: HashMap<RequestId, ConfirmedRow> = self
            .sm
            .requests
            .iter()
            .filter_map(|(request, r)| r.done.as_ref().map(|d| (*request, ConfirmedRow { request: *request, worker: r.worker, attempt: r.attempt, plan_hash: plan_hash(&d.plan) })))
            .collect();
        // Match d_outcome's precedence, keeping any cache/log disagreement visible
        // to the cross-peer comparison rather than silently replacing the cache.
        for (request, c) in &self.confirmed {
            // Recorded, and forgotten by the log since: a server that learned it later (one that was silent
            // then) would list it after the others have forgotten it.
            if c.recorded && !self.sm.requests.contains_key(request) {
                continue;
            }
            known.insert(*request, ConfirmedRow { request: *request, worker: c.worker, attempt: c.attempt, plan_hash: plan_hash(&c.plan) });
        }
        let mut rows: Vec<ConfirmedRow> = known.into_values().collect();
        rows.sort_by_key(|r| r.request);
        rows
    }

    /// Send to a peer. The directory-mode code sends through here so that the tests can read what left.
    pub(super) fn peer_send(&mut self, to: NodeId, msg: PeerMsg) {
        #[cfg(test)]
        self.outbox.push((to, msg.clone()));
        self.net.send(to, msg);
    }

    /// The plan the client took, from this server's own record first, then from the log.
    pub(super) fn d_outcome(&self, request: RequestId) -> Option<(NodeId, u32, Plan)> {
        if let Some(c) = self.confirmed.get(&request) {
            return Some((c.worker, c.attempt, c.plan.clone()));
        }
        let rec = self.sm.requests.get(&request)?;
        rec.done.as_ref().map(|d| (rec.worker, rec.attempt, d.plan.clone()))
    }

    /// The incident behind a request: from the client's multicast in directory mode, from the log in cloud mode.
    pub(super) fn incident_spec(&self, request: RequestId) -> Option<IncidentSpec> {
        if self.direct() {
            return self.dreqs.get(&request).and_then(|d| d.spec.clone());
        }
        self.sm.incidents.get(&request).map(|i| i.spec.clone())
    }

    // -----------------------------------------------------------------------
    // Requests and bids (D84, D85)
    // -----------------------------------------------------------------------

    /// A client's request. A retry of a request whose outcome is known gets the plan the client took;
    /// a retry of one whose plan this server has sent gets that plan again; otherwise this server waits
    /// with the client and takes part in the bidding.
    pub(super) fn d_submit(&mut self, id: RequestId, spec: IncidentSpec, reply: ReplyTx) {
        if self.tracing(id) {
            let retry = self.dreqs.get(&id).is_some_and(|d| d.spec.is_some());
            self.trace(id, TraceKind::RequestIn { retry, incident: spec.clone() });
        }
        if let Some((worker, attempt, plan)) = self.d_outcome(id) {
            self.send_reply(&reply, id, OpResult::Plan { plan, worker, attempt });
            return;
        }
        // A plan being given up is not sent again (D150): the retry waits for the next attempt.
        if let Some((plan, attempt)) = self.my_jobs.get(&id).filter(|j| !j.aborting).and_then(|j| j.sent.as_ref().map(|(p, _)| (p.clone(), j.attempt))) {
            self.send_reply(&reply, id, OpResult::Plan { plan, worker: self.id(), attempt });
        }
        if self.d_refuse_new(id, &spec, &reply) {
            return;
        }
        self.add_waiter(id, reply, Some(spec.clone()));
        let now = self.clock.ms();
        // After an accepted abort the retry starts above every attempt that was given up (D150).
        let floor = self.d_highest_aborted(id).map_or(1, |a| a + 1);
        let newest = self.dreqs.get(&id).and_then(|d| d.attempts.iter().next_back().map(|(a, r)| (*a, r.winner, r.exclude)));
        let newest_dead = newest.is_some_and(|(a, w, _)| a < floor || w.is_some_and(|w| self.d_is_aborted(id, a, w)));
        let d = self.dreqs.entry(id).or_insert_with(|| DReq::new(now));
        if d.spec.is_some() {
            // A retry. Normally the bidding is under way already; but if the newest plan was given up,
            // this retry is what the request was waiting for: the next attempt starts.
            if let Some((a, _, _)) = newest.filter(|_| newest_dead) {
                self.counters.retries_after_abort += 1;
                self.d_open(id, (a + 1).max(floor), None);
            }
            return;
        }
        d.spec = Some(spec);
        // Bids that arrived before the request were kept: take part in the newest attempt they name.
        let (attempt, exclude) = newest.map_or((1, None), |(a, _, x)| (a, x));
        let (attempt, exclude) = if attempt < floor {
            self.counters.retries_after_abort += 1;
            (floor, None)
        } else {
            (attempt, exclude)
        };
        self.d_open(id, attempt, exclude);
    }

    /// Take part in an attempt's round: send this server's bid if it can bid, start the window, and
    /// decide at once if every candidate's bid is in (or the policy needs no bids).
    pub(super) fn d_open(&mut self, request: RequestId, attempt: u32, exclude: Option<NodeId>) {
        if self.is_silent() || self.d_outcome(request).is_some() {
            return;
        }
        let Some(d) = self.dreqs.get(&request) else { return };
        let Some(critical) = d.spec.as_ref().map(|s| self.d_critical(s)) else { return };
        let exclude = d.attempts.get(&attempt).map_or(exclude, |r| r.exclude);
        if d.attempts.get(&attempt).is_some_and(|r| r.open) {
            return;
        }
        let policy = self.sm.config.policy;
        let full = self.queue_full(critical);
        let bid = (policy == Policy::Metric && self.can_serve() && exclude != Some(self.id()) && !full).then(|| self.make_bid());
        let declines = policy == Policy::Metric && bid.is_none() && exclude != Some(self.id()) && self.cfg.overload != OverloadMode::Silent;
        if let Some(entry) = bid.as_ref().filter(|_| self.tracing(request)) {
            let (cost, components) = (entry.cost, self.mon.components(&self.sm.config, 0));
            self.trace(request, TraceKind::BidOut { attempt, cost, components });
        }
        let (now, me, window) = (self.clock.ms(), self.id(), self.bid_window_ms());
        let d = self.dreqs.get_mut(&request).unwrap();
        let r = d.attempts.entry(attempt).or_insert_with(|| DRound::new(exclude));
        r.open = true;
        r.deadline = now + window;
        self.counters.bid_rounds += 1;
        if declines {
            r.declined.insert(me);
            self.d_say_no_bid(request, attempt, exclude, full, critical);
        } else if let Some(entry) = bid {
            r.bid_at = Some(Instant::now());
            r.bids.insert(me, entry.clone());
            self.open_bids.insert((request, attempt));
            let msg = Bid { request, attempt, round: 0, entry, exclude };
            let peers: Vec<NodeId> = self.cfg.peers.iter().map(|p| p.0).collect();
            for peer in peers {
                self.peer_send(peer, PeerMsg::Bid(msg.clone()));
            }
        }
        self.d_try_decide(request, attempt, policy != Policy::Metric);
    }

    /// A peer's bid. A request whose outcome is known is answered with `AlreadyTaken` (D87). Otherwise
    /// the bid joins its attempt's round: before the decision it may complete the round; after it, the
    /// winner is computed again (a late bid, D85). A bid that arrives before the client's request is kept.
    pub(super) fn d_on_bid(&mut self, from: NodeId, bid: Bid) {
        // Only a server that is caught up bids, and only one with room in its queue.
        self.peer_ready.insert(from, true);
        if let Some(full) = self.peer_full.get_mut(&from) {
            full[1] = None;
            // A bid for a critical incident says nothing about room for an ordinary one.
            let ordinary = self.dreqs.get(&bid.request).and_then(|d| d.spec.as_ref()).is_some_and(|s| s.severity < CRITICAL_SEVERITY);
            if ordinary {
                full[0] = None;
            }
        }
        if let Some((worker, attempt, plan)) = self.d_outcome(bid.request) {
            self.peer_send(from, PeerMsg::AlreadyTaken { request: bid.request, worker, attempt, plan });
            self.counters.already_taken_replies += 1;
            return;
        }
        if self.sm.config.policy != Policy::Metric || self.is_silent() {
            return;
        }
        let now = self.clock.ms();
        let (request, attempt) = (bid.request, bid.attempt);
        self.trace(request, TraceKind::BidIn { attempt, from, cost: bid.entry.cost });
        let d = self.dreqs.entry(request).or_insert_with(|| DReq::new(now));
        let newest = d.attempts.keys().next_back().map_or(true, |a| attempt >= *a);
        let has_spec = d.spec.is_some();
        let r = d.attempts.entry(attempt).or_insert_with(|| DRound::new(bid.exclude));
        if Some(bid.entry.node) == r.exclude {
            // The server being replaced may not bid for its own replacement.
            return;
        }
        r.declined.remove(&bid.entry.node);
        r.bids.insert(bid.entry.node, bid.entry);
        let (open, decided) = (r.open, r.decided_at.is_some());
        if decided {
            self.counters.late_bids += 1;
            self.d_late_bid(request, attempt);
        } else if open {
            self.d_try_decide(request, attempt, false);
        } else if has_spec && newest {
            self.d_open(request, attempt, bid.exclude);
        }
    }

    /// The bids that count: not the excluded server's, and not a suspected server's.
    fn d_counted(&self, request: RequestId, attempt: u32) -> BTreeMap<NodeId, BidEntry> {
        let Some(r) = self.dreqs.get(&request).and_then(|d| d.attempts.get(&attempt)) else { return BTreeMap::new() };
        r.bids.iter().filter(|(n, _)| !self.suspected.contains_key(n)).map(|(n, b)| (*n, b.clone())).collect()
    }

    /// Decide a round once every candidate's bid is in, or when `force`d (the window has closed, or the
    /// policy needs no bids). The winner starts planning at once: no log entry is waited for (D84).
    pub(super) fn d_try_decide(&mut self, request: RequestId, attempt: u32, force: bool) {
        let me = self.id();
        let policy = self.sm.config.policy;
        let bucket = self.sm.config.bucket_micros;
        let working = self.working();
        let counted = self.d_counted(request, attempt);
        let now = self.clock.ms();
        let critical = self.dreqs.get(&request).and_then(|d| d.spec.as_ref()).is_some_and(|s| self.d_critical(s));
        let full: BTreeSet<NodeId> = working.iter().copied().filter(|n| *n != me && self.d_peer_full(*n, critical, now)).collect();
        let Some(r) = self.dreqs.get_mut(&request).and_then(|d| d.attempts.get_mut(&attempt)) else { return };
        if !r.open || r.decided_at.is_some() {
            return;
        }
        let cands: Vec<NodeId> = working.iter().copied().filter(|n| Some(*n) != r.exclude).collect();
        let winner = match policy {
            Policy::Metric => {
                // A server that bids nothing is not waited for (D162).
                let complete = cands.iter().all(|n| r.bids.contains_key(n) || r.declined.contains(n) || full.contains(n));
                if !(complete || force) {
                    return;
                }
                let winner = late_winner(&counted, r.exclude, bucket);
                let no_room = cands.iter().any(|n| r.declined.contains(n) || full.contains(n));
                if winner.is_none() && no_room && self.d_refuse_round(request, attempt) {
                    return;
                }
                winner
            }
            // The baselines exchange no bids: the winner computed from this server's own list starts.
            Policy::StaticId => select::winner_static(&cands),
            Policy::Random => select::winner_random(&cands, request, attempt),
        };
        self.open_bids.remove(&(request, attempt));
        let Some(r) = self.dreqs.get_mut(&request).and_then(|d| d.attempts.get_mut(&attempt)) else { return };
        r.decided_at = Some(now);
        r.winner = winner;
        let bid_at = r.bid_at;
        let bids = counted.iter().map(|(n, b)| (*n, b.cost)).collect();
        // The tie rule compares (cost / bucket, nonce, node): record the nonces too (as text: they are 64-bit).
        let nonces = counted.iter().map(|(n, b)| (*n, format!("{:016x}", b.nonce))).collect();
        let exclude = r.exclude;
        self.trace(request, TraceKind::Decided { attempt, winner, bids, late: false, nonces, bucket, exclude });
        if winner == Some(me) && self.can_serve() {
            self.d_start(request, attempt, bid_at);
        }
    }

    // -----------------------------------------------------------------------
    // Overload (D162)
    // -----------------------------------------------------------------------

    /// Whether `spec` may use the part of the queue kept for critical incidents.
    fn d_critical(&self, spec: &IncidentSpec) -> bool {
        self.cfg.overload == OverloadMode::Reject && spec.severity >= CRITICAL_SEVERITY
    }

    /// Whether `peer` has just said that its queue is full, and has not bid since.
    fn d_peer_full(&self, peer: NodeId, critical: bool, now: u64) -> bool {
        self.peer_full.get(&peer).and_then(|f| f[critical as usize]).is_some_and(|at| now.saturating_sub(at) <= FULL_HINT_MS)
    }

    /// Tell every peer that this server bids nothing for the attempt.
    fn d_say_no_bid(&mut self, request: RequestId, attempt: u32, exclude: Option<NodeId>, full: bool, critical: bool) {
        self.counters.no_bids += 1;
        self.full_said[critical as usize] = Some(self.clock.ms());
        let peers: Vec<NodeId> = self.cfg.peers.iter().map(|p| p.0).collect();
        for peer in peers {
            self.peer_send(peer, PeerMsg::NoBid { request, attempt, exclude, full, critical });
        }
    }

    /// A peer bids nothing for an attempt: it is not waited for. A round that is not known yet is not
    /// made for it (that the peer's queue is full is remembered for a moment instead): under overload
    /// most requests end here, and a round made for one that is refused already would stay behind.
    pub(super) fn d_on_no_bid(&mut self, from: NodeId, request: RequestId, attempt: u32, exclude: Option<NodeId>, full: bool, critical: bool) {
        let now = self.clock.ms();
        if full {
            let f = self.peer_full.entry(from).or_default();
            f[0] = Some(now);
            if critical {
                // No room even for a critical incident: none for any.
                f[1] = Some(now);
            }
        }
        if self.sm.config.policy != Policy::Metric || self.is_silent() {
            return;
        }
        let Some(d) = self.dreqs.get_mut(&request) else { return };
        let newest = d.attempts.keys().next_back().map_or(true, |a| attempt >= *a);
        let has_spec = d.spec.is_some();
        let r = match d.attempts.get_mut(&attempt) {
            Some(r) => r,
            // The peer leaves a server out that this one has not suspected yet: the same round here.
            None if has_spec && newest => d.attempts.entry(attempt).or_insert_with(|| DRound::new(exclude)),
            None => return,
        };
        if r.bids.contains_key(&from) || r.decided_at.is_some() {
            return;
        }
        r.declined.insert(from);
        if r.open {
            self.d_try_decide(request, attempt, false);
        } else if has_spec && newest {
            self.d_open(request, attempt, exclude);
        }
    }

    /// The moment a client should wait before it asks again: about the time this server's queue takes.
    fn d_retry_after_ms(&self) -> u32 {
        (self.mon.queue_len() as u64 * self.mon.service_us() / self.cfg.workers.max(1) as u64 / 1_000).clamp(100, 2_000) as u32
    }

    fn d_send_busy(&mut self, id: RequestId, reply: &ReplyTx) {
        if self.is_silent() {
            return;
        }
        self.counters.busy_replies += 1;
        self.stats.add(MsgClass::ClientOut, 0);
        let _ = reply.send(NodeReply::Busy { request: id, node: self.id(), retry_after_ms: self.d_retry_after_ms() });
    }

    /// Nothing is under way for `id` here: no outcome, no plan being made, and no bid known.
    fn d_unknown(&self, id: RequestId) -> bool {
        !self.my_jobs.contains_key(&id)
            && !self.claiming.contains_key(&id)
            && self.dreqs.get(&id).map_or(true, |d| d.spec.is_none() && d.attempts.values().all(|r| r.bids.is_empty() && r.winner.is_none()))
            && self.d_highest_aborted(id).is_none()
    }

    /// A new request while this server's queue and every other working server's are known to be full:
    /// refused at once, without a round. The peers are told now and then, so that they know it too.
    fn d_refuse_new(&mut self, id: RequestId, spec: &IncidentSpec, reply: &ReplyTx) -> bool {
        if self.cfg.overload != OverloadMode::Reject || self.sm.config.policy != Policy::Metric || !self.can_serve() {
            return false;
        }
        let (critical, now, me) = (self.d_critical(spec), self.clock.ms(), self.id());
        if !self.queue_full(critical) || !self.d_unknown(id) {
            return false;
        }
        if !self.working().iter().all(|n| *n == me || self.d_peer_full(*n, critical, now)) {
            return false;
        }
        self.dreqs.remove(&id);
        if self.full_said[critical as usize].map_or(true, |at| now.saturating_sub(at) >= FULL_SAY_MS) {
            self.d_say_no_bid(id, 1, None, true, critical);
        }
        self.counters.busy_at_once += 1;
        self.d_send_busy(id, reply);
        true
    }

    /// A new request that waited too long in the event queue: refused instead of planned late.
    pub(super) fn d_refuse_stale(&mut self, id: RequestId, reply: &ReplyTx) -> bool {
        if !self.direct() || self.cfg.overload != OverloadMode::Reject || self.d_outcome(id).is_some() || !self.d_unknown(id) {
            return false;
        }
        self.counters.busy_at_once += 1;
        self.d_send_busy(id, reply);
        true
    }

    /// Nobody bids for this attempt, and a server said it has no room: the clients that wait here are told
    /// `Busy`, and nothing more is done until one of them asks again. False if this server has a plan of
    /// the request under way after all (then the round is decided, without a winner, as before).
    fn d_refuse_round(&mut self, request: RequestId, attempt: u32) -> bool {
        if self.cfg.overload != OverloadMode::Reject || self.my_jobs.contains_key(&request) || self.claiming.contains_key(&request) {
            return false;
        }
        if let Some(w) = self.waiters.remove(&request) {
            for r in &w.replies {
                self.d_send_busy(request, r);
            }
        }
        let fresh = self.d_highest_aborted(request).is_none();
        let Some(d) = self.dreqs.get_mut(&request) else { return true };
        if fresh && d.attempts.values().all(|r| r.bids.is_empty() && r.winner.is_none()) {
            self.dreqs.remove(&request);
        } else {
            // An earlier attempt had a winner, whose plan may still come: its record stays, and the
            // retry bids for this attempt again.
            d.spec = None;
            let exclude = d.attempts.get(&attempt).and_then(|r| r.exclude);
            d.attempts.insert(attempt, DRound::new(exclude));
        }
        true
    }

    /// A bid for a round this server has decided already: the winner is computed again over every bid
    /// now known. If this server believed it had won and no longer does, it stops, unless its plan has
    /// been sent to the client already (then the client decides) (D85).
    pub(super) fn d_late_bid(&mut self, request: RequestId, attempt: u32) {
        let me = self.id();
        let bucket = self.sm.config.bucket_micros;
        let counted = self.d_counted(request, attempt);
        let now = self.clock.ms();
        let Some(r) = self.dreqs.get_mut(&request).and_then(|d| d.attempts.get_mut(&attempt)) else { return };
        let new = late_winner(&counted, r.exclude, bucket);
        if new == r.winner {
            return;
        }
        let old = r.winner;
        r.winner = new;
        // The new winner has only just started: its time for overdue work counts from now.
        r.decided_at = Some(now);
        let bids = counted.iter().map(|(n, b)| (*n, b.cost)).collect();
        let nonces = counted.iter().map(|(n, b)| (*n, format!("{:016x}", b.nonce))).collect();
        let exclude = r.exclude;
        self.trace(request, TraceKind::Decided { attempt, winner: new, bids, late: true, nonces, bucket, exclude });
        if old == Some(me) && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_none()) {
            self.counters.late_bid_stops += 1;
            self.log.write("late_bid_stop", serde_json::json!({ "request": request.to_string(), "attempt": attempt, "winner": new }));
            self.d_stop(request, "late_bid");
        }
    }

    /// This server won `attempt`: plan it now. One job per request: an unsent plan of another attempt is
    /// replaced; a plan already sent stays (the client decides), and this attempt is not started.
    pub(super) fn d_start(&mut self, request: RequestId, attempt: u32, bid_at: Option<Instant>) {
        if self.d_highest_aborted(request).is_some_and(|a| attempt <= a) {
            // A plan of this attempt or a later one was given up: the client has gone or will retry,
            // and its retry starts above it (D150). Nothing to plan.
            return;
        }
        if let Some(job) = self.my_jobs.get(&request) {
            if job.attempt == attempt || job.sent.is_some() {
                return;
            }
            self.d_stop(request, "replaced");
        }
        self.trace(request, TraceKind::PlanStart { attempt });
        self.enqueue(request, attempt, bid_at);
        if self.cfg.record == RecordMode::Background {
            if let Some(incident) = self.incident_spec(request) {
                self.submit(CmdKind::Started { request, attempt, worker: self.id(), incident });
            }
        }
    }

    /// Stop working on `request`: a queued job is skipped when its turn comes, a running one is cancelled
    /// (D91), and the claims of its plan are released.
    pub(super) fn d_stop(&mut self, request: RequestId, why: &str) {
        if let Some(job) = self.my_jobs.remove(&request) {
            job.cancel.store(true, Ordering::Relaxed);
        }
        self.replans.retain(|(_, r, _)| *r != request);
        if self.claiming.contains_key(&request) {
            self.log.write("claims_released", serde_json::json!({ "request": request.to_string(), "why": why }));
            let now = self.clock.ms();
            self.close_round(request, now);
        }
    }

    /// Decide every round whose window has closed.
    pub(super) fn d_scan(&mut self, now: u64) {
        let due: Vec<(RequestId, u32)> =
            self.dreqs.iter().flat_map(|(id, d)| d.attempts.iter().filter(|(_, r)| r.open && r.decided_at.is_none() && now >= r.deadline).map(move |(a, _)| (*id, *a))).collect();
        for (id, attempt) in due {
            self.d_try_decide(id, attempt, true);
        }
    }

    // -----------------------------------------------------------------------
    // The plan goes to the client, which takes one (D86, D87)
    // -----------------------------------------------------------------------

    /// The plan is ready and every resource in it is held: it goes straight to the client's waiting
    /// connections. Only the planning server sends a plan; every server keeps its waiters until the
    /// request is confirmed.
    pub(super) fn d_send_plan(&mut self, request: RequestId, attempt: u32, plan: Plan, claimed: Vec<ResourceRef>) {
        let (me, now) = (self.id(), self.clock.ms());
        let Some(job) = self.my_jobs.get_mut(&request).filter(|j| j.attempt == attempt) else { return };
        job.sent = Some((plan.clone(), claimed));
        job.sent_at = now;
        self.trace(request, TraceKind::PlanSent { attempt, plan: plan.clone() });
        let result = OpResult::Plan { plan, worker: me, attempt };
        if let Some(w) = self.waiters.get(&request) {
            for r in &w.replies {
                self.send_reply(r, request, result.clone());
            }
        }
    }

    /// This server learns which plan the client took. It records it and stops waiting; the taken worker
    /// keeps the leases its plan holds (they run out at the owners), every other server stops planning
    /// the request and releases its claims (D86). The outcome goes into the log in the background (D90).
    pub(super) fn d_confirm(&mut self, request: RequestId, worker: NodeId, attempt: u32, plan: Plan, source: Source) {
        let now = self.clock.ms();
        if source != Source::Log {
            // A plan given up is never confirmed (the log refuses its `Taken` too), and a report that the
            // client took a plan this server is giving up goes to the log to decide (D150).
            if self.d_is_aborted(request, attempt, worker) || self.d_aborting_take(request, worker, attempt, &plan) {
                return;
            }
        }
        if let Some(c) = self.confirmed.get(&request) {
            if (c.worker, c.attempt) != (worker, attempt) || c.plan != plan {
                // The client is the only decider, so this would be a bug.
                self.log.write(
                    "outcome_conflict",
                    serde_json::json!({ "request": request.to_string(), "have": [c.worker, c.attempt], "got": [worker, attempt], "source": format!("{source:?}") }),
                );
            }
            return;
        }
        self.confirmed.insert(request, Confirmed { worker, attempt, plan: plan.clone(), at_ms: now, take_reply: None, recorded: source == Source::Log });
        self.waiters.remove(&request);
        self.dreqs.remove(&request);
        let me = self.id();
        let taken_here = worker == me && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_some());
        if taken_here {
            let job = self.my_jobs.remove(&request).unwrap();
            // `Take`s that waited while this plan was being given up: the log chose the `Take` (D150).
            for r in &job.late_takes {
                let _ = r.send(NodeReply::TakeAck { request });
            }
            if job.aborting {
                self.log.write("abort_overruled", serde_json::json!({ "request": request.to_string(), "attempt": attempt }));
            }
            let claimed = job.sent.map(|(_, c)| c).unwrap_or_default();
            self.d_keep_claims(request, attempt, now);
            if self.cfg.record == RecordMode::Background && source != Source::Log {
                self.submit(CmdKind::Taken { request, attempt, worker, plan, claimed });
            }
            return;
        }
        if self.my_jobs.contains_key(&request) || self.claiming.contains_key(&request) {
            self.claim_counters.not_accepted += 1;
        }
        self.d_stop(request, "taken_elsewhere");
        // The taken worker records the outcome; the others only if it has not been applied after a while.
        if self.cfg.record == RecordMode::Background && source != Source::Log {
            let due = now + RANK_DELAY_MS * (1 + rank(request, me, &self.sm.nodes) as u64);
            self.delayed.push((due, request, Delayed::Taken { worker, attempt, plan }));
        }
    }

    /// The taken worker keeps the leases of its plan's claims: the round is kept until they end, so that
    /// a repeated grant is left alone. A `Take` after this server's count of the lease has run out is
    /// counted as a late acceptance.
    fn d_keep_claims(&mut self, request: RequestId, attempt: u32, now: u64) {
        let Some(c) = self.claiming.get(&request) else { return };
        if c.round.attempt != attempt {
            self.close_round(request, now);
            return;
        }
        let c = self.claiming.remove(&request).unwrap();
        let until = c.round.held_until().unwrap_or(0);
        if now >= until {
            self.claim_counters.late_acceptances += 1;
            self.log.write("late_take", serde_json::json!({ "request": request.to_string(), "late_ms": now - until }));
        }
        self.closed_rounds.push((until.max(now) + self.sm.config.lease_ms, c.round));
    }

    // -----------------------------------------------------------------------
    // Failure without agreement (D88)
    // -----------------------------------------------------------------------

    /// The periodic jobs of directory mode: suspicion, overdue work, and forgetting old records.
    pub(super) fn d_duties(&mut self, now: u64) {
        // A peer this node has heard nothing from (not even `Alive`) for `suspect_ms` is suspected, on
        // this node's own judgement: nothing is agreed. A suspicion can be wrong; it ends when the peer
        // is heard from again.
        let peers: Vec<NodeId> = self.cfg.peers.iter().map(|p| p.0).collect();
        for p in peers {
            if self.suspected.contains_key(&p) {
                continue;
            }
            let quiet = now.saturating_sub(self.last_heard.get(&p).copied().unwrap_or(self.rejoined_at));
            if quiet > self.cfg.suspect_ms {
                self.d_suspect(p, now, quiet);
            }
        }
        self.d_overdue(now);
        let ttl = WAITER_TTL_MS;
        self.dreqs.retain(|_, d| now.saturating_sub(d.first_ms) < ttl);
        // Rounds that ended without a decision here (the outcome became known first).
        let dreqs = &self.dreqs;
        self.open_bids.retain(|(id, a)| dreqs.get(id).and_then(|d| d.attempts.get(a)).is_some_and(|r| r.decided_at.is_none()));
        // A plan that was sent and never confirmed (the client stopped, D92) is forgotten with its
        // request, and so is its claim round: otherwise its resources would look busy to the planner.
        let forgotten: Vec<RequestId> = self.my_jobs.iter().filter(|(id, j)| j.sent.is_some() && !self.dreqs.contains_key(id)).map(|(id, _)| *id).collect();
        for request in forgotten {
            self.d_stop(request, "never_confirmed");
        }
        let retain = self.sm.config.retain_ms;
        self.confirmed.retain(|_, c| now.saturating_sub(c.at_ms) < retain);
        self.aborted_here.retain(|_, (_, at)| now.saturating_sub(*at) < retain);
        // Presumed abort (D150): a plan sent and not taken within the timeout is given up, unless an
        // answer about it has arrived and waits in the queue (D157).
        let timeout = self.cfg.take_timeout_ms;
        if timeout > 0 {
            let due: Vec<RequestId> =
                self.my_jobs.iter().filter(|(_, j)| j.sent.is_some() && !j.aborting && now.saturating_sub(j.sent_at) >= timeout).map(|(id, _)| *id).collect();
            for request in due {
                if self.answers_waiting.contains(&request) {
                    self.counters.aborts_deferred += 1;
                    continue;
                }
                self.d_abort(request, now);
            }
        }
    }

    /// Whether a plan of this server's is due to be given up (the event loop then looks at its queue).
    pub(super) fn d_abort_due(&self, now: u64) -> bool {
        let timeout = self.cfg.take_timeout_ms;
        timeout > 0 && self.my_jobs.values().any(|j| j.sent.is_some() && !j.aborting && now.saturating_sub(j.sent_at) >= timeout)
    }

    // -----------------------------------------------------------------------
    // A plan that is never taken: presumed abort (D143, D150)
    // -----------------------------------------------------------------------

    /// Whether `(attempt, worker)`'s plan for `request` was given up: accepted in the log, or given up
    /// here without the log (`--record off`).
    pub(super) fn d_is_aborted(&self, request: RequestId, attempt: u32, worker: NodeId) -> bool {
        self.sm.is_aborted(request, attempt, worker) || self.aborted_here.get(&request).is_some_and(|(p, _)| p.contains(&(attempt, worker)))
    }

    /// The highest attempt of `request` with a plan given up, as far as this server knows.
    pub(super) fn d_highest_aborted(&self, request: RequestId) -> Option<u32> {
        let here = self.aborted_here.get(&request).and_then(|(p, _)| p.iter().map(|(a, _)| *a).max());
        self.sm.highest_aborted(request).max(here)
    }

    /// No `Take` came for this server's plan in time: give it up. With the log on, `Aborted` is proposed
    /// and the claims stay held until the log accepts it (`d_on_aborted`), so that a `Take` that wins the
    /// race in the log still finds them held. With `--record off` there is nobody to decide the race, and
    /// the claims are released at once.
    pub(super) fn d_abort(&mut self, request: RequestId, now: u64) {
        let me = self.id();
        let Some(job) = self.my_jobs.get_mut(&request) else { return };
        job.aborting = true;
        let (attempt, waited) = (job.attempt, now.saturating_sub(job.sent_at));
        self.counters.presumed_aborts += 1;
        self.log.write("presumed_abort", serde_json::json!({ "request": request.to_string(), "attempt": attempt, "waited_ms": waited }));
        if self.cfg.record == RecordMode::Background {
            self.submit(CmdKind::Aborted { request, attempt, worker: me });
        } else {
            self.aborted_here.entry(request).or_insert_with(|| (BTreeSet::new(), now)).0.insert((attempt, me));
            self.d_release_aborted(request, now);
        }
    }

    /// Release a given-up plan: its claims go back to their owners, and every `Take` that waited for the
    /// log's decision is refused.
    fn d_release_aborted(&mut self, request: RequestId, now: u64) {
        let Some(job) = self.my_jobs.get_mut(&request) else { return };
        let (late, sent_at) = (std::mem::take(&mut job.late_takes), job.sent_at);
        let (attempt, worker) = (job.attempt, self.id());
        for r in &late {
            let _ = r.send(NodeReply::TakeRefused { request, worker, attempt });
        }
        self.counters.takes_refused += late.len() as u64;
        self.counters.aborts_released += 1;
        self.counters.abort_release_ms += now.saturating_sub(sent_at);
        self.d_stop(request, "presumed_abort");
    }

    /// A report that the client took `(worker, attempt)`'s plan, for a plan this server is giving up:
    /// `Taken` is proposed (once) and the log decides between it and the abort. Returns whether the
    /// report was such a one.
    fn d_aborting_take(&mut self, request: RequestId, worker: NodeId, attempt: u32, plan: &Plan) -> bool {
        if worker != self.id() {
            return false;
        }
        let Some(job) = self.my_jobs.get_mut(&request).filter(|j| j.attempt == attempt && j.aborting) else { return false };
        if !job.take_proposed {
            job.take_proposed = true;
            let claimed = job.sent.as_ref().map(|(_, c)| c.clone()).unwrap_or_default();
            self.log.write("late_take_races_abort", serde_json::json!({ "request": request.to_string(), "attempt": attempt }));
            self.submit(CmdKind::Taken { request, attempt, worker, plan: plan.clone(), claimed });
        }
        true
    }

    /// The client's `Take` (directory mode). A plan given up is refused; a plan this server is giving up
    /// waits for the log's decision; anything else is acknowledged and confirmed (D86).
    pub(super) fn d_take(&mut self, request: RequestId, worker: NodeId, attempt: u32, plan: Plan, reply: ReplyTx) {
        if self.d_is_aborted(request, attempt, worker) {
            self.counters.takes_refused += 1;
            self.log.write("late_take_refused", serde_json::json!({ "request": request.to_string(), "worker": worker, "attempt": attempt }));
            let _ = reply.send(NodeReply::TakeRefused { request, worker, attempt });
            return;
        }
        if self.d_aborting_take(request, worker, attempt, &plan) {
            if let Some(job) = self.my_jobs.get_mut(&request) {
                job.late_takes.push(reply);
            }
            return;
        }
        self.stats.add(MsgClass::ClientOut, 0);
        let _ = reply.send(NodeReply::TakeAck { request });
        self.d_confirm(request, worker, attempt, plan, Source::Client);
        if let Some(c) = self.confirmed.get_mut(&request).filter(|c| (c.worker, c.attempt) == (worker, attempt)) {
            c.take_reply = Some(reply);
        }
    }

    /// An `Aborted` record was applied. Accepted: the worker releases its claims and refuses the `Take`s
    /// that waited; a server that had confirmed the plan from an early `Take` (it had not heard of the
    /// abort) forgets that and refuses the `Take` on the client's connection; nobody re-bids the request,
    /// which waits for the client's retry. Not accepted (`Stale`): a plan was taken first, and its `Taken`
    /// has done the rest.
    pub(super) fn d_on_aborted(&mut self, request: RequestId, attempt: u32, worker: NodeId, outcome: Outcome) {
        let me = self.id();
        if outcome != Outcome::Ok {
            if worker == me && outcome == Outcome::Stale {
                self.counters.aborts_overruled += 1;
            }
            return;
        }
        let now = self.clock.ms();
        if worker == me && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt) {
            self.d_release_aborted(request, now);
        }
        if self.confirmed.get(&request).is_some_and(|c| (c.worker, c.attempt) == (worker, attempt)) {
            let c = self.confirmed.remove(&request).unwrap();
            if let Some(r) = c.take_reply {
                self.counters.takes_refused += 1;
                let _ = r.send(NodeReply::TakeRefused { request, worker, attempt });
            }
            self.log.write("confirm_undone", serde_json::json!({ "request": request.to_string(), "worker": worker, "attempt": attempt }));
        }
        self.delayed.retain(|d| !(d.1 == request && matches!(&d.2, Delayed::Taken { worker: w, attempt: a, .. } if (*w, *a) == (worker, attempt))));
        self.log.write("abort_applied", serde_json::json!({ "request": request.to_string(), "worker": worker, "attempt": attempt }));
    }

    /// Suspect `peer`: it is no longer a candidate, the requests it is believed to be working on are bid
    /// again without it, and the suspicion is written to the log as a record (`MarkIneligible`, which
    /// nobody waits for; it keeps `rm-ctl status` and the fault-injection rule working).
    pub(super) fn d_suspect(&mut self, peer: NodeId, now: u64, quiet: u64) {
        self.suspected.insert(peer, now);
        // When it returns it counts again only once it says it is ready.
        self.peer_ready.insert(peer, false);
        self.log.write("suspect", serde_json::json!({ "peer": peer, "quiet_ms": quiet }));
        if self.sm.is_eligible(peer) {
            self.submit(CmdKind::MarkIneligible { node: peer });
        }
        let rebid = self.d_rebid_worker(peer);
        self.trace_system(TraceKind::Suspect { peer, quiet_ms: quiet, rebid: rebid as u32 });
    }

    /// Bid again, as attempt + 1 leaving `x` out, every unconfirmed request whose newest attempt this
    /// server believes `x` won.
    pub(super) fn d_rebid_worker(&mut self, x: NodeId) -> usize {
        let targets: Vec<(RequestId, u32)> = self
            .dreqs
            .iter()
            .filter(|(_, d)| d.spec.is_some())
            .filter_map(|(id, d)| {
                let (a, r) = d.attempts.iter().next_back()?;
                // A plan given up is not bid again: the request waits for the client's retry (D150).
                (r.decided_at.is_some() && r.winner == Some(x) && !self.d_is_aborted(*id, *a, x)).then_some((*id, *a))
            })
            .collect();
        let mut rebid = 0;
        for (request, attempt) in targets {
            if self.d_outcome(request).is_some() {
                continue;
            }
            self.counters.rebids_after_suspicion += 1;
            // Which request a silent server's failure interrupted, and who continues it (tools/failover_ids.py).
            self.log.write("rebid", serde_json::json!({ "request": request.to_string(), "attempt": attempt + 1, "without": x, "why": "suspect" }));
            self.d_open(request, attempt + 1, Some(x));
            rebid += 1;
        }
        rebid
    }

    /// A message from `peer`: if it was suspected, the suspicion ends (wrong if it was recent).
    pub(super) fn d_heard(&mut self, peer: NodeId, now: u64) {
        let Some(since) = self.suspected.remove(&peer) else { return };
        let after = now.saturating_sub(since);
        let wrong = after < WRONG_SUSPICION_MS;
        if wrong {
            self.counters.wrong_suspicions += 1;
        }
        self.log.write("unsuspect", serde_json::json!({ "peer": peer, "after_ms": after, "wrong": wrong }));
        self.trace_system(TraceKind::Heard { peer, after_ms: after, wrong });
    }

    /// Work that another server won and that is not confirmed after `work_timeout_ms` (on this server's
    /// clock, from its decision) is bid again without that server; twice that for the second attempt, and so
    /// on up to eight times. Without the doubling a request whose client is gone and whose owners cannot be
    /// reached is planned for ever: each attempt takes longer to be given up than the timeout, and the next
    /// is opened before that (found in the demo on the lab PCs, design log D165). A crashed worker is not
    /// waited for here: its silence is noticed first (D88). A round nobody could win (no bids at all) is
    /// opened again after `assign_timeout_ms`.
    fn d_overdue(&mut self, now: u64) {
        let (timeout, nobody, me) = (self.sm.config.work_timeout_ms, self.cfg.assign_timeout_ms, self.id());
        let targets: Vec<(RequestId, u32, Option<NodeId>)> = self
            .dreqs
            .iter()
            .filter(|(_, d)| d.spec.is_some())
            .filter_map(|(id, d)| {
                let (a, r) = d.attempts.iter().next_back()?;
                let age = now.saturating_sub(r.decided_at?);
                if r.winner.is_some_and(|w| self.d_is_aborted(*id, *a, w)) {
                    // Given up, not overdue: the request waits for the client's retry (D150).
                    return None;
                }
                match r.winner {
                    Some(w) if w != me && age >= timeout << (a.saturating_sub(1)).min(OVERDUE_DOUBLINGS) => Some((*id, *a, Some(w))),
                    None if age >= nobody => Some((*id, *a, r.exclude)),
                    _ => None,
                }
            })
            .collect();
        for (request, attempt, exclude) in targets {
            if self.d_outcome(request).is_none() {
                self.log.write("rebid", serde_json::json!({ "request": request.to_string(), "attempt": attempt + 1, "without": exclude, "why": "overdue" }));
                self.d_open(request, attempt + 1, exclude);
            }
        }
    }
}

/// The request a queued answer about a plan is for: the client's `Take` or `NotTaken`, or a peer's
/// `AlreadyTaken` (design log D157).
pub(super) fn answer_for(ev: &Event) -> Option<RequestId> {
    match ev {
        Event::Take { request, .. } | Event::NotTaken { request, .. } | Event::Peer(_, PeerMsg::AlreadyTaken { request, .. }) => Some(*request),
        _ => None,
    }
}

/// A fingerprint of a plan, to compare copies held by different servers.
pub(super) fn plan_hash(plan: &Plan) -> u64 {
    crate::util::fnv64(&bincode::serialize(plan).expect("a plan serializes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::claim::ClaimTable;
    use crate::directory::msg::{Caps, Claimer, ResourceItem, Role, Row, Update};
    use crate::directory::owner::Owner;
    use crate::select::COST_ONE;
    use tokio::sync::mpsc::UnboundedReceiver;

    const R: RequestId = RequestId { client: 7, seq: 1 };
    const PUMP: ResourceRef = ResourceRef { owner: 40, item: 0 };

    fn incident() -> IncidentSpec {
        IncidentSpec { reporter: 1, category: Category::Flooding, zone: 3, severity: 2, created_ms: 0, ttl_ms: 60_000 }
    }

    fn pump_row() -> Row {
        let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true };
        Row { id: 40, incarnation: 1, version: 1, role: Role::Resource, zone: 3, caps: Caps::kind(ResourceKind::Pump), addr: "127.0.0.1:1".into(), resources: vec![item], subscribed: vec![] }
    }

    /// A ready directory-mode node with two peers it cannot reach (but has heard are ready), a settled
    /// copy holding one pump (owner 40), and no planner pool: jobs land on the returned channel.
    fn direct_node(name: &str, id: NodeId) -> (Node, std::sync::mpsc::Receiver<Job>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("rm-direct-{name}-{id}-{}", now_us()));
        let peers: Vec<(NodeId, String)> = (1..=3u8).filter(|p| *p != id).map(|p| (p, "127.0.0.1:1".to_string())).collect();
        let mut cfg = NodeConfig::new(id, peers.clone(), dir.clone());
        cfg.fsync = false;
        cfg.resources = ResourceSource::Directory;
        cfg.dir_heartbeat_ms = 0;
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let (job_tx, jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (mut node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        node.ready = true;
        for (p, _) in &peers {
            node.peer_ready.insert(*p, true);
        }
        let now = node.clock.ms();
        node.dir.apply(&Update::Publish(pump_row()), now);
        (node, jobs, dir)
    }

    /// Found in the lab campaign (D160): for the heartbeat after a silence a returning server told its peers
    /// that it was ready while its directory copy was still filling. It bid on nothing, so every request
    /// of those two seconds waited the whole bid window for it.
    #[tokio::test]
    async fn a_returning_server_is_no_candidate_until_its_directory_copy_has_settled() {
        let (mut node, _jobs, dir) = direct_node("serving", 1);
        let alive = |node: &mut Node| {
            node.out.msgs.clear();
            std::thread::sleep(Duration::from_millis(60));
            node.on_tick();
            let said: Vec<bool> = node.out.msgs.iter().filter_map(|(_, m)| if let PaxosMsg::Alive { ready, .. } = m { Some(*ready) } else { None }).collect();
            assert!(!said.is_empty(), "an Alive is due every 50 ms");
            said
        };
        assert!(alive(&mut node).into_iter().all(|r| r));
        // Caught up with the log at once, and its copy of the directory behind for one heartbeat.
        node.begin_silence(0);
        node.on_tick();
        node.ready = true;
        node.dir.mark_behind(node.clock.ms() + 400);
        assert!(!alive(&mut node).into_iter().any(|r| r), "it can take no work yet, and says so");
        assert!(node.paxos.is_active(), "it takes part in the log all the same");
        std::thread::sleep(Duration::from_millis(400));
        assert!(alive(&mut node).into_iter().all(|r| r), "settled: a candidate again");
        let _ = std::fs::remove_dir_all(dir);
    }

    fn submit(node: &mut Node, id: RequestId) -> UnboundedReceiver<NodeReply> {
        let (tx, rx) = mpsc::unbounded_channel();
        node.on_event(Event::Client { id, op: ClientOp::SubmitIncident(incident()), reply: tx });
        rx
    }

    fn bid(from: NodeId, attempt: u32, cost: u32, exclude: Option<NodeId>) -> Event {
        Event::Peer(from, PeerMsg::Bid(Bid { request: R, attempt, round: 0, entry: BidEntry { node: from, cost, sample_version: 0, nonce: 0 }, exclude }))
    }

    /// The bids this node sent for `(R, attempt)`, as `(to, exclude)`.
    fn bids_sent(node: &Node, attempt: u32) -> Vec<(NodeId, Option<NodeId>)> {
        node.outbox.iter().filter_map(|(to, m)| if let PeerMsg::Bid(b) = m { (b.request == R && b.attempt == attempt).then_some((*to, b.exclude)) } else { None }).collect()
    }

    fn round(node: &Node, attempt: u32) -> &DRound {
        &node.dreqs[&R].attempts[&attempt]
    }

    fn take(request: RequestId, worker: NodeId, attempt: u32, plan: Plan) -> (Event, UnboundedReceiver<NodeReply>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Event::Take { request, worker, attempt, plan, reply: tx }, rx)
    }

    /// This node wins R alone (the window closed), plans it with the pump and claims it. The claim's
    /// answer is up to the test. Returns the reply channel of the client's request.
    fn win_and_claim(node: &mut Node, jobs: &std::sync::mpsc::Receiver<Job>) -> UnboundedReceiver<NodeReply> {
        let rx = submit(node, R);
        node.d_try_decide(R, 1, true);
        assert_eq!(round(node, 1).winner, Some(node.id()));
        let job = jobs.try_recv().expect("the winner starts at once");
        let input = node.job_input(job.request, job.attempt).expect("still this node's");
        let pump = input.view.resources.iter().find(|r| r.kind == ResourceKind::Pump).expect("the pump is in the view");
        let item = PlanItem { resource: pump.id, version: pump.version, kind: ResourceKind::Pump, zone: 3, eta: 1 };
        node.on_job_done(R, job.attempt, Plan { items: vec![item], ..Plan::default() }, 1);
        assert_eq!(node.claim_counters.rounds, 1, "the plan's resource is claimed");
        rx
    }

    fn granted(attempt: u32, lease_ms: u64) -> Event {
        Event::Claim(ClaimMsg::Granted { item: PUMP, request: R, attempt, plan: 1, lease_ms, version: 2 })
    }

    fn plan_reply(rx: &mut UnboundedReceiver<NodeReply>) -> Option<(NodeId, u32, Plan)> {
        while let Ok(m) = rx.try_recv() {
            if let NodeReply::Response { result: OpResult::Plan { plan, worker, attempt }, .. } = m {
                return Some((worker, attempt, plan));
            }
        }
        None
    }

    fn logged(node: &Node, f: impl Fn(&CmdKind) -> bool) -> usize {
        node.pending.values().filter(|p| f(&p.cmd.kind)).count()
    }

    // ----- D84: the winner starts at once -----

    #[tokio::test]
    async fn the_winner_starts_planning_without_any_log_entry() {
        let (mut node, jobs, dir) = direct_node("starts", 1);
        let _rx = submit(&mut node, R);
        assert_eq!(bids_sent(&node, 1), vec![(2, None), (3, None)], "node 1 bids to both peers");
        assert!(jobs.try_recv().is_err(), "it waits for the others' bids");
        node.on_event(bid(2, 1, COST_ONE, None));
        node.on_event(bid(3, 1, COST_ONE, None));
        let job = jobs.try_recv().expect("every bid is in and node 1 is the cheapest: it starts");
        assert_eq!((job.request, job.attempt), (R, 1));
        assert_eq!(node.paxos.applied_index(), 0, "nothing was applied from the log");
        assert_eq!(logged(&node, |k| matches!(k, CmdKind::Assign { .. } | CmdKind::Reassign { .. } | CmdKind::CompleteClaimed { .. })), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn bids_that_arrive_before_the_request_are_kept() {
        let (mut node, jobs, dir) = direct_node("early", 1);
        node.on_event(bid(2, 1, COST_ONE, None));
        node.on_event(bid(3, 1, COST_ONE, None));
        assert!(!round(&node, 1).open && bids_sent(&node, 1).is_empty(), "no bid without the incident");
        let _rx = submit(&mut node, R);
        assert!(round(&node, 1).decided_at.is_some(), "the early bids complete the round at once");
        assert!(jobs.try_recv().is_ok());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_baseline_policy_starts_the_winner_from_its_own_list() {
        let (mut n3, jobs3, d3) = direct_node("static", 3);
        n3.sm.config.policy = Policy::StaticId;
        let _rx = submit(&mut n3, R);
        assert!(jobs3.try_recv().is_ok(), "the highest ID on node 3's list is node 3");
        assert!(bids_sent(&n3, 1).is_empty(), "the baselines send no bids");
        let (mut n1, jobs1, d1) = direct_node("static", 1);
        n1.sm.config.policy = Policy::StaticId;
        n1.suspected.insert(3, n1.clock.ms());
        let _rx = submit(&mut n1, R);
        assert_eq!(round(&n1, 1).winner, Some(2), "node 1 suspects node 3, so node 2 heads its list");
        assert!(jobs1.try_recv().is_err());
        let _ = std::fs::remove_dir_all(d1);
        let _ = std::fs::remove_dir_all(d3);
    }

    // ----- D85: late bids -----

    #[tokio::test]
    async fn a_cheaper_late_bid_stops_a_queued_job() {
        let (mut node, jobs, dir) = direct_node("late-queued", 1);
        let _rx = submit(&mut node, R);
        node.d_try_decide(R, 1, true);
        let job = jobs.try_recv().expect("node 1 decided alone and started");
        node.on_event(bid(2, 1, 0, None));
        assert_eq!((node.counters.late_bids, node.counters.late_bid_stops), (1, 1));
        assert_eq!(round(&node, 1).winner, Some(2));
        assert!(job.cancel.load(Ordering::Relaxed), "the job is marked stopped");
        assert!(node.job_input(R, 1).is_none(), "and is skipped when its turn comes");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_cheaper_late_bid_stops_a_running_job() {
        let (mut node, jobs, dir) = direct_node("late-running", 1);
        let _rx = submit(&mut node, R);
        node.d_try_decide(R, 1, true);
        let job = jobs.try_recv().unwrap();
        let input = node.job_input(R, 1).expect("the planner has started");
        node.on_event(bid(2, 1, 0, None));
        // The planner thread sees the flag at its next scenario and returns early.
        let world = planner::World::new();
        assert!(planner::plan_until(&world, &input.view, R, &input.spec, 100_000, &job.cancel).is_none());
        node.on_event(Event::JobDone { request: R, attempt: 1, plan: Plan::default(), service_us: 5, cancelled: true });
        assert_eq!((node.counters.late_bid_stops, node.counters.jobs_cancelled, node.claim_counters.rounds), (1, 1, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_late_bid_does_not_stop_a_plan_already_sent() {
        let (mut node, jobs, dir) = direct_node("late-sent", 1);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        assert!(plan_reply(&mut rx).is_some(), "the plan went to the client");
        node.on_event(bid(2, 1, 0, None));
        assert_eq!((node.counters.late_bids, node.counters.late_bid_stops, node.claim_counters.releases), (1, 0, 0), "the client decides now");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The property of D85 on the winner rule itself: a server that decided another server won can
    /// never become the winner through bids that arrive later.
    #[test]
    fn a_server_that_decided_another_won_never_wins_through_a_late_bid() {
        let mut rng = SplitMix64::new(85);
        let mut checked = 0;
        for _ in 0..2_000 {
            let nodes = 2 + rng.below(4) as NodeId;
            let all: Vec<BidEntry> = (1..=nodes).map(|n| BidEntry { node: n, cost: rng.below(4) as u32 * 30_000, sample_version: 0, nonce: rng.below(3) }).collect();
            let me = 1 + rng.below(nodes as u64) as NodeId;
            // This server's own bid is in, and some of the others'.
            let mut known: BTreeMap<NodeId, BidEntry> = all.iter().filter(|b| b.node == me || rng.below(2) == 0).map(|b| (b.node, b.clone())).collect();
            let mut winner = late_winner(&known, None, 50_000);
            if winner == Some(me) {
                continue;
            }
            checked += 1;
            let late: Vec<BidEntry> = all.iter().filter(|b| !known.contains_key(&b.node)).cloned().collect();
            for b in &late {
                known.insert(b.node, b.clone());
                let now = late_winner(&known, None, 50_000);
                assert!(now == winner || now == Some(b.node), "a late bid from {} moved the win from {winner:?} to {now:?}", b.node);
                assert_ne!(now, Some(me));
                winner = now;
            }
        }
        assert!(checked > 500, "{checked}");
    }

    /// D169: a window shorter than the network is long closes before any bid arrives.
    #[tokio::test]
    async fn the_bid_window_is_as_long_as_the_network_needs() {
        let (mut node, _jobs, dir) = direct_node("far", 1);
        let window = |node: &mut Node| {
            let _rx = submit(node, R);
            let d = round(node, 1).deadline - node.clock.ms().min(round(node, 1).deadline);
            node.dreqs.clear();
            d
        };
        // Nothing known yet, then a near network with one round trip that a lost packet made long.
        assert!(window(&mut node) <= 20);
        for us in [300, 350, 250_000, 320] {
            node.mon.record_rtt(2, us);
            node.mon.record_rtt(3, us);
        }
        assert!(window(&mut node) <= 20 && node.bid_window_ms() == 20);
        // 100 ms to server 3: its bid cannot come sooner than half of that.
        for _ in 0..16 {
            node.mon.record_rtt(3, 100_000);
        }
        assert_eq!(node.bid_window_ms(), 130);
        assert!((100..=130).contains(&window(&mut node)));
        for _ in 0..16 {
            node.mon.record_rtt(3, 900_000);
        }
        assert_eq!(node.bid_window_ms(), 200, "bounded");
        // A suspected server is not waited for.
        node.suspected.insert(3, 0);
        assert_eq!(node.bid_window_ms(), 20);
        let _ = std::fs::remove_dir_all(dir);
    }

    // ----- D166: frames no server of this cluster sends -----

    #[tokio::test]
    async fn a_server_outside_the_cluster_is_neither_heard_nor_believed() {
        let (mut node, _jobs, dir) = direct_node("strangers", 1);
        let mut rx = submit(&mut node, R);
        let plan = Plan { items: vec![], ..Plan::default() };
        for from in [0, 1, 4, 255] {
            node.on_event(Event::Peer(from, PeerMsg::AlreadyTaken { request: R, worker: 2, attempt: 1, plan: plan.clone() }));
            node.on_event(bid(from, 1, 0, None));
            node.on_event(no_bid(from, 1, true, true));
            assert!(!node.last_heard.contains_key(&from) || from == node.id());
        }
        assert_eq!(node.counters.strangers, 12);
        // A bid in another server's name, an outcome by a server there is not, and a client that took one.
        let forged = BidEntry { node: 3, cost: 0, sample_version: 0, nonce: 0 };
        node.on_event(Event::Peer(2, PeerMsg::Bid(Bid { request: R, attempt: 1, round: 0, entry: forged, exclude: None })));
        node.on_event(Event::Peer(2, PeerMsg::AlreadyTaken { request: R, worker: 9, attempt: 1, plan: plan.clone() }));
        node.on_event(take(R, 9, 7, plan).0);
        assert_eq!(node.counters.strangers, 15);
        assert_eq!(round(&node, 1).bids.keys().copied().collect::<Vec<_>>(), vec![1], "its own bid only");
        assert!(round(&node, 1).declined.is_empty() && round(&node, 1).winner.is_none());
        assert!(plan_reply(&mut rx).is_none(), "nobody planned it");
        let _ = std::fs::remove_dir_all(dir);
    }

    // ----- D162: overload -----

    /// The planner queue's length, as the load monitor reports it (the limit is 64, 128 for a critical incident).
    fn queue(node: &Node, n: u32) {
        node.mon.queue.store(n, Ordering::Relaxed);
    }

    fn no_bid(from: NodeId, attempt: u32, full: bool, critical: bool) -> Event {
        Event::Peer(from, PeerMsg::NoBid { request: R, attempt, exclude: None, full, critical })
    }

    /// Peer `p`'s word that it is full, believed for the rest of the test however slow the machine is.
    fn known_full(node: &mut Node, p: NodeId, critical: bool) {
        let later = node.clock.ms() + 60_000;
        node.peer_full.insert(p, [Some(later), critical.then_some(later)]);
    }

    fn said_no_bid(node: &Node) -> Vec<(NodeId, u32, bool, bool)> {
        node.outbox.iter().filter_map(|(to, m)| if let PeerMsg::NoBid { attempt, full, critical, .. } = m { Some((*to, *attempt, *full, *critical)) } else { None }).collect()
    }

    fn busy(rx: &mut UnboundedReceiver<NodeReply>) -> Option<u32> {
        std::iter::from_fn(|| rx.try_recv().ok()).find_map(|r| if let NodeReply::Busy { request, retry_after_ms, .. } = r { (request == R).then_some(retry_after_ms) } else { None })
    }

    fn submit_severity(node: &mut Node, severity: u8) -> UnboundedReceiver<NodeReply> {
        let (tx, rx) = mpsc::unbounded_channel();
        node.on_event(Event::Client { id: R, op: ClientOp::SubmitIncident(IncidentSpec { severity, ..incident() }), reply: tx });
        rx
    }

    #[tokio::test]
    async fn a_server_that_bids_nothing_says_so_and_is_not_waited_for() {
        // Node 1 has no room: it says so to both peers, and takes the winner from their bids.
        let (mut full, _j, d1) = direct_node("no-bid-says", 1);
        queue(&full, 64);
        let _rx = submit(&mut full, R);
        assert_eq!(said_no_bid(&full), vec![(2, 1, true, false), (3, 1, true, false)]);
        assert!(!full.outbox.iter().any(|(_, m)| matches!(m, PeerMsg::Bid(_))));
        full.on_event(bid(2, 1, 10, None));
        assert!(round(&full, 1).winner.is_none(), "node 3 can still bid");
        full.on_event(no_bid(3, 1, true, false));
        assert_eq!(round(&full, 1).winner, Some(2), "every server has spoken");
        // Node 2 has room. It decides when node 3's bid is in, without waiting the window for node 1.
        let (mut node, jobs, d2) = direct_node("no-bid-heard", 2);
        let _rx = submit(&mut node, R);
        node.on_event(no_bid(1, 1, true, false));
        assert!(jobs.try_recv().is_err(), "node 3 has not spoken");
        node.on_event(bid(3, 1, COST_ONE, None));
        assert_eq!(round(&node, 1).winner, Some(2));
        assert!(jobs.try_recv().is_ok(), "it plans at once");
        for d in [d1, d2] {
            let _ = std::fs::remove_dir_all(d);
        }
    }

    #[tokio::test]
    async fn a_no_bid_does_not_take_back_a_bid_and_a_bid_takes_back_a_no_bid() {
        let (mut node, _jobs, dir) = direct_node("no-bid-order", 1);
        let _rx = submit(&mut node, R);
        node.on_event(no_bid(2, 1, true, false));
        node.on_event(bid(2, 1, 0, None));
        assert!(round(&node, 1).declined.is_empty() && round(&node, 1).bids.contains_key(&2));
        node.on_event(no_bid(2, 1, true, false));
        assert!(round(&node, 1).declined.is_empty(), "the bid stands");
        node.on_event(no_bid(3, 1, true, false));
        assert_eq!(round(&node, 1).winner, Some(2), "the cheapest of the two bids");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_request_nobody_has_room_for_is_refused_and_forgotten() {
        let (mut node, jobs, dir) = direct_node("refused", 1);
        queue(&node, 64);
        let mut rx = submit(&mut node, R);
        node.on_event(no_bid(2, 1, true, false));
        assert_eq!(busy(&mut rx), None, "node 3 may have room");
        node.on_event(no_bid(3, 1, true, false));
        assert!(busy(&mut rx).is_some_and(|ms| (100..=2_000).contains(&ms)));
        assert!(node.dreqs.is_empty() && node.waiters.is_empty(), "nothing is kept for it");
        assert_eq!((node.counters.busy_replies, node.counters.busy_at_once), (1, 0));
        // Its client asks again once there is room: a round like any other.
        queue(&node, 3);
        node.on_event(bid(2, 1, COST_ONE, None));
        node.on_event(bid(3, 1, COST_ONE, None));
        let _rx = submit(&mut node, R);
        assert_eq!(round(&node, 1).winner, Some(1));
        assert!(jobs.try_recv().is_ok());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn the_window_closing_on_a_silent_peer_refuses_what_a_full_server_cannot_take() {
        let (mut node, _jobs, dir) = direct_node("refused-window", 1);
        queue(&node, 64);
        let mut rx = submit(&mut node, R);
        node.on_event(no_bid(2, 1, true, false));
        std::thread::sleep(Duration::from_millis(30));
        node.d_scan(node.clock.ms());
        assert!(busy(&mut rx).is_some(), "node 3 said nothing in the window, the others have no room");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn the_queue_keeps_room_for_critical_incidents() {
        let (mut node, _jobs, dir) = direct_node("critical", 1);
        queue(&node, 64);
        let mut rx = submit_severity(&mut node, 4);
        assert!(said_no_bid(&node).is_empty() && round(&node, 1).bids.contains_key(&1), "it bids for a critical incident");
        // The peers being full for an ordinary incident says nothing about a critical one.
        node.on_event(Event::Peer(2, PeerMsg::NoBid { request: RequestId { client: 1, seq: 1 }, attempt: 1, exclude: None, full: true, critical: false }));
        assert!(round(&node, 1).winner.is_none());
        node.on_event(no_bid(2, 1, true, true));
        node.on_event(no_bid(3, 1, true, true));
        assert_eq!((round(&node, 1).winner, busy(&mut rx)), (Some(1), None));
        let _ = std::fs::remove_dir_all(dir);

        let (mut node, _jobs, dir) = direct_node("critical-full", 1);
        queue(&node, 128);
        let mut rx = submit_severity(&mut node, 5);
        assert_eq!(said_no_bid(&node), vec![(2, 1, true, true), (3, 1, true, true)]);
        node.on_event(no_bid(2, 1, true, true));
        node.on_event(no_bid(3, 1, true, true));
        assert!(busy(&mut rx).is_some(), "no room for anything");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn with_every_queue_known_to_be_full_a_request_is_refused_without_a_round() {
        let (mut node, _jobs, dir) = direct_node("at-once", 1);
        queue(&node, 64);
        let other = RequestId { client: 9, seq: 9 };
        for p in [2, 3] {
            node.on_event(Event::Peer(p, PeerMsg::NoBid { request: other, attempt: 1, exclude: None, full: true, critical: false }));
        }
        assert!(node.dreqs.is_empty(), "no record is made for a request this server has not got");
        assert!(node.peer_full.values().all(|f| f[0].is_some() && f[1].is_none()) && node.peer_full.len() == 2);
        known_full(&mut node, 2, false);
        known_full(&mut node, 3, false);
        let mut rx = submit(&mut node, R);
        assert!(busy(&mut rx).is_some());
        assert_eq!((node.counters.busy_at_once, node.counters.bid_rounds), (1, 0));
        assert!(node.dreqs.is_empty() && node.waiters.is_empty());
        assert_eq!(said_no_bid(&node).len(), 2, "the peers hear that it is full");
        node.full_said = [Some(node.clock.ms() + 60_000); 2];
        let mut again = submit(&mut node, R);
        assert!(busy(&mut again).is_some());
        assert_eq!(said_no_bid(&node).len(), 2, "but not for every request");
        // A bid from a peer shows that it has room again.
        queue(&node, 0);
        let (tx, _rx) = mpsc::unbounded_channel();
        node.on_event(Event::Client { id: other, op: ClientOp::SubmitIncident(incident()), reply: tx });
        node.on_event(Event::Peer(2, PeerMsg::Bid(Bid { request: other, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 }, exclude: None })));
        queue(&node, 64);
        let mut rx = submit(&mut node, R);
        assert!(busy(&mut rx).is_none());
        assert!(round(&node, 1).open, "a round, for node 2 to win");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A burst: every request is bid for before any reaches a queue. The bids that are out count.
    #[tokio::test]
    async fn bids_that_are_out_count_towards_the_limit() {
        let (mut node, _jobs, dir) = direct_node("burst", 1);
        for seq in 0..300 {
            let (tx, _rx) = mpsc::unbounded_channel();
            node.on_event(Event::Client { id: RequestId { client: 50, seq }, op: ClientOp::SubmitIncident(incident()), reply: tx });
        }
        let bids = node.outbox.iter().filter(|(to, m)| *to == 2 && matches!(m, PeerMsg::Bid(_))).count();
        assert_eq!(bids, 64 * 3, "a third of the bids out is this node's share");
        assert_eq!(said_no_bid(&node).len(), 2 * (300 - 64 * 3));
        // A round decided for another server is off the list, and so is one whose outcome came first.
        node.on_event(Event::Peer(2, PeerMsg::Bid(Bid { request: RequestId { client: 50, seq: 0 }, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 }, exclude: None })));
        node.on_event(Event::Peer(3, PeerMsg::Bid(Bid { request: RequestId { client: 50, seq: 0 }, attempt: 1, round: 0, entry: BidEntry { node: 3, cost: COST_ONE, sample_version: 0, nonce: 0 }, exclude: None })));
        assert_eq!(node.open_bids.len(), 64 * 3 - 1);
        let (ev, _ack) = take(RequestId { client: 50, seq: 1 }, 2, 1, Plan::default());
        node.on_event(ev);
        node.d_duties(node.clock.ms());
        assert_eq!(node.open_bids.len(), 64 * 3 - 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_bid_for_a_critical_incident_leaves_the_word_about_ordinary_ones() {
        let (mut node, _jobs, dir) = direct_node("hint-class", 1);
        let bid_for = |request, severity: u8, node: &mut Node| {
            let (tx, _rx) = mpsc::unbounded_channel();
            node.on_event(Event::Client { id: request, op: ClientOp::SubmitIncident(IncidentSpec { severity, ..incident() }), reply: tx });
            node.on_event(Event::Peer(2, PeerMsg::Bid(Bid { request, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 }, exclude: None })));
        };
        known_full(&mut node, 2, true);
        bid_for(RequestId { client: 60, seq: 1 }, 4, &mut node);
        assert!(node.peer_full[&2][0].is_some() && node.peer_full[&2][1].is_none());
        bid_for(RequestId { client: 60, seq: 2 }, 3, &mut node);
        assert_eq!(node.peer_full[&2], [None, None]);
        // A bid for a request this server has not got yet says nothing about ordinary ones either.
        known_full(&mut node, 2, true);
        node.on_event(Event::Peer(2, PeerMsg::Bid(Bid { request: RequestId { client: 60, seq: 3 }, attempt: 1, round: 0, entry: BidEntry { node: 2, cost: 0, sample_version: 0, nonce: 0 }, exclude: None })));
        assert!(node.peer_full[&2][0].is_some());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_peers_word_that_it_is_full_is_not_believed_for_long() {
        let (mut node, _jobs, dir) = direct_node("hint-old", 1);
        queue(&node, 64);
        for p in [2, 3] {
            node.on_event(Event::Peer(p, PeerMsg::NoBid { request: RequestId { client: 9, seq: 9 }, attempt: 1, exclude: None, full: true, critical: false }));
        }
        std::thread::sleep(Duration::from_millis(FULL_HINT_MS + 10));
        let mut rx = submit(&mut node, R);
        assert!(busy(&mut rx).is_none() && round(&node, 1).open);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// What is under way is never refused: a plan being made, a plan sent, a plan taken.
    #[tokio::test]
    async fn a_retry_of_a_request_under_way_is_not_refused() {
        let (mut node, jobs, dir) = direct_node("not-refused", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        queue(&node, 500);
        for p in [1, 2] {
            known_full(&mut node, p, true);
        }
        let mut retry = submit(&mut node, R);
        assert_eq!(busy(&mut retry), None, "it is being planned here");
        assert!(!node.d_refuse_stale(R, &mpsc::unbounded_channel().0));
        node.on_event(granted(1, 1_000));
        let (_, _, plan) = plan_reply(&mut rx).expect("sent");
        assert!(plan_reply(&mut retry).is_some(), "the retry's connection gets it too");
        let mut retry = submit(&mut node, R);
        assert!(plan_reply(&mut retry).is_some(), "sent again");
        let (ev, _ack) = take(R, 3, 1, plan);
        node.on_event(ev);
        let mut retry = submit(&mut node, R);
        assert!(plan_reply(&mut retry).is_some(), "the plan taken");
        assert!(!node.d_refuse_stale(R, &mpsc::unbounded_channel().0));
        assert_eq!(node.counters.busy_replies, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A re-bid after a suspicion that nobody has room for: the client is told, the record of the earlier
    /// attempt stays, and the client's retry bids for the new attempt again, still without the old worker.
    #[tokio::test]
    async fn a_rebid_nobody_has_room_for_is_refused_and_its_retry_goes_on_from_there() {
        let (mut node, _jobs, dir) = direct_node("refused-rebid", 1);
        let mut rx = submit(&mut node, R);
        node.on_event(bid(2, 1, 0, None));
        node.on_event(bid(3, 1, COST_ONE, None));
        assert_eq!(round(&node, 1).winner, Some(2));
        queue(&node, 64);
        let now = node.clock.ms();
        node.d_suspect(2, now, 500);
        assert_eq!(busy(&mut rx), None, "node 3 may have room");
        node.on_event(no_bid(3, 2, true, false));
        assert!(busy(&mut rx).is_some());
        assert_eq!(round(&node, 1).winner, Some(2), "what attempt 1 led to is still known");
        queue(&node, 0);
        let _rx = submit(&mut node, R);
        assert!(round(&node, 2).open && round(&node, 2).exclude == Some(2), "attempt 2 is bid again without node 2");
        assert!(round(&node, 2).bids.contains_key(&1));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_silent_mode_server_says_nothing_and_refuses_nothing() {
        let (mut node, _jobs, dir) = direct_node("mode-silent", 1);
        node.cfg.overload = OverloadMode::Silent;
        queue(&node, 64);
        let mut rx = submit_severity(&mut node, 5);
        assert!(said_no_bid(&node).is_empty());
        node.d_try_decide(R, 1, true);
        assert!(busy(&mut rx).is_none() && node.waiters.contains_key(&R));
        assert!(!node.d_refuse_stale(RequestId { client: 1, seq: 1 }, &mpsc::unbounded_channel().0));
        node.cfg.overload = OverloadMode::Decline;
        let (tx, mut rx2) = mpsc::unbounded_channel();
        let other = RequestId { client: 8, seq: 1 };
        node.on_event(Event::Client { id: other, op: ClientOp::SubmitIncident(incident()), reply: tx });
        assert_eq!(said_no_bid(&node).len(), 2, "it declines");
        for p in [2, 3] {
            node.on_event(Event::Peer(p, PeerMsg::NoBid { request: other, attempt: 1, exclude: None, full: true, critical: false }));
        }
        assert!(busy(&mut rx2).is_none() && node.waiters.contains_key(&other), "and refuses nothing");
        assert!(node.dreqs[&other].attempts[&1].decided_at.is_some(), "the round is over at once; it is opened again later");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_request_that_waited_too_long_is_refused_unplanned() {
        let (mut node, _jobs, dir) = direct_node("stale", 1);
        let (tx, mut rx) = mpsc::unbounded_channel();
        assert!(node.d_refuse_stale(R, &tx));
        assert!(busy(&mut rx).is_some());
        assert_eq!((node.counters.busy_at_once, node.counters.bid_rounds, node.dreqs.len()), (1, 0, 0));
        // Not one that this server knows more of than its request: a bid for it has come.
        node.on_event(bid(2, 1, 0, None));
        assert!(!node.d_refuse_stale(R, &tx));
        let _ = std::fs::remove_dir_all(dir);
    }

    // ----- D86, D87: the client takes one plan -----

    #[tokio::test]
    async fn on_take_the_taken_worker_keeps_its_claims() {
        let (mut node, jobs, dir) = direct_node("taken", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let (worker, attempt, plan) = plan_reply(&mut rx).expect("every resource held: the plan goes to the client");
        assert_eq!((worker, attempt, plan.items[0].resource), (3, 1, 40), "the plan names the owner");
        let (ev, mut ack) = take(R, 3, 1, plan);
        node.on_event(ev);
        assert!(matches!(ack.try_recv(), Ok(NodeReply::TakeAck { request }) if request == R));
        assert_eq!((node.claim_counters.releases, node.claim_counters.not_accepted, node.claim_counters.late_acceptances), (0, 0, 0));
        assert!(node.my_jobs.is_empty() && node.claiming.is_empty() && node.confirmed.contains_key(&R));
        assert!(node.closed_rounds.iter().any(|(_, r)| r.request == R && r.holds(PUMP, node.clock.ms())), "the lease is kept until it ends");
        // A repeated grant for the taken round is not given back either.
        node.on_event(granted(1, 900));
        assert_eq!(node.claim_counters.releases, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn on_take_every_other_server_releases_its_own() {
        let (mut node, jobs, dir) = direct_node("not-taken", 3);
        let _rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let (ev, _ack) = take(R, 1, 1, Plan::default());
        node.on_event(ev);
        assert_eq!((node.claim_counters.releases, node.claim_counters.not_accepted), (1, 1), "node 1's plan was taken: the pump is given back");
        assert!(node.my_jobs.is_empty() && node.claiming.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn not_taken_releases_the_claims_and_records_the_outcome() {
        let (mut node, jobs, dir) = direct_node("not-taken-msg", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        assert!(plan_reply(&mut rx).is_some());
        let other = Plan { priority: 9, ..Plan::default() };
        node.on_event(Event::NotTaken { request: R, worker: 2, attempt: 1, plan: other.clone() });
        assert_eq!((node.claim_counters.releases, node.counters.not_taken_in), (1, 1));
        assert_eq!((node.confirmed[&R].worker, node.confirmed[&R].plan.clone()), (2, other));
        // A retry of the request now gets the plan the client took.
        let mut again = submit(&mut node, R);
        assert_eq!(plan_reply(&mut again).map(|(w, _, _)| w), Some(2));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn already_taken_stops_a_rebidding_server_before_it_plans() {
        // Node 1 knows the outcome: the client took node 3's plan.
        let (mut n1, _j1, d1) = direct_node("already-1", 1);
        let (ev, _ack) = take(R, 3, 1, Plan::default());
        n1.on_event(ev);
        // Node 2 missed the `Take`, believes node 3 is working on R, and suspects node 3.
        let (mut n2, jobs2, d2) = direct_node("already-2", 2);
        let _rx = submit(&mut n2, R);
        n2.on_event(bid(3, 1, 0, None));
        n2.on_event(Event::Peer(
            1,
            PeerMsg::Bid(Bid { request: R, attempt: 1, round: 0, entry: BidEntry { node: 1, cost: COST_ONE, sample_version: 0, nonce: 0 }, exclude: None }),
        ));
        assert_eq!(round(&n2, 1).winner, Some(3));
        let now = n2.clock.ms();
        n2.d_suspect(3, now, 500);
        let rebid: Vec<PeerMsg> = n2.outbox.iter().filter(|(to, m)| *to == 1 && matches!(m, PeerMsg::Bid(b) if b.attempt == 2)).map(|(_, m)| m.clone()).collect();
        assert_eq!(rebid.len(), 1, "node 2 re-bids R as attempt 2");
        n1.on_event(Event::Peer(2, rebid[0].clone()));
        assert_eq!(n1.counters.already_taken_replies, 1);
        let answer = n1.outbox.iter().find(|(to, m)| *to == 2 && matches!(m, PeerMsg::AlreadyTaken { .. })).map(|(_, m)| m.clone()).expect("node 1 answers");
        n2.on_event(Event::Peer(1, answer));
        assert!(n2.confirmed.contains_key(&R) && !n2.dreqs.contains_key(&R));
        n2.d_scan(n2.clock.ms() + 1_000);
        assert!(jobs2.try_recv().is_err(), "node 2 never plans attempt 2");
        let _ = std::fs::remove_dir_all(d1);
        let _ = std::fs::remove_dir_all(d2);
    }

    /// D82's margin rule, unchanged: a grant with less than the margin left could be taken by the client
    /// after the lease has ended, so it is given back and the request planned again; nothing is sent.
    #[tokio::test]
    async fn a_grant_with_too_little_time_left_is_given_back() {
        let (mut node, jobs, dir) = direct_node("too-late", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 300));
        assert!(plan_reply(&mut rx).is_none(), "300 ms left is less than the 500 ms margin");
        assert_eq!((node.claim_counters.too_late, node.claim_counters.releases, node.claim_counters.replans), (1, 1, 1));
        assert_eq!(node.replans.len(), 1, "planned again after a short wait");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// D82: a refused item is left out of the next plan of that attempt. D89: a refusal because a newer
    /// attempt of the request has been seen stops this attempt instead.
    #[tokio::test]
    async fn a_refused_resource_is_left_out_of_the_next_plan() {
        for (reason, replanned) in [(RefuseReason::Held, true), (RefuseReason::Superseded, false)] {
            let (mut node, jobs, dir) = direct_node("refused", 3);
            let _rx = win_and_claim(&mut node, &jobs);
            node.on_event(Event::Claim(ClaimMsg::Refused { item: PUMP, request: R, attempt: 1, plan: 1, reason, version: 3, held_for_ms: 40 }));
            assert_eq!(node.claim_counters.failed, 1);
            if replanned {
                assert_eq!((node.claim_counters.refused_held, node.claim_counters.replans, node.claim_counters.refused_stale), (1, 1, 1));
                let input = node.job_input(R, 1).unwrap();
                assert!(input.view.resources.is_empty(), "the pump is not offered again");
            } else {
                assert_eq!((node.claim_counters.refused_superseded, node.claim_counters.replans, node.claim_counters.escalations), (1, 0, 0));
                assert!(node.my_jobs.is_empty() && node.replans.is_empty(), "a superseded attempt stops");
            }
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// D92: a client that never sends `Take` leaves the plan unconfirmed. After the request is forgotten
    /// (120 s), the job and its claim round go too, so its resources do not look busy for ever.
    #[tokio::test]
    async fn a_plan_never_confirmed_is_forgotten_with_its_claims() {
        let (mut node, jobs, dir) = direct_node("forgotten", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        assert!(plan_reply(&mut rx).is_some());
        node.d_duties(node.clock.ms());
        assert!(node.claiming.contains_key(&R), "kept while the request is remembered");
        node.dreqs.get_mut(&R).unwrap().first_ms = 0;
        node.d_duties(node.clock.ms() + WAITER_TTL_MS);
        assert!(node.my_jobs.is_empty() && node.claiming.is_empty() && !node.dreqs.contains_key(&R));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_client_retry_gets_the_plan_already_sent() {
        let (mut node, jobs, dir) = direct_node("retry", 3);
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let first = plan_reply(&mut rx).unwrap();
        let rounds = node.counters.bid_rounds;
        let mut again = submit(&mut node, R);
        assert_eq!(plan_reply(&mut again), Some(first), "the same plan, at once");
        assert_eq!((node.counters.bid_rounds, node.claim_counters.rounds), (rounds, 1), "nothing is bid or planned again");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_take_after_the_lease_counts_a_late_acceptance() {
        let (mut node, jobs, dir) = direct_node("late-take", 3);
        node.cfg.claim_margin_ms = 10;
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 40));
        let (_, _, plan) = plan_reply(&mut rx).expect("40 ms left is above the 10 ms margin");
        std::thread::sleep(Duration::from_millis(60));
        let (ev, _ack) = take(R, 3, 1, plan);
        node.on_event(ev);
        assert_eq!((node.claim_counters.late_acceptances, node.claim_counters.releases), (1, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The D79 race (design log D89): the client took attempt 1's plan, which holds the pump; attempt 2
    /// (a wrong suspicion elsewhere) claims the same pump from a copy that still shows it free. The owner
    /// refuses it, and attempt 1 keeps the pump until its lease ends, whatever attempt 2 does next.
    #[tokio::test]
    async fn a_taken_plan_keeps_its_leases_when_a_later_attempt_claims() {
        let mut owner = Owner::new(pump_row(), 1, 2_000);
        let mut table = ClaimTable::new(1_000, 60_000);
        let claim = |attempt, node| ClaimMsg::Claim { item: PUMP, request: R, attempt, plan: 1, claimer: Claimer::Server(node) };
        // Node 3: attempt 1, granted, plan sent and taken.
        let (mut n3, jobs3, d3) = direct_node("race-3", 3);
        let mut rx = win_and_claim(&mut n3, &jobs3);
        let answer = table.handle(&mut owner, &claim(1, 3), 100).unwrap();
        n3.on_event(Event::Claim(answer));
        let (_, _, plan) = plan_reply(&mut rx).unwrap();
        // Node 2: attempt 2 without node 3, planned with the same pump.
        let (mut n2, jobs2, d2) = direct_node("race-2", 2);
        let _rx2 = submit(&mut n2, R);
        n2.on_event(bid(3, 1, 0, None));
        n2.d_try_decide(R, 1, true);
        n2.d_suspect(3, n2.clock.ms(), 500);
        n2.d_try_decide(R, 2, true);
        let job = jobs2.try_recv().expect("node 2 won attempt 2");
        assert_eq!(job.attempt, 2);
        let input = n2.job_input(R, 2).unwrap();
        let pump = input.view.resources.iter().find(|r| r.kind == ResourceKind::Pump).unwrap();
        let item = PlanItem { resource: pump.id, version: pump.version, kind: ResourceKind::Pump, zone: 3, eta: 1 };
        n2.on_job_done(R, 2, Plan { items: vec![item], ..Plan::default() }, 1);
        let refused = table.handle(&mut owner, &claim(2, 2), 200).unwrap();
        assert!(matches!(refused, ClaimMsg::Refused { reason: RefuseReason::Held, .. }), "{refused:?}");
        n2.on_event(Event::Claim(refused));
        assert_eq!(n2.claim_counters.replans, 1, "node 2 plans again without the pump");
        // The client's `Take` names node 3's plan: node 3 keeps, node 2 stops and releases what it holds.
        for n in [&mut n3, &mut n2] {
            let (ev, _ack) = take(R, 3, 1, plan.clone());
            n.on_event(ev);
        }
        assert_eq!(n3.claim_counters.releases, 0);
        assert!(n2.my_jobs.is_empty() && n2.claiming.is_empty());
        let release = ClaimMsg::Release { item: PUMP, request: R, attempt: 2, plan: 1, claimer: Claimer::Server(2) };
        table.handle(&mut owner, &release, 300);
        assert_eq!(table.holder(0), Some((R, 1)), "attempt 1 holds the pump");
        assert_eq!(table.lease_until(0), Some(1_100), "until its own lease ends");
        let _ = std::fs::remove_dir_all(d2);
        let _ = std::fs::remove_dir_all(d3);
    }

    // ----- D88: failure without agreement -----

    /// Node 1 believes node 2 won R1 and R2, node 3 won R3, and node 2 won R4, whose outcome it knows.
    fn four_requests(node: &mut Node) -> [RequestId; 4] {
        let ids = [1, 2, 3, 4].map(|seq| RequestId { client: 9, seq });
        for (i, id) in ids.iter().enumerate() {
            let (tx, _) = mpsc::unbounded_channel();
            node.on_event(Event::Client { id: *id, op: ClientOp::SubmitIncident(incident()), reply: tx });
            let winner: NodeId = if i == 2 { 3 } else { 2 };
            let b = Bid { request: *id, attempt: 1, round: 0, entry: BidEntry { node: winner, cost: 0, sample_version: 0, nonce: 0 }, exclude: None };
            node.on_event(Event::Peer(winner, PeerMsg::Bid(b)));
            node.d_try_decide(*id, 1, true);
            assert_eq!(node.dreqs[id].attempts[&1].winner, Some(winner));
        }
        let (ev, _ack) = take(ids[3], 2, 1, Plan::default());
        node.on_event(ev);
        ids
    }

    #[tokio::test]
    async fn suspecting_a_server_rebids_exactly_its_unconfirmed_requests_leaving_it_out() {
        let (mut node, _jobs, dir) = direct_node("suspect", 1);
        let ids = four_requests(&mut node);
        node.outbox.clear();
        // Node 2 has been quiet for longer than the suspicion timeout; node 3 has not.
        node.cfg.suspect_ms = 5;
        node.last_heard.insert(2, 0);
        node.last_heard.insert(3, u64::MAX / 2);
        std::thread::sleep(Duration::from_millis(10));
        let now = node.clock.ms();
        node.d_duties(now);
        assert_eq!(node.suspected_list(), vec![2]);
        assert_eq!(node.counters.rebids_after_suspicion, 2);
        for id in &ids[..2] {
            assert_eq!(node.dreqs[id].attempts[&2].exclude, Some(2), "{id}: attempt 2 leaves node 2 out");
            let sent: Vec<Option<NodeId>> = node.outbox.iter().filter_map(|(_, m)| if let PeerMsg::Bid(b) = m { (b.request == *id).then_some(b.exclude) } else { None }).collect();
            assert!(!sent.is_empty() && sent.iter().all(|e| *e == Some(2)), "{id}: the bids carry the server left out: {sent:?}");
        }
        assert!(!node.dreqs[&ids[2]].attempts.contains_key(&2), "node 3's request stays with node 3");
        assert!(!node.dreqs.contains_key(&ids[3]), "a confirmed request is never bid again");
        assert_eq!(logged(&node, |k| matches!(k, CmdKind::MarkIneligible { node: 2 })), 1, "the suspicion is recorded in the log");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_confirmed_request_is_never_rebid() {
        let (mut node, _jobs, dir) = direct_node("confirmed", 1);
        let ids = four_requests(&mut node);
        node.sm.config.work_timeout_ms = 0;
        node.d_suspect(2, node.clock.ms(), 500);
        node.d_overdue(node.clock.ms() + 10_000);
        assert!(!node.dreqs.contains_key(&ids[3]));
        // A late bid for it is answered, not joined.
        let b = Bid { request: ids[3], attempt: 2, round: 0, entry: BidEntry { node: 3, cost: 0, sample_version: 0, nonce: 0 }, exclude: Some(2) };
        node.on_event(Event::Peer(3, PeerMsg::Bid(b)));
        assert!(!node.dreqs.contains_key(&ids[3]) && node.counters.already_taken_replies == 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_server_that_has_not_suspected_yet_joins_a_rebid() {
        let (mut node, _jobs, dir) = direct_node("join", 3);
        let _rx = submit(&mut node, R);
        node.on_event(bid(2, 1, 0, None));
        node.d_try_decide(R, 1, true);
        node.outbox.clear();
        // Node 1 suspects node 2 and re-bids; node 3 still hears node 2 but joins.
        node.on_event(bid(1, 2, COST_ONE, Some(2)));
        assert_eq!(round(&node, 2).exclude, Some(2));
        assert_eq!(bids_sent(&node, 2), vec![(1, Some(2)), (2, Some(2))]);
        // Node 2 may not bid for its own replacement.
        node.on_event(bid(2, 2, 0, Some(2)));
        assert!(!round(&node, 2).bids.contains_key(&2));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_wrong_suspicion_is_counted_and_the_suspect_keeps_planning() {
        // Node 2 won R and plans it; node 1 suspects node 2 wrongly and re-bids without it.
        let (mut n2, jobs, d2) = direct_node("wrong-2", 2);
        let _rx = submit(&mut n2, R);
        n2.d_try_decide(R, 1, true);
        let job = jobs.try_recv().unwrap();
        n2.on_event(bid(1, 2, 0, Some(2)));
        assert!(n2.my_jobs.get(&R).is_some_and(|j| j.attempt == 1) && !job.cancel.load(Ordering::Relaxed), "node 2 keeps planning attempt 1");
        assert!(bids_sent(&n2, 2).is_empty(), "and does not bid on its own replacement");
        let (mut n1, _j1, d1) = direct_node("wrong-1", 1);
        n1.d_suspect(2, n1.clock.ms(), 450);
        n1.on_event(Event::Peer(2, PeerMsg::Ping { seq: 1, sent_us: 0 }));
        assert!(n1.suspected.is_empty());
        assert_eq!(n1.counters.wrong_suspicions, 1);
        let _ = std::fs::remove_dir_all(d1);
        let _ = std::fs::remove_dir_all(d2);
    }

    #[tokio::test]
    async fn overdue_work_is_rebid_without_its_worker() {
        let (mut node, _jobs, dir) = direct_node("overdue", 1);
        let _rx = submit(&mut node, R);
        node.on_event(bid(2, 1, 0, None));
        node.d_try_decide(R, 1, true);
        node.sm.config.work_timeout_ms = 100;
        node.d_duties(node.clock.ms());
        assert!(!node.dreqs[&R].attempts.contains_key(&2), "not overdue yet");
        std::thread::sleep(Duration::from_millis(110));
        node.d_duties(node.clock.ms());
        assert_eq!(round(&node, 2).exclude, Some(2), "attempt 2 without node 2");
        assert!(node.suspected.is_empty(), "overdue, not suspected");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// D165: each attempt is given twice the time of the one before, so that a plan that will be given up
    /// is given up before the next attempt starts.
    #[tokio::test]
    async fn a_later_attempt_is_given_more_time_before_it_is_overdue() {
        for (attempt, factor) in [(1, 1), (2, 2), (3, 4), (4, 8), (5, 8), (9, 8)] {
            let (mut node, _jobs, dir) = direct_node("overdue-later", 1);
            let _rx = submit(&mut node, R);
            // Attempt `attempt`, won by node 2, just decided.
            node.d_open(R, attempt, None);
            node.on_event(bid(2, attempt, 0, None));
            node.d_try_decide(R, attempt, true);
            assert_eq!(round(&node, attempt).winner, Some(2));
            node.sm.config.work_timeout_ms = 1_000;
            let decided = round(&node, attempt).decided_at.unwrap();
            node.d_overdue(decided + 1_000 * factor - 1);
            assert!(!node.dreqs[&R].attempts.contains_key(&(attempt + 1)), "attempt {attempt} has {factor} s");
            node.d_overdue(decided + 1_000 * factor);
            assert_eq!(round(&node, attempt + 1).exclude, Some(2), "attempt {attempt}");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    // ----- D90: the log records -----

    #[tokio::test]
    async fn the_winner_records_started_and_the_taken_worker_taken() {
        for record in [RecordMode::Background, RecordMode::Off] {
            let (mut node, jobs, dir) = direct_node("record", 3);
            node.cfg.record = record;
            let mut rx = win_and_claim(&mut node, &jobs);
            node.on_event(granted(1, 1_000));
            let (_, _, plan) = plan_reply(&mut rx).unwrap();
            let (ev, _ack) = take(R, 3, 1, plan);
            node.on_event(ev);
            let on = record == RecordMode::Background;
            assert_eq!(logged(&node, |k| matches!(k, CmdKind::Started { worker: 3, attempt: 1, .. })), on as usize, "{record:?}");
            assert_eq!(logged(&node, |k| matches!(k, CmdKind::Taken { worker: 3, claimed, .. } if claimed == &vec![PUMP])), on as usize, "{record:?}");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[tokio::test]
    async fn another_server_records_taken_only_if_it_is_not_applied() {
        for applied_first in [false, true] {
            let (mut node, _jobs, dir) = direct_node("record-other", 1);
            let (ev, _ack) = take(R, 3, 1, Plan::default());
            let before = node.clock.ms();
            node.on_event(ev);
            assert_eq!(logged(&node, |k| matches!(k, CmdKind::Taken { .. })), 0, "not at once: the taken worker records it");
            let due = node.delayed.iter().find(|d| d.1 == R).map(|d| d.0).expect("a turn is scheduled");
            assert!(due >= before + RANK_DELAY_MS);
            if applied_first {
                let cmd = Command { origin: 3, seq: 1, ts_ms: 1, kind: CmdKind::Taken { request: R, attempt: 1, worker: 3, plan: Plan::default(), claimed: vec![PUMP] } };
                node.on_apply(Apply::Entry(crate::paxos::Entry { index: 1, cmd }));
            }
            node.run_delayed(due);
            assert_eq!(logged(&node, |k| matches!(k, CmdKind::Taken { claimed, .. } if claimed.is_empty())), !applied_first as usize);
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Review focus: a server that missed the `Take`, the `NotTaken` and every `AlreadyTaken` learns the
    /// outcome from the log, and stops exactly as on a `Take`.
    #[tokio::test]
    async fn a_taken_record_from_the_log_stops_a_server_that_missed_the_take() {
        let (mut node, jobs, dir) = direct_node("from-log", 3);
        let _rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let cmd = Command { origin: 1, seq: 1, ts_ms: 1, kind: CmdKind::Taken { request: R, attempt: 1, worker: 1, plan: Plan::default(), claimed: vec![] } };
        node.on_apply(Apply::Entry(crate::paxos::Entry { index: 1, cmd }));
        assert_eq!((node.claim_counters.releases, node.confirmed[&R].worker), (1, 1));
        assert!(node.my_jobs.is_empty() && node.delayed.is_empty(), "nothing to record: it came from the log");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Review focus: installing a snapshot must not release the claims of a plan the client may take.
    #[tokio::test]
    async fn installing_a_snapshot_keeps_a_directory_mode_plan_and_its_claims() {
        let (mut node, jobs, dir) = direct_node("snapshot", 3);
        let _rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let data = Arc::new(StateMachine::new(&[1, 2, 3]).snapshot());
        node.on_apply(Apply::Snapshot(50, data));
        assert!(node.claiming.contains_key(&R) && node.my_jobs.contains_key(&R));
        assert_eq!(node.claim_counters.releases, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn in_directory_mode_the_log_waits_behind_load() {
        let urgent = |ev: Event, direct: bool| {
            let (mut high, mut low) = (Vec::new(), std::collections::VecDeque::new());
            route(ev, &mut high, &mut low, direct);
            !high.is_empty()
        };
        let ballot = crate::paxos::Ballot { round: 1, node: 2 };
        let phases = || {
            vec![
                PaxosMsg::Prepare { slot: 1, ballot },
                PaxosMsg::Promise { slot: 1, ballot, accepted: None },
                PaxosMsg::Accept { slot: 1, ballot, value: vec![] },
                PaxosMsg::Accepted { slot: 1, ballot },
                PaxosMsg::Reject { slot: 1, ballot, highest: ballot },
                PaxosMsg::Chosen { slot: 1, ballot, value: None },
            ]
        };
        for m in phases() {
            assert!(!urgent(Event::Peer(2, PeerMsg::Paxos(m.clone())), true), "{m:?} waits in directory mode");
            assert!(urgent(Event::Peer(2, PeerMsg::Paxos(m)), false), "and not in cloud mode");
        }
        let keep = [
            PaxosMsg::Alive { chosen_upto: 1, applied: 1, max_slot: 1, max_round: 1, ready: true },
            PaxosMsg::CatchUp { from: 1 },
            PaxosMsg::Slots { first: 1, values: vec![] },
            PaxosMsg::Snapshot { index: 1, data: vec![] },
            PaxosMsg::Compacted { slot: 1, snapshot: 1 },
        ];
        for m in keep {
            assert!(urgent(Event::Peer(2, PeerMsg::Paxos(m.clone())), true), "{m:?} stays urgent");
        }
        let (tx, _rx) = mpsc::unbounded_channel();
        assert!(!urgent(Event::Take { request: R, worker: 1, attempt: 1, plan: Plan::default(), reply: tx }, true));
        assert!(!urgent(Event::Peer(2, PeerMsg::AlreadyTaken { request: R, worker: 1, attempt: 1, plan: Plan::default() }), true));
    }

    #[tokio::test]
    async fn outcome_inventory_includes_snapshot_restored_and_unlogged_cache_rows() {
        let (mut node, _jobs, dir) = direct_node("inventory-snapshot", 1);
        let plan = Plan::default();
        node.sm.apply(1, &Command { origin: 1, seq: 1, ts_ms: 100, kind: CmdKind::Taken { request: R, attempt: 2, worker: 2, plan: plan.clone(), claimed: Vec::new() } });
        node.sm = StateMachine::restore(&node.sm.snapshot());
        assert!(node.confirmed.is_empty(), "a restored snapshot has no volatile confirmation cache");
        let rows = node.confirmed_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].request, rows[0].worker, rows[0].attempt, rows[0].plan_hash), (R, 2, 2, plan_hash(&plan)));
        let other = RequestId { client: R.client, seq: R.seq + 1 };
        node.d_confirm(other, 1, 1, plan.clone(), Source::Client);
        assert_eq!(node.confirmed_rows().len(), 2, "unlogged confirmations must remain visible too");
        node.d_confirm(R, 2, 2, plan, Source::Client);
        assert_eq!(node.confirmed_rows().len(), 2, "cache and log copies are one record");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// D174: a returning server learns the outcomes of its silence from the log, later than the others, and its
    /// cache keeps them longer. Once the log has forgotten an outcome, no server lists it.
    #[tokio::test]
    async fn an_outcome_the_log_recorded_and_forgot_is_not_listed() {
        let (mut node, _jobs, dir) = direct_node("inventory-forgotten", 1);
        let plan = Plan::default();
        let other = RequestId { client: R.client, seq: R.seq + 1 };
        node.d_confirm(R, 2, 1, plan.clone(), Source::Client);
        node.d_confirm(other, 2, 1, plan.clone(), Source::Client);
        let cmd = Command { origin: 2, seq: 1, ts_ms: 100, kind: CmdKind::Taken { request: R, attempt: 1, worker: 2, plan, claimed: vec![] } };
        node.on_apply(Apply::Entry(crate::paxos::Entry { index: 1, cmd }));
        assert_eq!(node.confirmed_rows().len(), 2);
        node.sm.requests.remove(&R);
        assert!(node.confirmed.contains_key(&R), "the cache keeps it for its own time");
        assert_eq!(node.confirmed_rows().iter().map(|r| r.request).collect::<Vec<_>>(), vec![other], "not recorded yet: still listed");
        let _ = std::fs::remove_dir_all(dir);
    }

    // ----- D92, D150: a plan that is never taken (presumed abort) -----

    /// Applies a log record as if it had just been chosen. `origin` 9 is not a node, so the record is
    /// nobody's own proposal.
    fn apply(node: &mut Node, index: u64, kind: CmdKind) {
        node.on_apply(Apply::Entry(crate::paxos::Entry { index, cmd: Command { origin: 9, seq: index, ts_ms: 1, kind } }));
    }

    fn aborted(worker: NodeId) -> CmdKind {
        CmdKind::Aborted { request: R, attempt: 1, worker }
    }

    fn refused(rx: &mut UnboundedReceiver<NodeReply>) -> bool {
        matches!(rx.try_recv(), Ok(NodeReply::TakeRefused { request, worker: 3, attempt: 1 }) if request == R)
    }

    fn acked(rx: &mut UnboundedReceiver<NodeReply>) -> bool {
        matches!(rx.try_recv(), Ok(NodeReply::TakeAck { request }) if request == R)
    }

    /// Node 3 wins R, holds the pump, sends its plan and gives it up when no `Take` comes within 50 ms.
    /// Returns the plan and the client's reply channel.
    fn sent_and_given_up(node: &mut Node, jobs: &std::sync::mpsc::Receiver<Job>) -> Plan {
        node.cfg.take_timeout_ms = 50;
        let mut rx = win_and_claim(node, jobs);
        node.on_event(granted(1, 1_000));
        let (_, _, plan) = plan_reply(&mut rx).expect("the plan goes to the client");
        node.d_duties(node.clock.ms());
        assert_eq!(logged(node, |k| matches!(k, CmdKind::Aborted { .. })), 0, "not before the timeout");
        node.d_duties(node.clock.ms() + 60);
        plan
    }

    #[tokio::test]
    async fn a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it() {
        let (mut node, jobs, dir) = direct_node("abort", 3);
        let _plan = sent_and_given_up(&mut node, &jobs);
        assert_eq!(logged(&node, |k| matches!(k, CmdKind::Aborted { request, attempt: 1, worker: 3 } if *request == R)), 1);
        assert!(node.claiming.contains_key(&R) && node.claim_counters.releases == 0, "the claims are kept until the log decides");
        node.d_duties(node.clock.ms() + 120);
        assert_eq!(node.counters.presumed_aborts, 1, "proposed once");
        apply(&mut node, 1, aborted(3));
        assert_eq!(node.claim_counters.releases, 1, "the pump is given back");
        assert!(node.my_jobs.is_empty() && node.claiming.is_empty() && !node.confirmed.contains_key(&R));
        assert_eq!((node.counters.aborts_released, node.counters.aborts_overruled), (1, 0));
        assert!(matches!(node.sm.request_state(R), RequestState::Aborted { .. } | RequestState::Unknown));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A `Take` that comes while the plan is being given up is answered only once the log has decided:
    /// if `Taken` is first the claims were still held and stay; if `Aborted` is first they are released
    /// and the `Take` is refused. Either way the late record changes nothing.
    #[tokio::test]
    async fn a_take_that_races_the_abort_is_decided_by_the_log() {
        for take_first in [true, false] {
            let (mut node, jobs, dir) = direct_node("abort-race", 3);
            let plan = sent_and_given_up(&mut node, &jobs);
            let (ev, mut ack) = take(R, 3, 1, plan.clone());
            node.on_event(ev);
            let (ev, mut ack2) = take(R, 3, 1, plan.clone());
            node.on_event(ev);
            assert!(ack.try_recv().is_err() && ack2.try_recv().is_err(), "no answer before the log decides");
            assert_eq!(logged(&node, |k| matches!(k, CmdKind::Taken { worker: 3, claimed, .. } if claimed == &vec![PUMP])), 1, "proposed once");
            let taken = CmdKind::Taken { request: R, attempt: 1, worker: 3, plan: plan.clone(), claimed: vec![PUMP] };
            if take_first {
                apply(&mut node, 1, taken);
                apply(&mut node, 2, aborted(3));
                assert!(acked(&mut ack) && acked(&mut ack2), "both copies acknowledged");
                assert_eq!((node.claim_counters.releases, node.counters.aborts_overruled), (0, 1));
                assert!(node.confirmed.contains_key(&R));
                assert!(node.closed_rounds.iter().any(|(_, r)| r.request == R && r.holds(PUMP, node.clock.ms())), "the lease is kept");
            } else {
                apply(&mut node, 1, aborted(3));
                apply(&mut node, 2, taken);
                assert!(refused(&mut ack) && refused(&mut ack2), "both copies refused");
                assert_eq!((node.claim_counters.releases, node.counters.takes_refused), (1, 2));
                assert!(!node.confirmed.contains_key(&R) && node.sm.requests.get(&R).map_or(true, |r| r.done.is_none()));
            }
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[tokio::test]
    async fn a_take_after_the_abort_is_refused_and_confirms_nothing() {
        let (mut node, jobs, dir) = direct_node("abort-late", 3);
        let plan = sent_and_given_up(&mut node, &jobs);
        apply(&mut node, 1, aborted(3));
        let (ev, mut ack) = take(R, 3, 1, plan.clone());
        node.on_event(ev);
        assert!(refused(&mut ack));
        assert!(!node.confirmed.contains_key(&R) && logged(&node, |k| matches!(k, CmdKind::Taken { .. })) == 0);
        // A peer's `AlreadyTaken` and the client's `NotTaken` naming it confirm nothing either.
        node.on_event(Event::Peer(1, PeerMsg::AlreadyTaken { request: R, worker: 3, attempt: 1, plan: plan.clone() }));
        node.on_event(Event::NotTaken { request: R, worker: 3, attempt: 1, plan });
        assert!(!node.confirmed.contains_key(&R));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Another server got the client's `Take` before it heard of the abort: it acknowledged and confirmed.
    /// When the abort is applied it forgets the plan, refuses the `Take` on the client's connection, and
    /// does not record the plan as taken.
    #[tokio::test]
    async fn an_early_confirmation_is_undone_when_the_abort_is_applied() {
        let (mut node, _jobs, dir) = direct_node("abort-undo", 1);
        let (ev, mut ack) = take(R, 3, 1, Plan::default());
        node.on_event(ev);
        assert!(acked(&mut ack) && node.confirmed.contains_key(&R));
        assert!(node.delayed.iter().any(|d| d.1 == R), "its turn to record the plan is scheduled");
        apply(&mut node, 1, aborted(3));
        assert!(refused(&mut ack), "the client hears that the plan is void");
        assert!(!node.confirmed.contains_key(&R) && !node.delayed.iter().any(|d| d.1 == R));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A request whose plan was given up is neither overdue nor re-bid when its worker is suspected: it
    /// waits for the client's retry, which starts attempt 2 at once.
    #[tokio::test]
    async fn a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt() {
        let (mut node, _jobs, dir) = direct_node("abort-retry", 1);
        let _rx = submit(&mut node, R);
        node.on_event(bid(2, 1, COST_ONE, None));
        node.on_event(bid(3, 1, 0, None));
        assert_eq!(round(&node, 1).winner, Some(3));
        apply(&mut node, 1, aborted(3));
        node.sm.config.work_timeout_ms = 100;
        node.d_duties(node.clock.ms() + 200);
        let now = node.clock.ms();
        node.d_suspect(3, now, 500);
        assert!(bids_sent(&node, 2).is_empty(), "not overdue, not re-bid");
        let _retry = submit(&mut node, R);
        assert_eq!(bids_sent(&node, 2), vec![(2, None), (3, None)], "the retry opens attempt 2, leaving nobody out");
        assert_eq!(node.counters.retries_after_abort, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The worker itself: after the release, a retry starts attempt 2; while the plan is being given up a
    /// retry does not get it again.
    #[tokio::test]
    async fn the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it() {
        let (mut node, jobs, dir) = direct_node("abort-retry-worker", 3);
        let _plan = sent_and_given_up(&mut node, &jobs);
        let mut again = submit(&mut node, R);
        assert!(plan_reply(&mut again).is_none(), "a plan being given up is not sent again");
        apply(&mut node, 1, aborted(3));
        let _retry = submit(&mut node, R);
        assert_eq!(bids_sent(&node, 2), vec![(1, None), (2, None)]);
        // A late round of attempt 1 does not start a plan.
        node.d_start(R, 1, None);
        assert!(!node.my_jobs.contains_key(&R));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With `--record off` nothing decides between a late `Take` and the abort, so the claims are released
    /// at the timeout and a later `Take` is refused by this server.
    #[tokio::test]
    async fn with_record_off_the_plan_is_released_at_the_timeout() {
        let (mut node, jobs, dir) = direct_node("abort-off", 3);
        node.cfg.record = RecordMode::Off;
        let plan = sent_and_given_up(&mut node, &jobs);
        assert_eq!(logged(&node, |k| matches!(k, CmdKind::Aborted { .. })), 0);
        assert_eq!((node.claim_counters.releases, node.counters.aborts_released), (1, 1));
        let (ev, mut ack) = take(R, 3, 1, plan);
        node.on_event(ev);
        assert!(refused(&mut ack));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_take_in_time_is_not_given_up() {
        let (mut node, jobs, dir) = direct_node("abort-none", 3);
        node.cfg.take_timeout_ms = 50;
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let (_, _, plan) = plan_reply(&mut rx).unwrap();
        let (ev, mut ack) = take(R, 3, 1, plan);
        node.on_event(ev);
        assert!(acked(&mut ack));
        node.d_duties(node.clock.ms() + 1_000);
        assert_eq!((node.counters.presumed_aborts, logged(&node, |k| matches!(k, CmdKind::Aborted { .. }))), (0, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// D157, found by the campaign: under overload a `Take` waits in the event queue behind the load
    /// while the abort's timer runs on the tick. A plan whose `Take` has arrived is not given up.
    #[tokio::test]
    async fn a_take_waiting_in_the_queue_defers_the_abort() {
        let (mut node, jobs, dir) = direct_node("abort-queued", 3);
        node.cfg.take_timeout_ms = 50;
        let mut rx = win_and_claim(&mut node, &jobs);
        node.on_event(granted(1, 1_000));
        let (_, _, plan) = plan_reply(&mut rx).unwrap();
        let later = node.clock.ms() + 60;
        assert!(node.d_abort_due(later));
        let (queued, _ack) = take(R, 3, 1, plan);
        node.answers_waiting = [queued].iter().filter_map(answer_for).collect();
        node.d_duties(later);
        assert_eq!((node.counters.presumed_aborts, node.counters.aborts_deferred), (0, 1), "the Take that waits is handled first");
        node.answers_waiting.clear();
        node.d_duties(later);
        assert_eq!(node.counters.presumed_aborts, 1, "without it, the plan is given up");
        let _ = std::fs::remove_dir_all(dir);
    }
}
