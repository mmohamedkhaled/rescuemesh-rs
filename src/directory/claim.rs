//! Claims, decided by the resource itself.
//!
//! A server (for a plan) or a user client (directly) sends a claim to the resource's owner. The owner
//! holds each of its items for at most one request at a time:
//!
//! - free: the claim is granted for `lease_ms`, on the owner's own clock;
//! - held by the same request and attempt: the same grant again (a retry, or the next plan of that attempt);
//! - an attempt lower than one already seen for that request: refused, it has been superseded;
//! - held by a different request, by an older attempt of the same request, or by another claimer of the
//!   same attempt: refused. Claims never wait. (Until design log D89 a newer attempt took the item
//!   over, and until D93 two claimers of one attempt shared it; but the client may already have taken
//!   the holder's plan, so its lease stands.)
//!
//! A release counts only if it names the holder, claimer included. Every grant, release and expiry
//! changes the owner's row (availability, version + 1), so the directory shows it within one heartbeat.
//!
//! `ClaimTable` is the owner's side, `ClaimRound` the claimer's: claim every item a plan needs; if any
//! is refused, release the others. Both are plain state machines with no I/O; time is an argument.
//!
//! Claims made offline (design log D130-D132). A claimer that cannot reach the owner may claim on its
//! own, as a speculative claim, and send it on reconnect as `ClaimMsg::Speculative` with the row key it
//! last saw. The owner stays the only authority:
//!
//! - the item is free and has not changed since the claimer saw it: granted;
//! - the item is free but changed meanwhile (someone held it and let it go): granted all the same, and
//!   counted as a past overlap if the claimer had acted (both used it, but nobody else counts on it now);
//! - someone else holds it and the claimer had not acted: refused `Stale`, the claimer drops its claim;
//! - someone else holds it and the claimer had acted: a contest. The item is `Reconciling` until every
//!   loser has undone its action and sent `Withdraw`, or the losers' own leases have run out. The owner
//!   reports the contest to the shared log, so all three servers show it, and refuses every other claim
//!   on the item while it lasts.
//!
//! The rule kept: an item is held by one party, or it is in a contest that names everyone else who
//! counts on it. It is never held silently by two.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::msg::{ClaimMsg, Claimer, Key, RefuseReason, ResourceRef};
use super::owner::Owner;
use crate::types::{ContestId, ContestReport, Contested, Party, RequestId, Resolution};

#[derive(Clone, Serialize, Deserialize)]
struct Holder {
    request: RequestId,
    attempt: u32,
    /// Who claimed it. Without the log two servers can plan one attempt (design log D93).
    claimer: Claimer,
    /// The latest plan of that attempt that claimed the item.
    plan: u32,
    since_ms: u64,
    until_ms: u64,
    /// The owner's row version that first showed this grant.
    version: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimStats {
    pub granted: u64,
    /// Claims answered with a grant the requester already had.
    pub repeated: u64,
    /// Claims refused because another claim of the same request holds the item: an older attempt
    /// (design log D89; before, the newer attempt took it over), or the same attempt from another
    /// claimer (D93; before, they shared the grant).
    pub refused_same_request: u64,
    pub refused_held: u64,
    pub refused_superseded: u64,
    pub refused_unknown: u64,
    pub released: u64,
    /// Releases that did not name the holder.
    pub ignored_releases: u64,
    pub expired: u64,
}

/// One contest at an owner: the party holding the item, and the losers who also count on it, each
/// until its own lease runs out on this owner's clock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contest {
    pub id: ContestId,
    pub holder: Party,
    pub losers: BTreeMap<Party, u64>,
    pub since_ms: u64,
}

/// What happened to claims made offline, at one owner (design log D135 measures these).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictStats {
    /// Speculative claims granted: the item was free and unchanged since the claimer saw it.
    pub spec_granted: u64,
    /// Granted although the item had changed meanwhile, and the claimer had acted: both used it.
    pub spec_past_overlap: u64,
    /// Granted although the item had changed meanwhile; the claimer had not acted.
    pub spec_granted_changed: u64,
    /// A speculative claim answered again (a retry) with the grant it already had.
    pub spec_repeated: u64,
    /// Refused `Stale`: held by another, and the claimer had not acted.
    pub spec_stale: u64,
    /// Contests opened, and losers that joined one (the first included).
    pub contests_opened: u64,
    pub contest_losers: u64,
    pub withdrawn: u64,
    /// Contests closed because every loser withdrew, or because the losers' leases ran out.
    pub closed_withdrawn: u64,
    pub closed_lease: u64,
    /// Total time contests stayed open, on the owner's clock, and the part of it for contests closed by
    /// withdrawal.
    pub reconciling_ms: u64,
    pub reconciling_ms_withdrawn: u64,
    /// Claims refused because the item was in a contest.
    pub refused_contested: u64,
    /// Withdrawals that named no loser of an open contest (late copies).
    pub ignored_withdrawals: u64,
}

/// The owner's contests and what it must still tell the shared log (design log D131, D132). Saved with
/// the claim table by a persistent owner (checkpoint version 3).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ContestBook {
    /// The row key at which each item last changed holder (granted, released, expired).
    changed: BTreeMap<u32, Key>,
    pub open: BTreeMap<u32, Contest>,
    next: u64,
    /// Reports not yet acknowledged by the shared log, by number.
    pub reports: BTreeMap<u64, ContestReport>,
    next_report: u64,
    pub stats: ConflictStats,
}

/// The owner's record of who holds each of its items.
#[derive(Clone, Serialize, Deserialize)]
pub struct ClaimTable {
    lease_ms: u64,
    /// How long the highest attempt seen for a request is remembered.
    retain_ms: u64,
    holders: BTreeMap<u32, Holder>,
    /// Highest attempt seen per request, and when it was last seen.
    attempts: BTreeMap<RequestId, (u32, u64)>,
    pub stats: ClaimStats,
    /// Kept out of this encoding, so that checkpoints of versions 1 and 2 still read; a persistent owner
    /// saves it next to the table (version 3).
    #[serde(skip)]
    pub contests: ContestBook,
}

impl ClaimTable {
    /// A recovered owner's monotonic clock starts afresh. Conservatively keep
    /// every saved holder for its whole original grant length; never trust a
    /// wall clock or shorten an old grant because the configuration changed.
    pub(crate) fn recover(&mut self, owner: &mut Owner, now_ms: u64) {
        for (item, h) in &mut self.holders {
            let duration = h.until_ms.saturating_sub(h.since_ms).max(1);
            h.since_ms = now_ms;
            h.until_ms = now_ms.saturating_add(duration);
            owner.set_available(*item, false);
        }
        for (_, seen_ms) in self.attempts.values_mut() {
            *seen_ms = now_ms;
        }
        // Contests keep what was left of the losers' leases, counted from now; their items stay taken.
        // Every item counts as changed: a claim made offline against the old incarnation is not trusted.
        for c in self.contests.open.values_mut() {
            let since = c.since_ms;
            for until in c.losers.values_mut() {
                *until = now_ms.saturating_add(until.saturating_sub(since).max(1));
            }
            c.since_ms = now_ms;
        }
        let contested: Vec<u32> = self.contests.open.keys().copied().collect();
        for item in contested {
            owner.set_available(item, false);
        }
        let key = owner.row().key();
        for it in owner.row().resources.iter() {
            self.contests.changed.insert(it.item, key);
        }
    }

    /// `lease_ms` comes from the shared configuration (`SharedConfig::lease_ms`); `retain_ms` should be
    /// at least as long as a request can be retried (`SharedConfig::retain_ms`).
    pub fn new(lease_ms: u64, retain_ms: u64) -> Self {
        ClaimTable { lease_ms: lease_ms.max(1), retain_ms, holders: BTreeMap::new(), attempts: BTreeMap::new(), stats: ClaimStats::default(), contests: ContestBook::default() }
    }

    /// The contest on `item`, if it is `Reconciling`.
    pub fn contest(&self, item: u32) -> Option<&Contest> {
        self.contests.open.get(&item)
    }

    /// A new lease length applies to grants from now on.
    pub fn set_lease_ms(&mut self, lease_ms: u64) {
        self.lease_ms = lease_ms.max(1);
    }

    /// The `(request, attempt)` holding `item`, if any.
    pub fn holder(&self, item: u32) -> Option<(RequestId, u32)> {
        self.holders.get(&item).map(|h| (h.request, h.attempt))
    }

    /// The `(request, attempt, claimer)` holding `item`, if any.
    pub fn holder_of(&self, item: u32) -> Option<(RequestId, u32, Claimer)> {
        self.holders.get(&item).map(|h| (h.request, h.attempt, h.claimer))
    }

    /// When the lease on `item` runs out, on this owner's clock, if it is held.
    pub fn lease_until(&self, item: u32) -> Option<u64> {
        self.holders.get(&item).map(|h| h.until_ms)
    }

    /// When the next lease runs out (a holder's, or a contest loser's), if any.
    pub fn next_expiry_ms(&self) -> Option<u64> {
        let losers = self.contests.open.values().flat_map(|c| c.losers.values().copied());
        self.holders.values().map(|h| h.until_ms).chain(losers).min()
    }

    /// Handle one message sent to `owner`; the answer to send back, if any. Releases have none.
    pub fn handle(&mut self, owner: &mut Owner, msg: &ClaimMsg, now_ms: u64) -> Option<ClaimMsg> {
        match msg {
            ClaimMsg::Claim { item, request, attempt, plan, claimer } => Some(self.claim(owner, *item, *request, *attempt, *plan, *claimer, now_ms)),
            ClaimMsg::Release { item, request, attempt, plan, claimer } => {
                self.release(owner, *item, *request, *attempt, *plan, *claimer, now_ms);
                None
            }
            ClaimMsg::Speculative { item, request, claimer, seen, acted, left_ms } => Some(self.speculative(owner, *item, Party { request: *request, claimer: *claimer }, *seen, *acted, *left_ms, now_ms)),
            ClaimMsg::Withdraw { item, request, claimer } => {
                self.withdraw(owner, *item, Party { request: *request, claimer: *claimer }, now_ms);
                None
            }
            ClaimMsg::Granted { .. } | ClaimMsg::Refused { .. } => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn claim(&mut self, owner: &mut Owner, item: ResourceRef, request: RequestId, attempt: u32, plan: u32, claimer: Claimer, now_ms: u64) -> ClaimMsg {
        // A lease that has just run out must not refuse anyone.
        self.expire(owner, now_ms);
        let refuse = |reason, version, held_for_ms| ClaimMsg::Refused { item, request, attempt, plan, reason, version, held_for_ms };
        if item.owner != owner.id() || !owner.row().resources.iter().any(|it| it.item == item.item) {
            self.stats.refused_unknown += 1;
            return refuse(RefuseReason::NoSuchItem, owner.row().version, 0);
        }
        // A request's attempts only go up: a lower one has been superseded.
        let seen = self.attempts.entry(request).or_insert((attempt, now_ms));
        if attempt < seen.0 {
            self.stats.refused_superseded += 1;
            return refuse(RefuseReason::Superseded, owner.row().version, 0);
        }
        *seen = (attempt, now_ms);
        match self.holders.get_mut(&item.item) {
            Some(h) if h.request == request && h.attempt == attempt && h.claimer == claimer => {
                // The same grant, with what is left of it.
                h.plan = h.plan.max(plan);
                self.stats.repeated += 1;
                return ClaimMsg::Granted { item, request, attempt, plan, lease_ms: h.until_ms.saturating_sub(now_ms), version: h.version };
            }
            // Another claim of this request holds it: an older attempt (a higher one would have been
            // refused above as superseded), or this attempt planned by another server. It is neither
            // taken over (design log D89) nor shared (D93): the client may already have taken the
            // holder's plan, which counts on the item until its lease ends.
            Some(h) if h.request == request => {
                self.stats.refused_same_request += 1;
                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));
            }
            Some(h) => {
                self.stats.refused_held += 1;
                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));
            }
            None => {}
        }
        // Free, but losers of a contest still count on it: nobody else gets it until the contest ends.
        if let Some(c) = self.contests.open.get(&item.item) {
            self.contests.stats.refused_contested += 1;
            return refuse(RefuseReason::Contested, owner.row().version, now_ms.saturating_sub(c.since_ms));
        }
        self.stats.granted += 1;
        let (version, lease_ms) = self.grant(owner, item.item, request, attempt, claimer, plan, self.lease_ms, now_ms);
        ClaimMsg::Granted { item, request, attempt, plan, lease_ms, version }
    }

    /// Give `item` to a claimer for `lease_ms`. Returns the row version that shows it, and the lease.
    #[allow(clippy::too_many_arguments)]
    fn grant(&mut self, owner: &mut Owner, item: u32, request: RequestId, attempt: u32, claimer: Claimer, plan: u32, lease_ms: u64, now_ms: u64) -> (u64, u64) {
        let version = owner.set_available(item, false);
        self.contests.changed.insert(item, owner.row().key());
        let until_ms = now_ms.saturating_add(lease_ms);
        self.holders.insert(item, Holder { request, attempt, claimer, plan, since_ms: now_ms, until_ms, version });
        (version, lease_ms)
    }

    /// The holder of `item` is gone (released, or its lease ran out). The item is free again unless a
    /// contest still names losers who count on it.
    fn vacate(&mut self, owner: &mut Owner, item: u32) {
        self.holders.remove(&item);
        if !self.contests.open.contains_key(&item) {
            owner.set_available(item, true);
            self.contests.changed.insert(item, owner.row().key());
        }
    }

    /// A claim made offline, sent on reconnect (design log D131). See the module comment for the rule.
    #[allow(clippy::too_many_arguments)]
    fn speculative(&mut self, owner: &mut Owner, item: ResourceRef, party: Party, seen: Key, acted: bool, left_ms: u64, now_ms: u64) -> ClaimMsg {
        self.expire(owner, now_ms);
        let (request, version) = (party.request, owner.row().version);
        let refuse = |reason, held_for_ms| ClaimMsg::Refused { item, request, attempt: 0, plan: 0, reason, version, held_for_ms };
        if item.owner != owner.id() || !owner.row().resources.iter().any(|it| it.item == item.item) {
            self.stats.refused_unknown += 1;
            return refuse(RefuseReason::NoSuchItem, 0);
        }
        let holder = self.holders.get(&item.item).map(|h| (Party { request: h.request, claimer: h.claimer }, h.until_ms, h.version, h.since_ms));
        // A retry of a claim that is already a loser, or already the holder: the same answer again.
        if let Some(c) = self.contests.open.get_mut(&item.item) {
            if let Some(until) = c.losers.get_mut(&party) {
                *until = (*until).max(now_ms.saturating_add(left_ms));
                let since = c.since_ms;
                return refuse(RefuseReason::Contested, now_ms.saturating_sub(since));
            }
        }
        if let Some((h, until_ms, hv, _)) = holder {
            if h == party {
                self.contests.stats.spec_repeated += 1;
                return ClaimMsg::Granted { item, request, attempt: 0, plan: 0, lease_ms: until_ms.saturating_sub(now_ms), version: hv };
            }
        }
        let other = holder.map(|(h, ..)| h).or_else(|| self.contests.open.get(&item.item).map(|c| c.holder));
        match other {
            // Someone else counts on it: a holder, or the holder and losers of an open contest.
            Some(h) => {
                if !acted {
                    self.contests.stats.spec_stale += 1;
                    let held_for = holder.map_or(0, |(.., since)| now_ms.saturating_sub(since));
                    return refuse(RefuseReason::Stale, held_for);
                }
                let until = now_ms.saturating_add(left_ms);
                let book = &mut self.contests;
                book.stats.contest_losers += 1;
                let opened = !book.open.contains_key(&item.item);
                if opened {
                    book.stats.contests_opened += 1;
                    book.next += 1;
                    let id = ContestId { epoch: owner.row().incarnation, n: book.next };
                    book.open.insert(item.item, Contest { id, holder: h, losers: BTreeMap::new(), since_ms: now_ms });
                }
                let c = book.open.get_mut(&item.item).unwrap();
                c.losers.insert(party, until);
                let report = ContestReport::Open { item: Contested::Resource(item), id: c.id, holder: c.holder, losers: c.losers.keys().copied().collect() };
                let since = c.since_ms;
                book.next_report += 1;
                book.reports.insert(book.next_report, report);
                // The item stays taken while the contest lasts, even if its holder lets it go.
                if owner.row().resources.iter().any(|it| it.item == item.item && it.available) {
                    owner.set_available(item.item, false);
                }
                refuse(RefuseReason::Contested, now_ms.saturating_sub(since))
            }
            None => {
                let changed = self.contests.changed.get(&item.item).is_some_and(|k| *k > seen);
                if !changed {
                    self.contests.stats.spec_granted += 1;
                } else if acted {
                    self.contests.stats.spec_past_overlap += 1;
                } else {
                    self.contests.stats.spec_granted_changed += 1;
                }
                // The claimer counts on it for what is left of its own lease, no longer.
                let (version, lease_ms) = self.grant(owner, item.item, request, 0, party.claimer, 0, left_ms.max(1), now_ms);
                ClaimMsg::Granted { item, request, attempt: 0, plan: 0, lease_ms, version }
            }
        }
    }

    /// A loser undid its action (design log D131): it no longer counts on the item.
    fn withdraw(&mut self, owner: &mut Owner, item: ResourceRef, party: Party, now_ms: u64) {
        self.expire(owner, now_ms);
        let removed = item.owner == owner.id() && self.contests.open.get_mut(&item.item).is_some_and(|c| c.losers.remove(&party).is_some());
        if !removed {
            self.contests.stats.ignored_withdrawals += 1;
            return;
        }
        self.contests.stats.withdrawn += 1;
        if self.contests.open[&item.item].losers.is_empty() {
            self.close(owner, item.item, Resolution::Withdrawn, now_ms);
        }
    }

    /// Close the contest on `item` and tell the shared log; free the item if nobody holds it.
    fn close(&mut self, owner: &mut Owner, item: u32, how: Resolution, now_ms: u64) {
        let Some(c) = self.contests.open.remove(&item) else { return };
        let book = &mut self.contests;
        book.stats.reconciling_ms += now_ms.saturating_sub(c.since_ms);
        match how {
            Resolution::Withdrawn => {
                book.stats.closed_withdrawn += 1;
                book.stats.reconciling_ms_withdrawn += now_ms.saturating_sub(c.since_ms);
            }
            _ => book.stats.closed_lease += 1,
        }
        book.next_report += 1;
        book.reports.insert(book.next_report, ContestReport::Close { item: Contested::Resource(ResourceRef { owner: owner.id(), item }), id: c.id, how });
        if !self.holders.contains_key(&item) {
            owner.set_available(item, true);
            self.contests.changed.insert(item, owner.row().key());
        }
    }

    /// The shared log has recorded report `n`: it need not be sent again.
    pub fn reported(&mut self, n: u64) {
        self.contests.reports.remove(&n);
    }

    #[allow(clippy::too_many_arguments)]
    fn release(&mut self, owner: &mut Owner, item: ResourceRef, request: RequestId, attempt: u32, plan: u32, claimer: Claimer, now_ms: u64) {
        self.expire(owner, now_ms);
        let named =
            item.owner == owner.id() && self.holders.get(&item.item).is_some_and(|h| h.request == request && h.attempt == attempt && h.claimer == claimer && plan >= h.plan);
        if !named {
            self.stats.ignored_releases += 1;
            return;
        }
        self.vacate(owner, item.item);
        self.stats.released += 1;
    }

    /// End leases that have run out on this owner's clock. Returns how many ended.
    pub fn expire(&mut self, owner: &mut Owner, now_ms: u64) -> usize {
        let ended: Vec<u32> = self.holders.iter().filter(|(_, h)| h.until_ms <= now_ms).map(|(item, _)| *item).collect();
        for item in &ended {
            self.vacate(owner, *item);
            self.stats.expired += 1;
        }
        // Losers whose own leases ran out no longer count on the item; a contest with none left ends.
        let mut over = Vec::new();
        for (item, c) in self.contests.open.iter_mut() {
            c.losers.retain(|_, until| *until > now_ms);
            if c.losers.is_empty() {
                over.push(*item);
            }
        }
        for item in over {
            self.close(owner, item, Resolution::LeaseEnded, now_ms);
        }
        let (holders, retain_ms) = (&self.holders, self.retain_ms);
        self.attempts.retain(|req, (_, seen_ms)| now_ms.saturating_sub(*seen_ms) < retain_ms || holders.values().any(|h| h.request == *req));
        ended.len()
    }
}

// ---------------------------------------------------------------------------
// The claimer's side
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct RoundConfig {
    /// Re-send a claim that has no answer after this long.
    pub retry_ms: u64,
    /// Give up after this many sends of one claim.
    pub tries: u32,
}

impl Default for RoundConfig {
    fn default() -> Self {
        RoundConfig { retry_ms: 200, tries: 5 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Answer {
    Waiting,
    /// Held until `until_ms` on the claimer's clock: the first send plus the lease left at the answer.
    /// The resource answered after the first send, so its own lease ends no earlier than this.
    Granted {
        until_ms: u64,
        version: u64,
    },
    Refused {
        reason: RefuseReason,
        version: u64,
        held_for_ms: u64,
    },
    Released,
}

struct Slot {
    first_ms: u64,
    last_ms: u64,
    sends: u32,
    answer: Answer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoundState {
    /// Some answers are missing.
    Claiming,
    /// Every item was granted.
    Held,
    /// An item was refused, or an answer never came; everything else has been released.
    Failed,
    /// The claimer released the items itself (the plan is done, or the shared log did not accept it).
    Released,
}

/// A refused item, for the planner to leave out next time and for the counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub item: ResourceRef,
    pub reason: RefuseReason,
    pub version: u64,
    pub held_for_ms: u64,
}

/// One plan's claims: all of its items, or none.
pub struct ClaimRound {
    pub request: RequestId,
    pub attempt: u32,
    pub plan: u32,
    claimer: Claimer,
    cfg: RoundConfig,
    slots: BTreeMap<ResourceRef, Slot>,
    state: RoundState,
}

impl ClaimRound {
    /// Start claiming `items`; returns the round and the claims to send (each to its item's owner).
    pub fn start(request: RequestId, attempt: u32, plan: u32, claimer: Claimer, items: &[ResourceRef], cfg: RoundConfig, now_ms: u64) -> (Self, Vec<ClaimMsg>) {
        let slots: BTreeMap<ResourceRef, Slot> = items.iter().map(|it| (*it, Slot { first_ms: now_ms, last_ms: now_ms, sends: 1, answer: Answer::Waiting })).collect();
        let mut round = ClaimRound { request, attempt, plan, claimer, cfg, slots, state: RoundState::Claiming };
        let sends = round.slots.keys().map(|it| round.claim(*it)).collect();
        if round.slots.is_empty() {
            round.state = RoundState::Held;
        }
        (round, sends)
    }

    fn claim(&self, item: ResourceRef) -> ClaimMsg {
        ClaimMsg::Claim { item, request: self.request, attempt: self.attempt, plan: self.plan, claimer: self.claimer }
    }

    fn release(&self, item: ResourceRef) -> ClaimMsg {
        ClaimMsg::Release { item, request: self.request, attempt: self.attempt, plan: self.plan, claimer: self.claimer }
    }

    pub fn state(&self) -> RoundState {
        self.state
    }

    /// Take in an answer from an owner. Returns releases to send: after a refusal, the items already
    /// granted or still unanswered; after the round is over, any grant that arrives late.
    pub fn on_answer(&mut self, msg: &ClaimMsg) -> Vec<ClaimMsg> {
        let (item, request, attempt, plan) = match msg {
            ClaimMsg::Granted { item, request, attempt, plan, .. } | ClaimMsg::Refused { item, request, attempt, plan, .. } => (*item, *request, *attempt, *plan),
            _ => return Vec::new(),
        };
        if (request, attempt, plan) != (self.request, self.attempt, self.plan) {
            return Vec::new();
        }
        let open = self.state == RoundState::Claiming;
        let Some(slot) = self.slots.get_mut(&item) else { return Vec::new() };
        enum Next {
            Nothing,
            CheckHeld,
            Release,
            GiveUp,
        }
        let next = match msg {
            ClaimMsg::Granted { lease_ms, version, .. } => match slot.answer {
                Answer::Waiting if open => {
                    slot.answer = Answer::Granted { until_ms: slot.first_ms + lease_ms, version: *version };
                    Next::CheckHeld
                }
                Answer::Granted { ref mut until_ms, .. } => {
                    // A second answer to the same claim: if it leaves less time, the earlier end stands.
                    *until_ms = (*until_ms).min(slot.first_ms + lease_ms);
                    Next::Nothing
                }
                // Late: the round is over, or this item was given up already.
                _ => Next::Release,
            },
            ClaimMsg::Refused { reason, version, held_for_ms, .. } => match slot.answer {
                Answer::Waiting if open => {
                    slot.answer = Answer::Refused { reason: *reason, version: *version, held_for_ms: *held_for_ms };
                    Next::GiveUp
                }
                _ => Next::Nothing,
            },
            _ => Next::Nothing,
        };
        match next {
            Next::Nothing => Vec::new(),
            Next::CheckHeld => {
                if self.slots.values().all(|s| matches!(s.answer, Answer::Granted { .. })) {
                    self.state = RoundState::Held;
                }
                Vec::new()
            }
            Next::Release => vec![self.release(item)],
            Next::GiveUp => self.give_up(RoundState::Failed),
        }
    }

    /// Re-send claims that have no answer yet; give up on the round when one has been sent `tries` times.
    pub fn tick(&mut self, now_ms: u64) -> Vec<ClaimMsg> {
        if self.state != RoundState::Claiming {
            return Vec::new();
        }
        let due: Vec<ResourceRef> =
            self.slots.iter().filter(|(_, s)| s.answer == Answer::Waiting && now_ms.saturating_sub(s.last_ms) >= self.cfg.retry_ms).map(|(it, _)| *it).collect();
        if due.iter().any(|it| self.slots[it].sends >= self.cfg.tries) {
            return self.give_up(RoundState::Failed);
        }
        let mut out = Vec::new();
        for it in due {
            let slot = self.slots.get_mut(&it).unwrap();
            slot.last_ms = now_ms;
            slot.sends += 1;
            out.push(self.claim(it));
        }
        out
    }

    /// Release everything: the plan is done, or the shared log did not accept it.
    pub fn release_all(&mut self) -> Vec<ClaimMsg> {
        if matches!(self.state, RoundState::Failed | RoundState::Released) {
            return Vec::new();
        }
        self.give_up(RoundState::Released)
    }

    /// Release every item that may be held: granted ones, and unanswered ones whose claim may have
    /// arrived although its answer did not.
    fn give_up(&mut self, state: RoundState) -> Vec<ClaimMsg> {
        self.state = state;
        let mut out = Vec::new();
        let items: Vec<ResourceRef> = self.slots.iter().filter(|(_, s)| matches!(s.answer, Answer::Waiting | Answer::Granted { .. })).map(|(it, _)| *it).collect();
        for it in items {
            self.slots.get_mut(&it).unwrap().answer = Answer::Released;
            out.push(self.release(it));
        }
        out
    }

    /// Whether this claimer may count on `item` now: granted, not released, and its lease (as the
    /// claimer measures it) not over.
    pub fn holds(&self, item: ResourceRef, now_ms: u64) -> bool {
        matches!(self.slots.get(&item).map(|s| &s.answer), Some(Answer::Granted { until_ms, .. }) if now_ms < *until_ms)
    }

    /// When the first of the round's leases ends, on the claimer's clock; `None` unless every item is held.
    pub fn held_until(&self) -> Option<u64> {
        if self.state != RoundState::Held {
            return None;
        }
        self.slots.values().filter_map(|s| if let Answer::Granted { until_ms, .. } = s.answer { Some(until_ms) } else { None }).min()
    }

    /// The version each granted item was granted at.
    pub fn granted(&self) -> Vec<(ResourceRef, u64)> {
        self.slots.iter().filter_map(|(it, s)| if let Answer::Granted { version, .. } = s.answer { Some((*it, version)) } else { None }).collect()
    }

    pub fn refusals(&self) -> Vec<Refusal> {
        self.slots
            .iter()
            .filter_map(|(it, s)| if let Answer::Refused { reason, version, held_for_ms } = s.answer { Some(Refusal { item: *it, reason, version, held_for_ms }) } else { None })
            .collect()
    }

    pub fn items(&self) -> impl Iterator<Item = &ResourceRef> {
        self.slots.keys()
    }
}
