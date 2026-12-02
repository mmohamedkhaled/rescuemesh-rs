//! Claims made offline, and what happens to them on reconnect (design log D130-D135).
//!
//! A peer that cannot reach a resource's owner may still claim the resource, as a *speculative* claim:
//! it records the claim locally with the owner's row key it last saw (`seen`), and says whether it has
//! already acted on it (`acted`: it sent a responder, say, which it cannot simply take back). A claim
//! that has not been acted on may not be acted on until the owner confirms it.
//!
//! On reconnect (student 3's offline client hands its logged claims to `LiveReconciler`, D139), each claim goes to
//! its owner as `ClaimMsg::Speculative`, with what is left of its own lease. The owner decides
//! (`directory::claim`): granted, refused `Stale` (lost; it had not acted), or `Contested` (lost after
//! acting). A contested claim must undo its action (`Effect::Undo`); once the application has done so it
//! calls `undone`, which sends `Withdraw`, and the owner closes the contest when every loser has.
//!
//! A claim counts on its item (`believes`) from the moment it is made until it is lost, withdrawn, or
//! its lease runs out, and while it is speculative the application must label it so (`is_speculative`).
//!
//! The `Reconciler` core has no I/O; time is an argument. `OwnerLinks` sends its messages to the owners
//! over TCP, and `LiveReconciler` is the hand-off with student 3's offline client (design log D139):
//! the claims of a reconnection go out, and their outcomes come back for the offline log.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::io::BufWriter;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::client::Client;
use crate::directory::claim::{Refusal, RoundConfig, RoundState};
use crate::directory::msg::{ClaimMsg, Claimer, ClientId, Key, RefuseReason, ResourceRef};
use crate::directory::net::DirectClaim;
use crate::net::{encode, read_frame, write_frame};
use crate::peer::offline::{ClaimOutcome, LogStore, OfflineClient};
use crate::types::{ClientOp, Frame, OpResult, RequestId, TaskOutcome, TaskRef};
use crate::util::now_ms;

/// One claim made while the owner could not be reached, as the local log keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfflineClaim {
    pub item: ResourceRef,
    /// A request ID of the claimer's own, so that a retry is recognized.
    pub request: RequestId,
    /// The owner's row key `(incarnation, version)` the claimer last saw showing the item free.
    pub seen: Key,
    /// When the claim was made, on the claimer's clock, and for how long it may count on the item.
    pub made_ms: u64,
    pub lease_ms: u64,
    /// The claimer already acted on it.
    pub acted: bool,
}

impl OfflineClaim {
    /// A claim in the contract's form (`peer::msg::OfflineClaim`, D100, D138), as student 3's local log
    /// hands it over. A task claim is `None`: tasks go to the log (`ClientOp::ClaimTask`, D134).
    pub fn from_contract(c: &crate::peer::msg::OfflineClaim) -> Option<OfflineClaim> {
        match c.target {
            crate::peer::msg::ClaimTarget::Resource(item) => {
                Some(OfflineClaim { item, request: c.request, seen: c.seen, made_ms: c.made_ms, lease_ms: c.lease_ms, acted: c.acted })
            }
            crate::peer::msg::ClaimTarget::Task(_) => None,
        }
    }

    /// The claim in the contract's form, for the local log: what `from_contract` reads back.
    pub fn to_contract(&self, claimer: crate::peer::msg::PeerId) -> crate::peer::msg::OfflineClaim {
        crate::peer::msg::OfflineClaim {
            target: crate::peer::msg::ClaimTarget::Resource(self.item),
            claimer,
            seen: self.seen,
            made_ms: self.made_ms,
            request: self.request,
            lease_ms: self.lease_ms,
            acted: self.acted,
        }
    }

    fn ends_ms(&self) -> u64 {
        self.made_ms.saturating_add(self.lease_ms)
    }
}

/// Where a claim stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecState {
    /// Made offline, not sent yet.
    Offline,
    /// Sent to the owner, no answer yet.
    Sent { sends: u32, last_ms: u64 },
    /// The owner granted it: no longer speculative.
    Held,
    /// Lost before the claimer acted on it.
    Lost,
    /// Lost after acting: the claimer must undo, then withdraw.
    Contested,
    /// Undone; `Withdraw` is on its way to the owner.
    Withdrawing { sends: u32, last_ms: u64 },
    /// Over: its lease ran out, or its withdrawal was sent enough times.
    Ended,
}

/// What the application must know or do about a claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    /// The owner granted it: it is no longer speculative.
    Confirmed(ResourceRef),
    /// It lost before being acted on: drop it.
    Lost(ResourceRef),
    /// It lost after being acted on: undo what was done, then call `undone`.
    Undo(ResourceRef),
    /// Its lease ran out (it was never confirmed, or the grant is over).
    Expired(ResourceRef),
}

#[derive(Clone, Debug)]
pub struct ReconcileConfig {
    /// Re-send a claim or a withdrawal that has no answer after this long.
    pub retry_ms: u64,
    /// Sends of one message before giving up for now (a claim waits for the next reconnect).
    pub tries: u32,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        ReconcileConfig { retry_ms: 200, tries: 5 }
    }
}

/// Counts for the measurements of design log D135.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    pub made: u64,
    pub sent: u64,
    pub confirmed: u64,
    pub lost: u64,
    pub contested: u64,
    pub withdrawn: u64,
    pub expired: u64,
    /// From reconnect to the owner's answer, summed over answered claims (ms), and how many.
    pub answer_ms: u64,
    pub answered: u64,
}

struct Entry {
    claim: OfflineClaim,
    state: SpecState,
    /// Sent at least once: the owner may have it as it was then, so it may no longer be acted on, and an
    /// answer is taken even after the claimer stopped waiting for one (design log D136).
    sent: bool,
    /// When the first send of the current reconnect went out.
    first_send_ms: u64,
}

/// One claimer's claims made offline.
pub struct Reconciler {
    claimer: Claimer,
    cfg: ReconcileConfig,
    claims: BTreeMap<ResourceRef, Entry>,
    effects: Vec<Effect>,
    pub stats: ReconcileStats,
}

impl Reconciler {
    pub fn new(claimer: Claimer, cfg: ReconcileConfig) -> Self {
        Reconciler { claimer, cfg, claims: BTreeMap::new(), effects: Vec::new(), stats: ReconcileStats::default() }
    }

    pub fn claimer(&self) -> Claimer {
        self.claimer
    }

    /// Record a claim made offline. Refused (false) if this claimer already counts on the item.
    pub fn claim_offline(&mut self, claim: OfflineClaim, now_ms: u64) -> bool {
        if self.believes(claim.item, now_ms) {
            return false;
        }
        self.stats.made += 1;
        self.claims.insert(claim.item, Entry { claim, state: SpecState::Offline, sent: false, first_send_ms: 0 });
        true
    }

    /// The claimer acts on a claim it made offline. Only before the claim is ever sent: once the owner may
    /// have it as not acted on, the claimer waits for the answer, even if it stopped waiting and is offline
    /// again (design log D136).
    pub fn act(&mut self, item: ResourceRef) -> bool {
        match self.claims.get_mut(&item) {
            Some(e) if e.state == SpecState::Offline && !e.sent => {
                e.claim.acted = true;
                true
            }
            _ => false,
        }
    }

    /// Student 3's hand-off on reconnect (design log D120-D129): the claims from the local log are added,
    /// and every claim made offline goes to its owner. Claims whose lease already ran out are not sent.
    pub fn on_reconnect(&mut self, claims: Vec<OfflineClaim>, now_ms: u64) -> Vec<ClaimMsg> {
        for c in claims {
            if !self.claims.contains_key(&c.item) {
                self.claim_offline(c, now_ms);
            }
        }
        self.expire(now_ms);
        let mut out = Vec::new();
        let claimer = self.claimer;
        for e in self.claims.values_mut() {
            // A claim whose sends ran out while the owner was unreachable goes again too.
            if matches!(e.state, SpecState::Offline | SpecState::Sent { .. }) {
                e.state = SpecState::Sent { sends: 1, last_ms: now_ms };
                e.sent = true;
                e.first_send_ms = now_ms;
                self.stats.sent += 1;
                out.push(speculative(claimer, &e.claim, now_ms));
            }
        }
        out
    }

    /// `on_reconnect` with the claims in the contract's form, as student 3's local log keeps them. Only
    /// this claimer's resource claims are taken: a task claim goes to the log (D134), and a claim by
    /// another peer is not this claimer's to send.
    pub fn on_reconnect_contract(&mut self, claims: &[crate::peer::msg::OfflineClaim], now_ms: u64) -> Vec<ClaimMsg> {
        let me = match self.claimer {
            Claimer::Client(id) => Some(id),
            Claimer::Server(_) => None,
        };
        let mine = claims.iter().filter(|c| Some(c.claimer) == me).filter_map(OfflineClaim::from_contract).collect();
        self.on_reconnect(mine, now_ms)
    }

    /// Take in an answer from an owner. Returns nothing to send; effects are read with `take_effects`.
    pub fn on_answer(&mut self, msg: &ClaimMsg, now_ms: u64) {
        let (item, request) = match msg {
            ClaimMsg::Granted { item, request, attempt: 0, .. } | ClaimMsg::Refused { item, request, attempt: 0, .. } => (*item, *request),
            _ => return,
        };
        let Some(e) = self.claims.get_mut(&item) else { return };
        // An answer to a claim that was sent counts even if the claimer had stopped waiting for it.
        let waiting = matches!(e.state, SpecState::Sent { .. }) || (e.state == SpecState::Offline && e.sent);
        if e.claim.request != request || !waiting {
            return;
        }
        self.stats.answered += 1;
        self.stats.answer_ms += now_ms.saturating_sub(e.first_send_ms);
        match msg {
            ClaimMsg::Granted { .. } => {
                e.state = SpecState::Held;
                self.stats.confirmed += 1;
                self.effects.push(Effect::Confirmed(item));
            }
            ClaimMsg::Refused { reason: RefuseReason::Contested, .. } if e.claim.acted => {
                e.state = SpecState::Contested;
                self.stats.contested += 1;
                self.effects.push(Effect::Undo(item));
            }
            _ => {
                e.state = SpecState::Lost;
                self.stats.lost += 1;
                self.effects.push(Effect::Lost(item));
            }
        }
    }

    /// The application has undone what it did on a contested claim: it no longer counts on the item.
    /// Returns the `Withdraw` to send.
    pub fn undone(&mut self, item: ResourceRef, now_ms: u64) -> Option<ClaimMsg> {
        let e = self.claims.get_mut(&item)?;
        if e.state != SpecState::Contested {
            return None;
        }
        e.state = SpecState::Withdrawing { sends: 1, last_ms: now_ms };
        self.stats.withdrawn += 1;
        Some(ClaimMsg::Withdraw { item, request: e.claim.request, claimer: self.claimer })
    }

    /// The claimer is done with an item its owner granted it (`Held`): the `Release` to send, so that
    /// the item is free before the claim's lease ends (design log D139). The claim is over from now on.
    pub fn release(&mut self, item: ResourceRef) -> Option<ClaimMsg> {
        let e = self.claims.get_mut(&item)?;
        if e.state != SpecState::Held {
            return None;
        }
        e.state = SpecState::Ended;
        Some(release_of(self.claimer, &e.claim))
    }

    /// `undone` for a contested claim this claimer knows only from its local log: the process that saw
    /// the contest ended before the application undid its action (design log D139). The claim must have
    /// been acted on; the `Withdraw` is sent again by `tick` like any other, and an owner that does not
    /// count the claim as a loser ignores it.
    pub fn undone_restored(&mut self, claim: OfflineClaim, now_ms: u64) -> Option<ClaimMsg> {
        if self.claims.contains_key(&claim.item) {
            return self.undone(claim.item, now_ms);
        }
        if !claim.acted {
            return None;
        }
        let (item, request) = (claim.item, claim.request);
        self.claims.insert(item, Entry { claim, state: SpecState::Withdrawing { sends: 1, last_ms: now_ms }, sent: true, first_send_ms: 0 });
        self.stats.withdrawn += 1;
        Some(ClaimMsg::Withdraw { item, request, claimer: self.claimer })
    }

    /// Re-send claims and withdrawals with no answer; end claims whose lease ran out.
    pub fn tick(&mut self, now_ms: u64) -> Vec<ClaimMsg> {
        self.expire(now_ms);
        let (claimer, cfg) = (self.claimer, self.cfg.clone());
        let mut out = Vec::new();
        for e in self.claims.values_mut() {
            match e.state {
                SpecState::Sent { sends, last_ms } if now_ms.saturating_sub(last_ms) >= cfg.retry_ms => {
                    if sends >= cfg.tries {
                        // The owner is unreachable again: wait for the next reconnect.
                        e.state = SpecState::Offline;
                    } else {
                        e.state = SpecState::Sent { sends: sends + 1, last_ms: now_ms };
                        out.push(speculative(claimer, &e.claim, now_ms));
                    }
                }
                SpecState::Withdrawing { sends, last_ms } if now_ms.saturating_sub(last_ms) >= cfg.retry_ms => {
                    // Nothing answers a withdrawal: send it a few times; the owner's count of the loser's
                    // lease closes the contest anyway.
                    if sends >= cfg.tries {
                        e.state = SpecState::Ended;
                    } else {
                        e.state = SpecState::Withdrawing { sends: sends + 1, last_ms: now_ms };
                        out.push(ClaimMsg::Withdraw { item: e.claim.item, request: e.claim.request, claimer });
                    }
                }
                _ => {}
            }
        }
        // Finished claims are forgotten.
        self.claims.retain(|_, e| !matches!(e.state, SpecState::Lost | SpecState::Ended));
        out
    }

    fn expire(&mut self, now_ms: u64) {
        for e in self.claims.values_mut() {
            let over = now_ms >= e.claim.ends_ms();
            // A contested claim ends with the undo, or at the latest with its lease: the claimer may not
            // count on the item past it, undone or not (the owner closes the contest no earlier).
            if over && matches!(e.state, SpecState::Offline | SpecState::Sent { .. } | SpecState::Held | SpecState::Contested) {
                e.state = SpecState::Ended;
                self.stats.expired += 1;
                self.effects.push(Effect::Expired(e.claim.item));
            }
        }
    }

    /// Whether this claimer counts on `item` now: made and not lost, withdrawn or over.
    pub fn believes(&self, item: ResourceRef, now_ms: u64) -> bool {
        self.claims.get(&item).is_some_and(|e| match e.state {
            SpecState::Offline | SpecState::Sent { .. } | SpecState::Held | SpecState::Contested => now_ms < e.claim.ends_ms(),
            _ => false,
        })
    }

    /// Whether the claimer acts on `item` now: it believes it holds it, and either acted on it offline
    /// or the owner confirmed it.
    pub fn acting(&self, item: ResourceRef, now_ms: u64) -> bool {
        self.believes(item, now_ms) && self.claims.get(&item).is_some_and(|e| e.claim.acted || e.state == SpecState::Held)
    }

    /// Whether `item`'s claim is still speculative (made offline, not confirmed): the application must
    /// show it as such.
    pub fn is_speculative(&self, item: ResourceRef) -> bool {
        self.claims.get(&item).is_some_and(|e| matches!(e.state, SpecState::Offline | SpecState::Sent { .. } | SpecState::Contested))
    }

    pub fn state(&self, item: ResourceRef) -> Option<SpecState> {
        self.claims.get(&item).map(|e| e.state)
    }

    pub fn claim(&self, item: ResourceRef) -> Option<&OfflineClaim> {
        self.claims.get(&item).map(|e| &e.claim)
    }

    pub fn take_effects(&mut self) -> Vec<Effect> {
        std::mem::take(&mut self.effects)
    }

    pub fn items(&self) -> impl Iterator<Item = &ResourceRef> {
        self.claims.keys()
    }
}

/// The `Release` of a claim the owner granted when it was sent offline: attempt 0 and plan 0, as the
/// owner's grant of a `Speculative` claim records it.
fn release_of(claimer: Claimer, c: &OfflineClaim) -> ClaimMsg {
    ClaimMsg::Release { item: c.item, request: c.request, attempt: 0, plan: 0, claimer }
}

fn speculative(claimer: Claimer, c: &OfflineClaim, now_ms: u64) -> ClaimMsg {
    ClaimMsg::Speculative { item: c.item, request: c.request, claimer, seen: c.seen, acted: c.acted, left_ms: c.ends_ms().saturating_sub(now_ms) }
}

// ---------------------------------------------------------------------------
// Sending to the owners over TCP
// ---------------------------------------------------------------------------

/// A peer's connections to resource owners, by address: what `Reconciler` returns goes out here, and
/// every answer comes back on `answers`. Lossy like every link (design log D20): a message that cannot
/// be sent is dropped, and the reconciler's timer sends it again.
pub struct OwnerLinks {
    conns: HashMap<String, BufWriter<OwnedWriteHalf>>,
    answers_tx: mpsc::UnboundedSender<ClaimMsg>,
    pub answers: mpsc::UnboundedReceiver<ClaimMsg>,
}

impl Default for OwnerLinks {
    fn default() -> Self {
        Self::new()
    }
}

impl OwnerLinks {
    pub fn new() -> Self {
        let (answers_tx, answers) = mpsc::unbounded_channel();
        OwnerLinks { conns: HashMap::new(), answers_tx, answers }
    }

    /// Send each message to its item's owner; `addr` gives the owner's address (from the directory).
    pub async fn send_all(&mut self, msgs: Vec<ClaimMsg>, addr: impl Fn(ResourceRef) -> Option<String>) {
        for m in msgs {
            let Some(to) = addr(m.item()) else { continue };
            if !self.conns.contains_key(&to) {
                let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(&to)).await else { continue };
                let _ = stream.set_nodelay(true);
                let (mut rd, wr) = stream.into_split();
                let tx = self.answers_tx.clone();
                tokio::spawn(async move {
                    while let Ok(bytes) = read_frame(&mut rd).await {
                        if let Ok(Frame::Claim(m)) = bincode::deserialize::<Frame>(&bytes) {
                            let _ = tx.send(m);
                        }
                    }
                });
                self.conns.insert(to.clone(), BufWriter::new(wr));
            }
            let w = self.conns.get_mut(&to).unwrap();
            if write_frame(w, &encode(&Frame::Claim(m))).await.is_err() || w.flush().await.is_err() {
                self.conns.remove(&to);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The hand-off with student 3's offline client (design log D139)
// ---------------------------------------------------------------------------

/// What `LiveReconciler` needs to reach an item's owner: its address, from the row the client saw.
pub type OwnerAddr = Box<dyn Fn(ClientId) -> Option<String> + Send + Sync>;

/// Student 3's `offline::Reconciler`, for real: the claims of a reconnection go to their owners (a
/// resource, through the `Reconciler` core and `OwnerLinks`) or to the shared log (a response task,
/// `ClientOp::ClaimTask`), and each answer comes back as the outcome the offline log records. A claim
/// with no answer within `wait_ms` gets none: it stays in the log for the next reconnection. Handing
/// the same claims over again is harmless: each goes under the request it was made with, so an owner
/// or the log answers it as the same claim.
pub struct LiveReconciler {
    me: ClientId,
    core: Reconciler,
    links: OwnerLinks,
    cloud: Client,
    owner_addr: OwnerAddr,
    /// How long one hand-over waits for the answers.
    pub wait_ms: u64,
    /// Contested task claims, for `task_undone`: the request each was made under.
    tasks: BTreeMap<TaskRef, RequestId>,
    /// Effects of claims from earlier hand-overs (a lease that ran out, say), for the application.
    later: Vec<Effect>,
}

impl LiveReconciler {
    pub fn new(me: ClientId, cloud: Client, owner_addr: OwnerAddr, cfg: ReconcileConfig) -> Self {
        let wait_ms = cfg.retry_ms * u64::from(cfg.tries) + cfg.retry_ms;
        LiveReconciler { me, core: Reconciler::new(Claimer::Client(me), cfg), links: OwnerLinks::new(), cloud, owner_addr, wait_ms, tasks: BTreeMap::new(), later: Vec::new() }
    }

    /// The claims as the owners have answered them so far (`believes`, `is_speculative`, `state`).
    pub fn core(&self) -> &Reconciler {
        &self.core
    }

    /// Effects that arrived outside a hand-over.
    pub fn take_effects(&mut self) -> Vec<Effect> {
        self.later.extend(self.core.take_effects());
        std::mem::take(&mut self.later)
    }

    async fn send(&mut self, msgs: Vec<ClaimMsg>) {
        let addr = &self.owner_addr;
        self.links.send_all(msgs, |item| addr(item.owner)).await;
    }

    /// Decide the claims of one reconnection.
    pub async fn settle(&mut self, claims: Vec<(u64, crate::peer::msg::OfflineClaim)>) -> Vec<(u64, ClaimOutcome)> {
        use crate::peer::msg::ClaimTarget;
        let mut out = Vec::new();
        let mut items: BTreeMap<ResourceRef, u64> = BTreeMap::new();
        let mut mine = Vec::new();
        let mut tasks = Vec::new();
        for (seq, c) in claims.into_iter().filter(|(_, c)| c.claimer == self.me) {
            match c.target {
                ClaimTarget::Resource(item) => {
                    items.insert(item, seq);
                    mine.extend(OfflineClaim::from_contract(&c));
                }
                ClaimTarget::Task(task) => tasks.push((seq, task, c)),
            }
        }
        // Tasks: the shared log answers each, under the request the claim was made with.
        for (seq, task, c) in tasks {
            let op = ClientOp::ClaimTask { task, claimer: self.me, acted: c.acted };
            let Ok(reply) = self.cloud.request(c.request, op).await else { continue };
            let OpResult::Task { outcome, .. } = reply.result else { continue };
            let how = match outcome {
                TaskOutcome::Granted => ClaimOutcome::Held,
                TaskOutcome::Contested if c.acted => {
                    self.tasks.insert(task, c.request);
                    ClaimOutcome::Reconciling
                }
                TaskOutcome::Contested | TaskOutcome::Refused | TaskOutcome::NoSuchTask | TaskOutcome::Released => ClaimOutcome::Refused,
            };
            out.push((seq, how));
        }
        // Resources: their owners answer, through the core's resends.
        let now = now_ms();
        let msgs = self.core.on_reconnect(mine, now);
        self.send(msgs).await;
        let until = tokio::time::Instant::now() + Duration::from_millis(self.wait_ms);
        let mut answered: BTreeMap<u64, ClaimOutcome> = BTreeMap::new();
        loop {
            for e in self.core.take_effects() {
                let (item, how) = match e {
                    Effect::Confirmed(i) => (i, ClaimOutcome::Held),
                    Effect::Lost(i) => (i, ClaimOutcome::Refused),
                    Effect::Undo(i) => (i, ClaimOutcome::Reconciling),
                    Effect::Expired(i) => (i, ClaimOutcome::Expired),
                };
                match items.get(&item) {
                    Some(seq) => {
                        answered.entry(*seq).or_insert(how);
                    }
                    None => self.later.push(e),
                }
            }
            if answered.len() == items.len() || tokio::time::Instant::now() >= until {
                break;
            }
            let step = Duration::from_millis((self.core.cfg.retry_ms / 4).max(5));
            tokio::select! {
                Some(m) = self.links.answers.recv() => self.core.on_answer(&m, now_ms()),
                _ = tokio::time::sleep(step) => {
                    let again = self.core.tick(now_ms());
                    self.send(again).await;
                }
            }
        }
        out.extend(answered);
        out
    }

    /// The application undid what it did on a contested resource claim (`ClaimOutcome::Reconciling`):
    /// `Withdraw` goes to the owner, and is sent again a few times, as the core's `tick` says.
    pub async fn undone(&mut self, item: ResourceRef) -> bool {
        let Some(w) = self.core.undone(item, now_ms()) else { return false };
        self.withdraw(item, w).await;
        true
    }

    /// Send `Withdraw` for `item`, and again as the core's `tick` says, until it is done.
    async fn withdraw(&mut self, item: ResourceRef, w: ClaimMsg) {
        self.send(vec![w]).await;
        while matches!(self.core.state(item), Some(SpecState::Withdrawing { .. })) {
            tokio::time::sleep(Duration::from_millis(self.core.cfg.retry_ms)).await;
            let again = self.core.tick(now_ms());
            self.send(again).await;
        }
    }

    /// The application is done with a claim the owner or the log granted it (`ClaimOutcome::Held`): the
    /// item or task is given back before the claim's lease ends. Works for a claim read back from the
    /// offline log after a restart (`OfflineClient::held`) as well (design log D139). A release is
    /// idempotent; the owner ignores one that does not name its holder.
    pub async fn release_logged(&mut self, claim: &crate::peer::msg::OfflineClaim) -> bool {
        use crate::peer::msg::ClaimTarget;
        if claim.claimer != self.me {
            return false;
        }
        match claim.target {
            ClaimTarget::Resource(_) => {
                let Some(c) = OfflineClaim::from_contract(claim) else { return false };
                let _ = self.core.release(c.item);
                let m = release_of(self.core.claimer(), &c);
                // No answer comes back: sent twice, a retry apart, in case the first is lost.
                self.send(vec![m.clone()]).await;
                tokio::time::sleep(Duration::from_millis(self.core.cfg.retry_ms)).await;
                self.send(vec![m]).await;
                true
            }
            ClaimTarget::Task(task) => {
                let claim_id = claim.request;
                let by = RequestId { client: claim_id.client, seq: claim_id.seq.wrapping_add(1 << 32) };
                let op = ClientOp::ReleaseTask { task, claimer: self.me, claim: claim_id };
                matches!(self.cloud.request(by, op).await.map(|r| r.result), Ok(OpResult::Task { .. }))
            }
        }
    }

    /// `undone` and `task_undone` for a claim read back from the offline log
    /// (`OfflineClient::reconciling`) after the process restarted: the contest was only in the memory
    /// of the process that ended, but the log holds everything the withdrawal needs (design log D139).
    pub async fn undone_logged(&mut self, claim: &crate::peer::msg::OfflineClaim) -> bool {
        use crate::peer::msg::ClaimTarget;
        if claim.claimer != self.me || !claim.acted {
            return false;
        }
        match claim.target {
            ClaimTarget::Resource(item) => {
                let Some(c) = OfflineClaim::from_contract(claim) else { return false };
                let Some(w) = self.core.undone_restored(c, now_ms()) else { return false };
                self.withdraw(item, w).await;
                true
            }
            ClaimTarget::Task(task) => {
                self.tasks.insert(task, claim.request);
                self.task_undone(task).await
            }
        }
    }

    /// The application stopped working on a contested task: `ReleaseTask` goes to the shared log,
    /// under a request of its own. True once the log has it.
    pub async fn task_undone(&mut self, task: TaskRef) -> bool {
        let Some(claim) = self.tasks.get(&task).copied() else { return false };
        let by = RequestId { client: claim.client, seq: claim.seq.wrapping_add(1 << 32) };
        let op = ClientOp::ReleaseTask { task, claimer: self.me, claim };
        let ok = matches!(self.cloud.request(by, op).await.map(|r| r.result), Ok(OpResult::Task { .. }));
        if ok {
            self.tasks.remove(&task);
        }
        ok
    }
}

impl crate::peer::offline::Reconciler for LiveReconciler {
    fn on_reconnect(&mut self, claims: Vec<(u64, crate::peer::msg::OfflineClaim)>) -> crate::peer::offline::BoxFut<'_, Vec<(u64, ClaimOutcome)>> {
        Box::pin(self.settle(claims))
    }
}

/// What `claim_or_offline` did.
pub enum Claimed {
    /// The owner granted it: an ordinary claim, not speculative.
    Held(Box<DirectClaim>),
    /// The owner refused it.
    Refused(Vec<Refusal>),
    /// The owner could not be reached: the claim is in the offline log, speculative, as action `seq`.
    Offline { seq: u64 },
    /// The owner could not be reached, and the log already has an unsettled claim on the item.
    AlreadyOffline { seq: u64 },
}

/// `DirectClaim` with the offline fallback (design log D139): claim `item` from its owner at `addr`;
/// if no answer comes, the claim goes into the client's offline log under the same request, with the
/// owner's row key the client last saw. If the online claim did reach the owner and only its answer was
/// lost, the owner already has that request as holder, so the claim sent on reconnect is granted again
/// rather than contested.
#[allow(clippy::too_many_arguments)]
pub async fn claim_or_offline<S: LogStore>(
    client: &mut OfflineClient<S>,
    item: ResourceRef,
    addr: &str,
    seen: Key,
    request: RequestId,
    lease_ms: u64,
    cfg: RoundConfig,
) -> io::Result<Claimed> {
    let c = DirectClaim::run(client.id(), request, 1, &[(item, addr.to_string())], cfg).await;
    if c.round.state() == RoundState::Held {
        return Ok(Claimed::Held(Box::new(c)));
    }
    let refusals = c.round.refusals();
    if !refusals.is_empty() {
        return Ok(Claimed::Refused(refusals));
    }
    if let Some(l) = client.claim_on(crate::peer::msg::ClaimTarget::Resource(item)) {
        return Ok(Claimed::AlreadyOffline { seq: l.seq });
    }
    let seq = client.claim(item, seen, request, lease_ms, now_ms())?;
    Ok(Claimed::Offline { seq })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::claim::ClaimTable;
    use crate::directory::msg::{Caps, ResourceItem, Role, Row};
    use crate::directory::owner::Owner;
    use crate::types::{ContestReport, Contested, Party, ResourceKind, Resolution};

    const PUMP: ResourceRef = ResourceRef { owner: 40, item: 0 };
    const LEASE: u64 = 1_000;

    fn owner() -> (Owner, ClaimTable) {
        let row = Row {
            id: 40,
            incarnation: 1,
            version: 1,
            role: Role::Resource,
            zone: 3,
            caps: Caps::kind(ResourceKind::Pump),
            addr: String::new(),
            resources: vec![ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true }],
            subscribed: vec![],
        };
        (Owner::new(row, 1, 2_000), ClaimTable::new(LEASE, 60_000))
    }

    fn req(client: u64) -> RequestId {
        RequestId { client, seq: 1 }
    }

    fn peer(id: u64) -> Reconciler {
        Reconciler::new(Claimer::Client(id), ReconcileConfig::default())
    }

    fn offline(client: u64, seen: Key, made_ms: u64, acted: bool) -> OfflineClaim {
        OfflineClaim { item: PUMP, request: req(client), seen, made_ms, lease_ms: 30_000, acted }
    }

    fn party(client: u64) -> Party {
        Party { request: req(client), claimer: Claimer::Client(client) }
    }

    /// Deliver every message to the owner and every answer back; returns the answers.
    fn exchange(p: &mut Reconciler, o: &mut Owner, t: &mut ClaimTable, msgs: Vec<ClaimMsg>, now: u64) -> Vec<ClaimMsg> {
        let mut answers = Vec::new();
        for m in msgs {
            if let Some(a) = t.handle(o, &m, now) {
                p.on_answer(&a, now);
                answers.push(a);
            }
        }
        answers
    }

    /// Nobody touched the pump while the peer was away: the claim is simply granted, and stops being
    /// speculative.
    #[test]
    fn a_claim_on_an_untouched_item_is_granted() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let mut p = peer(7);
        let out = p.on_reconnect(vec![offline(7, seen, 100, true)], 500);
        assert!(p.is_speculative(PUMP));
        exchange(&mut p, &mut o, &mut t, out, 510);
        assert_eq!(p.take_effects(), vec![Effect::Confirmed(PUMP)]);
        assert!(!p.is_speculative(PUMP) && p.acting(PUMP, 600));
        assert_eq!(t.holder_of(0), Some((req(7), 0, Claimer::Client(7))));
        assert!(!o.row().resources[0].available, "the row shows it taken");
        assert_eq!(t.contests.stats.spec_granted, 1);
    }

    /// The scenario of the project text: two peers claim the pump while disconnected. Peer 7 reaches the
    /// owner first and gets it. Peer 9 had not acted: it is refused `Stale` and drops its claim.
    #[test]
    fn the_second_claim_that_was_not_acted_on_is_simply_refused() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let (mut p7, mut p9) = (peer(7), peer(9));
        let a = p7.on_reconnect(vec![offline(7, seen, 100, false)], 500);
        let b = p9.on_reconnect(vec![offline(9, seen, 100, false)], 500);
        exchange(&mut p7, &mut o, &mut t, a, 510);
        let ans = exchange(&mut p9, &mut o, &mut t, b, 520);
        assert!(matches!(ans[0], ClaimMsg::Refused { reason: RefuseReason::Stale, .. }));
        assert_eq!(p9.take_effects(), vec![Effect::Lost(PUMP)]);
        assert!(!p9.believes(PUMP, 530));
        assert!(t.contest(0).is_none(), "nothing to reconcile: peer 9 never used the pump");
        assert!(t.contests.reports.is_empty());
    }

    /// Both peers had already acted when they reconnect: two parties count on the pump. The owner opens a
    /// contest, tells the log, refuses everyone else, and closes it when the loser has undone its action.
    #[test]
    fn two_peers_that_both_acted_make_the_item_reconciling_until_the_loser_withdraws() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let (mut p7, mut p9) = (peer(7), peer(9));
        let a = p7.on_reconnect(vec![offline(7, seen, 100, true)], 500);
        let b = p9.on_reconnect(vec![offline(9, seen, 100, true)], 500);
        exchange(&mut p7, &mut o, &mut t, a, 510);
        let ans = exchange(&mut p9, &mut o, &mut t, b, 520);
        assert!(matches!(ans[0], ClaimMsg::Refused { reason: RefuseReason::Contested, .. }));
        assert_eq!(p9.take_effects(), vec![Effect::Undo(PUMP)]);
        assert!(p9.acting(PUMP, 530) && p7.acting(PUMP, 530), "both count on it until peer 9 has undone");
        let c = t.contest(0).unwrap().clone();
        assert_eq!(c.holder, party(7));
        assert_eq!(c.losers.keys().copied().collect::<Vec<_>>(), vec![party(9)]);
        // The log is told, once.
        let reports: Vec<ContestReport> = t.contests.reports.values().cloned().collect();
        assert_eq!(reports, vec![ContestReport::Open { item: Contested::Resource(PUMP), id: c.id, holder: party(7), losers: vec![party(9)] }]);
        // Anyone else is refused while it lasts, even after the holder lets the pump go.
        t.handle(&mut o, &ClaimMsg::Release { item: PUMP, request: req(7), attempt: 0, plan: 0, claimer: Claimer::Client(7) }, 530);
        let other = ClaimMsg::Claim { item: PUMP, request: req(3), attempt: 1, plan: 1, claimer: Claimer::Client(3) };
        assert!(matches!(t.handle(&mut o, &other, 540), Some(ClaimMsg::Refused { reason: RefuseReason::Contested, .. })));
        assert!(!o.row().resources[0].available, "still shown taken during the contest");
        // Peer 9 undoes and withdraws: the contest closes, the pump is free, the log is told.
        let w = p9.undone(PUMP, 600).unwrap();
        assert!(!p9.believes(PUMP, 600));
        t.handle(&mut o, &w, 610);
        assert!(t.contest(0).is_none());
        assert!(o.row().resources[0].available);
        let last = t.contests.reports.values().last().cloned().unwrap();
        assert_eq!(last, ContestReport::Close { item: Contested::Resource(PUMP), id: c.id, how: Resolution::Withdrawn });
        assert_eq!((t.contests.stats.contests_opened, t.contests.stats.closed_withdrawn, t.contests.stats.reconciling_ms), (1, 1, 610 - 520));
        assert!(matches!(t.handle(&mut o, &other, 620), Some(ClaimMsg::Granted { .. })));
    }

    /// A retried claim gets the same answer; a late copy of a withdrawal changes nothing.
    #[test]
    fn retries_and_late_copies_are_harmless() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let (mut p7, mut p9) = (peer(7), peer(9));
        let a = p7.on_reconnect(vec![offline(7, seen, 100, true)], 500);
        exchange(&mut p7, &mut o, &mut t, a.clone(), 510);
        assert!(matches!(t.handle(&mut o, &a[0], 515), Some(ClaimMsg::Granted { .. })));
        assert_eq!(t.contests.stats.spec_repeated, 1);
        let b = p9.on_reconnect(vec![offline(9, seen, 100, true)], 500);
        exchange(&mut p9, &mut o, &mut t, b.clone(), 520);
        let id = t.contest(0).unwrap().id;
        assert!(matches!(t.handle(&mut o, &b[0], 525), Some(ClaimMsg::Refused { reason: RefuseReason::Contested, .. })));
        assert_eq!(t.contests.stats.contests_opened, 1, "a retry does not open a second contest");
        let w = p9.undone(PUMP, 530).unwrap();
        t.handle(&mut o, &w, 531);
        t.handle(&mut o, &w, 532);
        assert_eq!(t.contests.stats.ignored_withdrawals, 1);
        // A late copy of peer 9's claim after the contest: a new contest, with a newer id.
        assert!(matches!(t.handle(&mut o, &b[0], 540), Some(ClaimMsg::Refused { reason: RefuseReason::Contested, .. })));
        assert!(t.contest(0).unwrap().id > id, "ids only go up");
    }

    /// The loser never withdraws (it crashed): the contest ends when its own lease runs out, counted on the
    /// owner's clock from when the claim arrived, so never before the loser stops counting on the item.
    #[test]
    fn a_contest_ends_when_the_losers_lease_runs_out() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let (mut p7, mut p9) = (peer(7), peer(9));
        let a = p7.on_reconnect(vec![offline(7, seen, 100, true)], 500);
        exchange(&mut p7, &mut o, &mut t, a, 510);
        let mut c = offline(9, seen, 100, true);
        c.lease_ms = 2_000;
        let b = p9.on_reconnect(vec![c], 500);
        exchange(&mut p9, &mut o, &mut t, b, 520);
        // Peer 9 counts on it until 2_100 on its own clock; the owner got the claim at 520 with 1_600 left.
        assert!(t.next_expiry_ms().unwrap() <= 2_120);
        t.expire(&mut o, 2_119);
        assert!(t.contest(0).is_some());
        t.expire(&mut o, 2_120);
        assert!(t.contest(0).is_none());
        assert_eq!(t.contests.stats.closed_lease, 1);
        assert!(p9.believes(PUMP, 2_099) && !p9.believes(PUMP, 2_100), "the loser stops at its own lease end, before the owner closes");
    }

    /// The pump was used and given back while the peer was away, and the peer had acted on its claim: both
    /// used it, but nobody counts on it now, so the claim is granted and the overlap is counted.
    #[test]
    fn a_past_overlap_is_counted_and_granted() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let use_it = ClaimMsg::Claim { item: PUMP, request: req(3), attempt: 1, plan: 1, claimer: Claimer::Client(3) };
        assert!(matches!(t.handle(&mut o, &use_it, 200), Some(ClaimMsg::Granted { .. })));
        t.expire(&mut o, 200 + LEASE);
        let mut p = peer(7);
        let out = p.on_reconnect(vec![offline(7, seen, 100, true)], 1_500);
        exchange(&mut p, &mut o, &mut t, out, 1_510);
        assert_eq!(p.take_effects(), vec![Effect::Confirmed(PUMP)]);
        assert_eq!(t.contests.stats.spec_past_overlap, 1);
    }

    /// A claim made against an earlier incarnation of the owner is checked as changed: the restarted
    /// owner cannot tell what happened before, so a claimer who acted joins a contest if someone holds it.
    #[test]
    fn a_restarted_owner_treats_older_keys_as_changed() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let first = ClaimMsg::Claim { item: PUMP, request: req(3), attempt: 1, plan: 1, claimer: Claimer::Client(3) };
        t.handle(&mut o, &first, 200);
        // The owner restarts with its table (a persistent owner): a new incarnation.
        let mut row = o.row().clone();
        row.incarnation = 2;
        let mut o2 = Owner::new(row, 2, 2_000);
        t.recover(&mut o2, 0);
        let mut p = peer(7);
        let out = p.on_reconnect(vec![offline(7, seen, 100, false)], 300);
        let ans = exchange(&mut p, &mut o2, &mut t, out, 10);
        assert!(matches!(ans[0], ClaimMsg::Refused { reason: RefuseReason::Stale, .. }), "{ans:?}");
    }

    /// A claim whose lease ran out offline is not sent; one that was not acted on cannot be acted on after
    /// it was sent.
    #[test]
    fn expired_claims_are_not_sent_and_sent_claims_cannot_be_acted_on() {
        let (o, _) = owner();
        let mut p = peer(7);
        let mut c = offline(7, o.row().key(), 100, false);
        c.lease_ms = 100;
        assert!(p.on_reconnect(vec![c], 300).is_empty());
        assert_eq!(p.take_effects(), vec![Effect::Expired(PUMP)]);
        let mut p = peer(8);
        let out = p.on_reconnect(vec![offline(8, o.row().key(), 100, false)], 300);
        assert_eq!(out.len(), 1);
        assert!(!p.act(PUMP), "the owner already has the claim as not acted on");
    }

    /// Found by the measurement run of design log D136: a claim sent four times with no answer in time goes
    /// back to waiting for the next reconnect. The owner's answer (refused, not acted on) arrives just after,
    /// and the claimer, offline again, may not act on it then: the owner has it as not acted on. The late
    /// answer is taken, and acting is refused.
    #[test]
    fn a_late_answer_counts_and_a_sent_claim_is_never_acted_on() {
        let (mut o, mut t) = owner();
        let seen = o.row().key();
        let other = ClaimMsg::Claim { item: PUMP, request: req(3), attempt: 1, plan: 1, claimer: Claimer::Client(3) };
        t.handle(&mut o, &other, 0);
        let mut p = peer(7);
        let out = p.on_reconnect(vec![offline(7, seen, 100, false)], 1_000);
        let mut now = 1_000;
        let mut last = out;
        while p.state(PUMP) != Some(SpecState::Offline) {
            now += 200;
            let more = p.tick(now);
            if !more.is_empty() {
                last = more;
            }
        }
        assert!(!p.act(PUMP), "sent once: the owner may have it as not acted on");
        let answer = t.handle(&mut o, &last[0], 10).unwrap();
        p.on_answer(&answer, now + 5);
        assert_eq!(p.take_effects(), vec![Effect::Lost(PUMP)], "the late answer counts");
        assert!(!p.believes(PUMP, now + 6));
    }

    /// Student 3 hands claims in the contract's form; a resource claim keeps its item, seen key and time.
    #[test]
    fn a_contract_claim_converts() {
        use crate::peer::msg::{ClaimTarget, OfflineClaim as Contract};
        let c = Contract { target: ClaimTarget::Resource(PUMP), claimer: 7, seen: (1, 5), made_ms: 100, request: req(7), lease_ms: 30_000, acted: true };
        let mine = OfflineClaim::from_contract(&c).unwrap();
        assert_eq!(mine, OfflineClaim { item: PUMP, request: req(7), seen: (1, 5), made_ms: 100, lease_ms: 30_000, acted: true });
        assert_eq!(mine.to_contract(7), c, "what the local log writes is what it reads back");
        let task = Contract { target: ClaimTarget::Task(crate::types::TaskRef { incident: req(5), index: 0 }), ..c.clone() };
        assert!(OfflineClaim::from_contract(&task).is_none());

        // On reconnect only this peer's resource claims are sent.
        let other = Contract { claimer: 8, request: req(8), ..c.clone() };
        let mut p = peer(7);
        let out = p.on_reconnect_contract(&[task, other, c], 1_000);
        assert_eq!(out.len(), 1);
        assert!(matches!(out[0], ClaimMsg::Speculative { request, acted: true, .. } if request == req(7)));
    }

    /// The request ID is in the local log: after the claimer restarts, its claim is the same claim to the
    /// owner, which grants it again, rather than a second claimer that acted (a contest with itself).
    #[test]
    fn a_claim_sent_again_after_a_restart_is_the_same_claim() {
        let (mut o, mut t) = owner();
        let mut p = peer(7);
        let log = vec![offline(7, o.row().key(), 100, true).to_contract(7)];
        let out = p.on_reconnect_contract(&log, 1_000);
        let answer = t.handle(&mut o, &out[0], 1_000).unwrap();
        assert!(matches!(answer, ClaimMsg::Granted { .. }));

        // The answer is lost and the phone restarts: a new Reconciler, the same local log.
        let mut again = peer(7);
        let out = again.on_reconnect_contract(&log, 2_000);
        let answer = t.handle(&mut o, &out[0], 2_000).unwrap();
        assert!(matches!(answer, ClaimMsg::Granted { .. }), "the same claim, granted again: {answer:?}");
        assert!(t.contest(PUMP.item).is_none(), "no contest with itself");
        again.on_answer(&answer, 2_001);
        assert_eq!(again.take_effects(), vec![Effect::Confirmed(PUMP)]);
    }

    /// The owner does not answer: the claim is sent `tries` times, then waits for the next reconnect.
    #[test]
    fn an_unanswered_claim_waits_for_the_next_reconnect() {
        let (o, _) = owner();
        let mut p = peer(7);
        let out = p.on_reconnect(vec![offline(7, o.row().key(), 100, true)], 1_000);
        assert_eq!(out.len(), 1);
        let mut sends = 1;
        let mut now = 1_000;
        while p.state(PUMP) != Some(SpecState::Offline) {
            now += 200;
            sends += p.tick(now).len();
        }
        assert_eq!(sends, 5);
        assert!(p.believes(PUMP, now), "still counting on it, still speculative");
        assert_eq!(p.on_reconnect(vec![], now + 1).len(), 1);
    }
}
