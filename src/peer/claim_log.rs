//! The claims a peer made offline, kept on disk, and the whole claim path of one peer (design log D139).
//!
//! `ClaimLog` is the part of the local log that reconciliation needs: every claim made offline, in the
//! contract's form (`peer::msg::OfflineClaim`), written to disk before it is shown, and whether it was
//! acted on, written before the action is shown. It survives a restart; a damaged file is refused rather
//! than read as fewer claims. Student 3's local log may keep these claims itself and hand them to
//! `Reconciler::on_reconnect_contract`; this is the version the claim path is tested with.
//!
//! `OfflineClaims` puts the `Reconciler` and the `ClaimLog` together for one peer: claim, act, reconnect,
//! answers and undo, for resources (decided by their owners) and response tasks (decided by the log,
//! D134). `claim_or_offline` extends `DirectClaim`: it claims from the owner, and if the owner cannot
//! be reached, records the claim as made offline.
//!
//! Times are wall-clock milliseconds (`util::now_ms`): a claim's `made_ms` must mean the same after a
//! restart. The file is written in the caller's thread; call it from the application, not an event loop.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;

use crate::directory::claim::{Refusal, RoundConfig, RoundState};
use crate::directory::msg::{ClaimMsg, Claimer, ClientId, Key, ResourceRef};
use crate::directory::net::DirectClaim;
use crate::peer::msg::{ClaimTarget, OfflineClaim as Contract};
use crate::peer::reconcile::{Effect, OfflineClaim, ReconcileConfig, Reconciler, SpecState};
use crate::types::{ClientOp, OpResult, RequestId, TaskOutcome, TaskRef};
use crate::util::fnv64;

const MAGIC: &[u8; 8] = b"RMCLAIM1";
const FILE: &str = "claims.bin";
const NEXT: &str = "claims.next";
const LOCK: &str = "claims.lock";

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "offline claim log is corrupt; refusing to forget claims")
}

fn checksum(payload: &[u8]) -> u64 {
    let mut all = MAGIC.to_vec();
    all.extend_from_slice(payload);
    fnv64(&all)
}

/// Every claim this peer made offline and has not settled, on disk. The file is `MAGIC`, the payload's
/// length, a checksum of `MAGIC` and the payload, then the payload; each change writes a new file and
/// renames it over the old one, so a crash leaves the old claims or the new ones, never a mix.
pub struct ClaimLog {
    dir: PathBuf,
    _lock: File,
    claims: Vec<Contract>,
}

impl ClaimLog {
    /// Open (or create) the log in `dir`. One process at a time: a second open fails. A log that existed
    /// (its lock file is there) but whose claims file is missing is refused, not read as empty.
    pub fn open(dir: &Path) -> io::Result<ClaimLog> {
        fs::create_dir_all(dir)?;
        let existed = dir.join(LOCK).exists();
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join(LOCK))?;
        lock.try_lock_exclusive()?;
        let claims = match fs::read(dir.join(FILE)) {
            Ok(bytes) => decode(&bytes)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !existed => Vec::new(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(invalid()),
            Err(e) => return Err(e),
        };
        let log = ClaimLog { dir: dir.to_path_buf(), _lock: lock, claims };
        if !existed {
            log.save(&log.claims)?;
        }
        Ok(log)
    }

    pub fn claims(&self) -> &[Contract] {
        &self.claims
    }

    pub fn get(&self, target: ClaimTarget) -> Option<&Contract> {
        self.claims.iter().find(|c| c.target == target)
    }

    /// Add a claim, or replace the one on the same target. On disk when this returns.
    pub fn record(&mut self, claim: Contract) -> io::Result<()> {
        self.change(|v| {
            v.retain(|c| c.target != claim.target);
            v.push(claim);
        })
    }

    /// The claim on `target` was acted on. On disk when this returns: show the action only then.
    pub fn mark_acted(&mut self, target: ClaimTarget) -> io::Result<()> {
        self.change(|v| v.iter_mut().filter(|c| c.target == target).for_each(|c| c.acted = true))
    }

    /// The claim on `target` is settled (lost, withdrawn, over, or answered by the log).
    pub fn remove(&mut self, target: ClaimTarget) -> io::Result<()> {
        if self.get(target).is_none() {
            return Ok(());
        }
        self.change(|v| v.retain(|c| c.target != target))
    }

    /// The claims change in memory only once the new file is on disk.
    fn change(&mut self, f: impl FnOnce(&mut Vec<Contract>)) -> io::Result<()> {
        let mut next = self.claims.clone();
        f(&mut next);
        if next == self.claims {
            return Ok(());
        }
        self.save(&next)?;
        self.claims = next;
        Ok(())
    }

    fn save(&self, claims: &[Contract]) -> io::Result<()> {
        let payload = bincode::serialize(claims).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut file = File::create(self.dir.join(NEXT))?;
        file.write_all(MAGIC)?;
        file.write_all(&(payload.len() as u64).to_le_bytes())?;
        file.write_all(&checksum(&payload).to_le_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        fs::rename(self.dir.join(NEXT), self.dir.join(FILE))?;
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}

fn decode(bytes: &[u8]) -> io::Result<Vec<Contract>> {
    if bytes.len() < 24 || &bytes[..8] != MAGIC {
        return Err(invalid());
    }
    let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let sum = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    if len != (bytes.len() - 24) as u64 || sum != checksum(&bytes[24..]) {
        return Err(invalid());
    }
    bincode::deserialize(&bytes[24..]).map_err(|_| invalid())
}

/// What to send on reconnect: claims to the resources' owners, and task claims to the servers (each
/// under the request it was made with, so that a resend is the same claim).
#[derive(Debug, Default)]
pub struct Reconnect {
    pub to_owners: Vec<ClaimMsg>,
    pub to_servers: Vec<(RequestId, ClientOp)>,
}

/// What the application must know or do about a task claim, from the log's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskEffect {
    /// The task is this peer's.
    Confirmed(TaskRef),
    /// Someone else has it, and this peer had not started: drop it.
    Lost(TaskRef),
    /// Someone else has it and this peer had started: stop, then call `task_undone`.
    Undo(TaskRef),
}

/// One peer's claims: the `Reconciler` for resources, task claims for the log, and the `ClaimLog` under
/// both. Every change is on disk before it is visible to the application.
pub struct OfflineClaims {
    me: ClientId,
    rec: Reconciler,
    log: ClaimLog,
    /// Task claims sent at least once (all of them after a restart): no longer acted on (D136).
    tasks_sent: BTreeSet<TaskRef>,
}

impl OfflineClaims {
    /// Open the peer's log in `dir` and take back the claims in it (`Reconciler::restore`).
    pub fn open(dir: &Path, me: ClientId, cfg: ReconcileConfig, now_ms: u64) -> io::Result<OfflineClaims> {
        let mut log = ClaimLog::open(dir)?;
        let mut rec = Reconciler::new(Claimer::Client(me), cfg);
        let mut tasks_sent = BTreeSet::new();
        let mut over = Vec::new();
        for c in log.claims().iter().filter(|c| c.claimer == me) {
            match c.target {
                ClaimTarget::Resource(item) => {
                    if !rec.restore(OfflineClaim::from_contract(c).unwrap(), now_ms) {
                        over.push(ClaimTarget::Resource(item));
                    }
                }
                ClaimTarget::Task(t) => {
                    tasks_sent.insert(t);
                }
            }
        }
        for t in over {
            log.remove(t)?;
        }
        Ok(OfflineClaims { me, rec, log, tasks_sent })
    }

    pub fn me(&self) -> ClientId {
        self.me
    }

    pub fn reconciler(&self) -> &Reconciler {
        &self.rec
    }

    pub fn log(&self) -> &ClaimLog {
        &self.log
    }

    /// Claim a resource while its owner cannot be reached. On disk, then counted on (and shown, labelled
    /// speculative). False if this peer already counts on the item.
    pub fn claim(&mut self, claim: OfflineClaim, now_ms: u64) -> io::Result<bool> {
        if self.rec.believes(claim.item, now_ms) {
            return Ok(false);
        }
        self.log.record(claim.to_contract(self.me))?;
        Ok(self.rec.claim_offline(claim, now_ms))
    }

    /// Claim a response task while the servers cannot be reached. On disk before it is shown.
    pub fn claim_task(&mut self, task: TaskRef, request: RequestId, seen: Key, lease_ms: u64, now_ms: u64) -> io::Result<bool> {
        let target = ClaimTarget::Task(task);
        if self.log.get(target).is_some() {
            return Ok(false);
        }
        self.log.record(Contract { target, claimer: self.me, seen, made_ms: now_ms, request, lease_ms, acted: false })?;
        Ok(true)
    }

    /// Act on a resource claim made offline: only if the `Reconciler` allows it (never once it was sent),
    /// and only once the log has it on disk.
    pub fn act(&mut self, item: ResourceRef) -> io::Result<bool> {
        if !self.rec.may_act(item) {
            return Ok(false);
        }
        self.log.mark_acted(ClaimTarget::Resource(item))?;
        Ok(self.rec.act(item))
    }

    /// Start a task claimed offline: only before it was ever sent, and once the log has it on disk.
    pub fn act_task(&mut self, task: TaskRef) -> io::Result<bool> {
        let target = ClaimTarget::Task(task);
        if self.tasks_sent.contains(&task) || !self.log.get(target).is_some_and(|c| !c.acted) {
            return Ok(false);
        }
        self.log.mark_acted(target)?;
        Ok(true)
    }

    /// The peer is back: every claim goes out, resources to their owners, tasks to the servers.
    pub fn on_reconnect(&mut self, now_ms: u64) -> Reconnect {
        let to_owners = self.rec.on_reconnect(Vec::new(), now_ms);
        let mut to_servers = Vec::new();
        for c in self.log.claims() {
            if let ClaimTarget::Task(task) = c.target {
                self.tasks_sent.insert(task);
                to_servers.push((c.request, ClientOp::ClaimTask { task, claimer: self.me, acted: c.acted }));
            }
        }
        Reconnect { to_owners, to_servers }
    }

    /// An owner's answer to a resource claim.
    pub fn on_answer(&mut self, msg: &ClaimMsg, now_ms: u64) {
        self.rec.on_answer(msg, now_ms);
    }

    /// The log's answer to a task claim. A claim that is settled leaves the log; a contested one stays
    /// until `task_undone`.
    pub fn on_task_answer(&mut self, task: TaskRef, result: &OpResult) -> io::Result<Option<TaskEffect>> {
        let OpResult::Task { outcome, .. } = result else { return Ok(None) };
        let acted = self.log.get(ClaimTarget::Task(task)).is_some_and(|c| c.acted);
        let effect = match outcome {
            TaskOutcome::Granted => Some(TaskEffect::Confirmed(task)),
            TaskOutcome::Contested if acted => return Ok(Some(TaskEffect::Undo(task))),
            TaskOutcome::Refused | TaskOutcome::Contested | TaskOutcome::NoSuchTask => Some(TaskEffect::Lost(task)),
            TaskOutcome::Released => None,
        };
        self.log.remove(ClaimTarget::Task(task))?;
        Ok(effect)
    }

    /// The peer stopped working on a contested task: the withdrawal to send to the servers. The claim
    /// stays in the log until the servers answer it (`on_task_answer` with `Released`).
    pub fn task_undone(&self, task: TaskRef) -> Option<(RequestId, ClientOp)> {
        let c = self.log.get(ClaimTarget::Task(task))?;
        let by = RequestId { client: c.request.client, seq: c.request.seq.wrapping_add(1 << 32) };
        Some((by, ClientOp::ReleaseTask { task, claimer: self.me, claim: c.request }))
    }

    /// The peer undid what it did on a contested resource claim: the `Withdraw` to send.
    pub fn undone(&mut self, item: ResourceRef, now_ms: u64) -> Option<ClaimMsg> {
        self.rec.undone(item, now_ms)
    }

    /// Resends, and claims whose lease ran out. Finished claims leave the log.
    pub fn tick(&mut self, now_ms: u64) -> io::Result<Vec<ClaimMsg>> {
        let out = self.rec.tick(now_ms);
        self.prune()?;
        Ok(out)
    }

    /// What the application must know or do. Finished claims leave the log.
    pub fn take_effects(&mut self) -> io::Result<Vec<Effect>> {
        let effects = self.rec.take_effects();
        self.prune()?;
        Ok(effects)
    }

    /// A resource claim leaves the log once the `Reconciler` is done with it: lost, withdrawn or over.
    fn prune(&mut self) -> io::Result<()> {
        let done: Vec<ClaimTarget> = self
            .log
            .claims()
            .iter()
            .filter_map(|c| match c.target {
                ClaimTarget::Resource(item) if matches!(self.rec.state(item), None | Some(SpecState::Lost) | Some(SpecState::Ended)) => Some(c.target),
                _ => None,
            })
            .collect();
        for t in done {
            self.log.remove(t)?;
        }
        Ok(())
    }
}

/// What `claim_or_offline` did.
pub enum Claimed {
    /// The owner granted it: an ordinary claim, not speculative.
    Held(Box<DirectClaim>),
    /// The owner refused it.
    Refused(Vec<Refusal>),
    /// The owner could not be reached: the claim is now made offline (on disk, speculative).
    Offline,
    /// The owner could not be reached, and this peer already counts on the item offline.
    AlreadyOffline,
}

/// `DirectClaim` with an offline fallback (design log D139): claim `item` from its owner at `addr`; if
/// no answer comes, the claim is recorded as made offline under the same request, with the owner's row
/// key the peer last saw (`seen`). If the online claim did reach the owner and only its answer was lost,
/// the owner has the same request as holder, so the claim sent on reconnect is granted again rather than
/// contested.
pub async fn claim_or_offline(claims: &mut OfflineClaims, item: ResourceRef, addr: &str, seen: Key, request: RequestId, lease_ms: u64, cfg: RoundConfig) -> io::Result<Claimed> {
    let c = DirectClaim::run(claims.me(), request, 1, &[(item, addr.to_string())], cfg).await;
    if c.round.state() == RoundState::Held {
        return Ok(Claimed::Held(Box::new(c)));
    }
    let refusals = c.round.refusals();
    if !refusals.is_empty() {
        return Ok(Claimed::Refused(refusals));
    }
    let now = crate::util::now_ms();
    let claim = OfflineClaim { item, request, seen, made_ms: now, lease_ms, acted: false };
    Ok(if claims.claim(claim, now)? { Claimed::Offline } else { Claimed::AlreadyOffline })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::claim::ClaimTable;
    use crate::directory::msg::{Caps, ResourceItem, Role, Row};
    use crate::directory::owner::Owner;
    use crate::types::{Party, ResourceKind};
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);
    const PUMP: ResourceRef = ResourceRef { owner: 40, item: 0 };

    fn dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("rm-claim-log-{}-{}", std::process::id(), NEXT_DIR.fetch_add(1, Ordering::Relaxed)));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn req(client: u64, seq: u64) -> RequestId {
        RequestId { client, seq }
    }

    fn claim(seen: Key, made_ms: u64) -> OfflineClaim {
        OfflineClaim { item: PUMP, request: req(7, 1), seen, made_ms, lease_ms: 30_000, acted: false }
    }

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
        (Owner::new(row, 1, 2_000), ClaimTable::new(1_000, 60_000))
    }

    #[test]
    fn claims_survive_a_restart_and_one_process_owns_the_log() {
        let d = dir();
        let mut log = ClaimLog::open(&d).unwrap();
        assert!(ClaimLog::open(&d).is_err(), "a second process may not open it");
        let c = claim((1, 1), 100).to_contract(7);
        log.record(c.clone()).unwrap();
        log.mark_acted(c.target).unwrap();
        drop(log);
        let log = ClaimLog::open(&d).unwrap();
        assert_eq!(log.claims(), &[Contract { acted: true, ..c }]);
    }

    /// A damaged file is refused, never read as fewer claims or as a claim not acted on.
    #[test]
    fn every_truncation_and_byte_corruption_is_refused() {
        let d = dir();
        let mut log = ClaimLog::open(&d).unwrap();
        let c = claim((1, 1), 100).to_contract(7);
        log.record(c.clone()).unwrap();
        log.mark_acted(c.target).unwrap();
        drop(log);
        let good = fs::read(d.join(FILE)).unwrap();
        for cut in 0..good.len() {
            fs::write(d.join(FILE), &good[..cut]).unwrap();
            assert!(ClaimLog::open(&d).is_err(), "truncated at {cut}");
        }
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x01;
            fs::write(d.join(FILE), &bad).unwrap();
            assert!(ClaimLog::open(&d).is_err(), "byte {i} flipped");
        }
        fs::write(d.join(FILE), &good).unwrap();
        assert!(ClaimLog::open(&d).unwrap().claims()[0].acted);
    }

    #[test]
    fn a_missing_file_is_not_mistaken_for_no_claims() {
        let d = dir();
        let mut log = ClaimLog::open(&d).unwrap();
        log.record(claim((1, 1), 100).to_contract(7)).unwrap();
        drop(log);
        fs::remove_file(d.join(FILE)).unwrap();
        assert!(ClaimLog::open(&d).is_err());
    }

    /// A claim acted on before a crash is still acted on after it, and its resend is the same claim, which
    /// the owner grants. A claim not acted on may not be acted on after the restart: it may have been sent.
    #[test]
    fn after_a_restart_an_acted_claim_is_kept_and_an_unacted_one_is_never_acted_on() {
        let (mut o, mut t) = owner();
        let d = dir();
        let mut p = OfflineClaims::open(&d, 7, ReconcileConfig::default(), 100).unwrap();
        assert!(p.claim(claim(o.row().key(), 100), 100).unwrap());
        assert!(p.act(PUMP).unwrap());
        drop(p);

        let mut p = OfflineClaims::open(&d, 7, ReconcileConfig::default(), 200).unwrap();
        assert!(p.reconciler().is_speculative(PUMP), "still labelled speculative");
        assert!(p.reconciler().acting(PUMP, 200), "still acted on");
        let out = p.on_reconnect(1_000).to_owners;
        assert!(matches!(out[0], ClaimMsg::Speculative { acted: true, request, .. } if request == req(7, 1)));
        let answer = t.handle(&mut o, &out[0], 1_000).unwrap();
        p.on_answer(&answer, 1_001);
        assert_eq!(p.take_effects().unwrap(), vec![Effect::Confirmed(PUMP)]);
        assert_eq!(p.log().claims().len(), 1, "kept until its lease ends");

        // A second claimer, not acted on before its crash, cannot act after it.
        let d2 = dir();
        let mut q = OfflineClaims::open(&d2, 8, ReconcileConfig::default(), 100).unwrap();
        q.claim(OfflineClaim { request: req(8, 1), ..claim(o.row().key(), 100) }, 100).unwrap();
        drop(q);
        let mut q = OfflineClaims::open(&d2, 8, ReconcileConfig::default(), 200).unwrap();
        assert!(!q.act(PUMP).unwrap(), "it may have been sent before the crash");
        assert!(!q.log().claims()[0].acted);
    }

    /// The action is on disk before the peer counts it, and a lost or finished claim leaves the log.
    #[test]
    fn a_lost_claim_and_a_withdrawn_one_leave_the_log() {
        let (mut o, mut t) = owner();
        // Someone holds the pump online.
        let online = ClaimMsg::Claim { item: PUMP, request: req(1, 1), attempt: 1, plan: 1, claimer: Claimer::Client(1) };
        assert!(matches!(t.handle(&mut o, &online, 0), Some(ClaimMsg::Granted { .. })));

        let d = dir();
        let mut lost = OfflineClaims::open(&d, 7, ReconcileConfig::default(), 0).unwrap();
        lost.claim(claim((1, 1), 10), 10).unwrap();
        let out = lost.on_reconnect(20).to_owners;
        lost.on_answer(&t.handle(&mut o, &out[0], 20).unwrap(), 21);
        assert_eq!(lost.take_effects().unwrap(), vec![Effect::Lost(PUMP)]);
        lost.tick(22).unwrap();
        assert!(lost.log().claims().is_empty(), "a lost claim is settled");
        assert!(OfflineClaims::open(&dir(), 9, ReconcileConfig::default(), 0).unwrap().log().claims().is_empty());

        let d = dir();
        let mut contested = OfflineClaims::open(&d, 8, ReconcileConfig::default(), 0).unwrap();
        contested.claim(OfflineClaim { request: req(8, 1), ..claim((1, 1), 10) }, 10).unwrap();
        assert!(contested.act(PUMP).unwrap());
        assert!(ClaimLog::open(&d).is_err(), "still owned by the running peer");
        let out = contested.on_reconnect(30).to_owners;
        contested.on_answer(&t.handle(&mut o, &out[0], 30).unwrap(), 31);
        assert_eq!(contested.take_effects().unwrap(), vec![Effect::Undo(PUMP)]);
        assert_eq!(contested.log().claims().len(), 1, "kept until the withdrawal is done");
        let w = contested.undone(PUMP, 40).unwrap();
        t.handle(&mut o, &w, 40);
        assert!(t.contest(0).is_none(), "the contest closed");
        let mut now = 40;
        while !contested.log().claims().is_empty() {
            now += 200;
            contested.tick(now).unwrap();
            assert!(now < 5_000);
        }
    }

    /// A task claimed offline goes to the servers on reconnect under its own request; started, it is
    /// contested and stays in the log until its withdrawal is answered.
    #[test]
    fn task_claims_go_to_the_servers_and_follow_the_answers() {
        let d = dir();
        let task = TaskRef { incident: req(3, 1), index: 0 };
        let mut p = OfflineClaims::open(&d, 7, ReconcileConfig::default(), 0).unwrap();
        assert!(p.claim_task(task, req(7, 5), (0, 9), 30_000, 10).unwrap());
        assert!(!p.claim_task(task, req(7, 6), (0, 9), 30_000, 10).unwrap(), "one claim per task");
        assert!(p.act_task(task).unwrap());
        let r = p.on_reconnect(20);
        assert_eq!(r.to_servers.len(), 1);
        assert!(matches!(r.to_servers[0], (rq, ClientOp::ClaimTask { task: t, claimer: 7, acted: true }) if rq == req(7, 5) && t == task));
        assert!(!p.act_task(task).unwrap(), "never acted on once sent");

        let holder = Some(Party { request: req(1, 1), claimer: Claimer::Client(1) });
        let e = p.on_task_answer(task, &OpResult::Task { outcome: TaskOutcome::Contested, holder }).unwrap();
        assert_eq!(e, Some(TaskEffect::Undo(task)));
        let (by, op) = p.task_undone(task).unwrap();
        assert_ne!(by, req(7, 5), "the withdrawal is a request of its own");
        assert!(matches!(op, ClientOp::ReleaseTask { claim, claimer: 7, .. } if claim == req(7, 5)));
        assert_eq!(p.on_task_answer(task, &OpResult::Task { outcome: TaskOutcome::Released, holder }).unwrap(), None);
        assert!(p.log().claims().is_empty());

        // Not started: refused, and settled.
        let other = TaskRef { incident: req(3, 1), index: 1 };
        p.claim_task(other, req(7, 7), (0, 9), 30_000, 30).unwrap();
        p.on_reconnect(40);
        assert!(!p.act_task(other).unwrap(), "sent without acting: the servers may have it as not started");
        assert!(!p.log().get(ClaimTarget::Task(other)).unwrap().acted);
        assert_eq!(p.on_task_answer(other, &OpResult::Task { outcome: TaskOutcome::Refused, holder }).unwrap(), Some(TaskEffect::Lost(other)));
        assert!(p.log().claims().is_empty());
    }
}
