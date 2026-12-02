//! an offline client: the local log of what it did while offline, and how it comes back
//! (design log d122-d125).
//!
//! what a client may do while offline (the consistency model, d123):
//! - report an incident. it gets its request id at once, so sending it again later is idempotent
//!   (the cloud drops a repeated request id).
//! - acknowledge an incident it knows, at the version it saw.
//! - claim a resource or a response task, carrying the owner's row key it saw, and act on the claim
//!   before it is ever handed over. the claim is not decided here: it is handed to reconciliation
//!   (student 4, `reconcile::LiveReconciler`) when the client is back (d139).
//! each of these is *speculative* until it is settled: it is labelled so in the client's view, and
//! it never changes anything another party owns. nothing else is allowed offline.
//!
//! the rule for the disk: a record is written and synced before anything it causes is shown. the
//! in-memory state of `OfflineLog` *is* what the client shows, and it changes only after a sync
//! returned ok. if a sync fails the log stops taking writes (it is fenced), because after a failed
//! sync nobody knows what is on the disk.
//!
//! reconnection runs in this order (the work plan, docs/phase2-work-distribution.md):
//! 1. register again with the directory;
//! 2. collect the updates peers held for it (`pending`), each holder with a timeout;
//! 3. read `changes_since` from the `upto` saved before going offline, and save the new `upto`;
//! 4. send the logged reports and acknowledgements;
//! 5. hand the logged claims to reconciliation.
//! the order matters: what was missed is on disk (2, 3) before the client's own speculative
//! actions go out (4, 5), so those are decided against the newest state it can know.
//!
//! `OfflineClient` is a state machine with no i/o: it takes time and events and says what to do
//! (`Out`). `reconnect()` at the end drives it on the real network; the tests drive it on a fake one.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fs2::FileExt;
use serde::{Deserialize, Serialize};

use super::pending::net::{hold_call, HoldMsg, HoldReply};
use super::pending::Held;
use crate::client::{dir_query_at, Client};
use crate::directory::msg::{ClientId, Key, Query, ResourceRef};
use crate::directory::net::ClientHost;
use crate::types::{ClientOp, Incident, IncidentChange, IncidentOutcome, IncidentSpec, Index, RequestId, TaskRef, ZoneId};
use crate::util::{fnv64, now_ms};

// ---------------------------------------------------------------------------
// the update a peer receives
// ---------------------------------------------------------------------------
//
// a stand-in until student 1's contract (`peer::msg`) is merged: the fields are what the rules
// here need. when the contract lands, its summary and ack types implement `Held` the same way and
// these go.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum UpdateKind {
    /// what the incident is now.
    Summary,
    /// `by` has seen the incident at the update's version.
    Ack { by: ClientId },
}

/// what an update is about. a newer version of the same key replaces an older one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UpdateKey {
    pub incident: RequestId,
    pub kind: UpdateKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerUpdate {
    pub incident: Incident,
    pub kind: UpdateKind,
    /// the shared log index this update reflects (the cloud's `changed_at`), so higher is newer.
    /// 0 means speculative: a peer made it and the cloud has not confirmed it yet.
    pub version: Index,
    /// the plan taken for the incident, when the update knows it.
    pub outcome: Option<IncidentOutcome>,
    /// who sent it; 0 is the cloud.
    pub from: ClientId,
}

impl PeerUpdate {
    pub fn key(&self) -> UpdateKey {
        UpdateKey { incident: self.incident.id, kind: self.kind }
    }

    /// made by a peer and not yet confirmed by the cloud.
    pub fn is_speculative(&self) -> bool {
        self.version == 0
    }

    pub fn expires_ms(&self) -> u64 {
        expiry(&self.incident.spec)
    }

    /// what `changes_since` says about one incident, as an update.
    pub fn from_change(ch: &IncidentChange) -> PeerUpdate {
        PeerUpdate { incident: ch.incident.clone(), kind: UpdateKind::Summary, version: ch.changed_at, outcome: ch.outcome.clone(), from: 0 }
    }

    /// `by` acknowledges `incident` at `version`.
    pub fn ack(incident: Incident, version: Index, by: ClientId) -> PeerUpdate {
        PeerUpdate { incident, kind: UpdateKind::Ack { by }, version, outcome: None, from: by }
    }
}

impl Held for PeerUpdate {
    type Key = UpdateKey;
    fn key(&self) -> UpdateKey {
        PeerUpdate::key(self)
    }
    fn version(&self) -> u64 {
        self.version
    }
    fn expires_ms(&self) -> u64 {
        PeerUpdate::expires_ms(self)
    }
    fn size(&self) -> usize {
        bincode::serialized_size(self).map_or(usize::MAX, |n| n as usize)
    }
    /// a summary keeps its incident's severity (1-5); an ack matters less than any summary.
    fn priority(&self) -> u8 {
        match self.kind {
            UpdateKind::Summary => self.incident.spec.severity,
            UpdateKind::Ack { .. } => 0,
        }
    }
}

/// when an incident stops mattering: its creation time plus its ttl.
fn expiry(spec: &IncidentSpec) -> u64 {
    spec.created_ms.saturating_add(spec.ttl_ms)
}

// ---------------------------------------------------------------------------
// speculative actions
// ---------------------------------------------------------------------------

/// a claim made offline is the contract's (`peer::msg::OfflineClaim`, d100, d138): what it is on (a
/// resource or a response task), the owner's row key the client saw, the request it is made under,
/// how long the client may count on it, and whether the client acted on it. it replaced the
/// stand-in of d122 when the contract merged (d139).
pub use crate::peer::msg::{ClaimTarget, OfflineClaim};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpecAction {
    /// a new incident, with the request id it will be sent with.
    Report { id: RequestId, spec: IncidentSpec },
    /// i saw `incident` at `version`.
    Ack { incident: Incident, version: Index },
    Claim(OfflineClaim),
}

/// a stand-in for student 4's answer for one claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaimOutcome {
    /// the client holds it.
    Held,
    /// two parties believed they held it; it is in the visible reconciliation state.
    Reconciling,
    /// someone else holds it.
    Refused,
    /// its lease ended before an answer came: the client no longer counts on it (d139).
    Expired,
}

/// how a speculative action ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Settle {
    /// the cloud has the report (a plan came back for its request id).
    Confirmed,
    /// the ack was handed to dissemination.
    Delivered,
    /// reconciliation's answer for the claim.
    Claim(ClaimOutcome),
    /// its incident's ttl ended before it could be sent, so it was not sent.
    Obsolete,
}

/// one speculative action in the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Logged {
    pub seq: u64,
    pub made_ms: u64,
    pub action: SpecAction,
    /// none while it is speculative.
    pub settled: Option<Settle>,
    /// a claim handed to reconciliation at least once (d139): it may have reached its owner as not
    /// acted on, so it is not acted on from then on. kept on disk, so a restart does not forget it.
    pub handed: bool,
}

impl Logged {
    pub fn is_speculative(&self) -> bool {
        self.settled.is_none()
    }
}

// ---------------------------------------------------------------------------
// the log on disk
// ---------------------------------------------------------------------------

/// one record of the log file. replaying them in order rebuilds what the client shows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Record {
    /// written first by a compaction: what the dropped records had established.
    Base { next_seq: u64, upto: Index, offline_since: Option<u64> },
    Action { seq: u64, made_ms: u64, action: SpecAction },
    Settled { seq: u64, how: Settle },
    /// an update received (from a holder, the cloud or a peer).
    Got(PeerUpdate),
    /// where the next `changes_since` starts.
    Upto(Index),
    Offline { at_ms: u64 },
    Online { at_ms: u64 },
    /// the client acted on claim `seq` (it sent a responder, say). written before the action is shown.
    Acted { seq: u64 },
    /// these claims are about to be handed to reconciliation (d139).
    Handed { seqs: Vec<u64> },
}

/// version 2: a claim is the contract's `OfflineClaim`, and `Acted` and `Handed` exist (d139). a
/// version-1 log is refused rather than read with its claims cut off as a torn tail.
const MAGIC: &[u8; 8] = b"RMOFFL02";

/// where the log's bytes live. `FileStore` on a real disk, `MemStore` in tests.
pub trait LogStore {
    /// everything stored.
    fn load(&mut self) -> io::Result<Vec<u8>>;
    /// add bytes at the end, durable when it returns ok.
    fn append_sync(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// replace everything in one durable step.
    fn replace(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// keep only the first `len` bytes (to cut a torn tail).
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}

/// the log in a directory: `offline.log`, and `offline.lock` so only one process uses it.
pub struct FileStore {
    dir: PathBuf,
    file: File,
    _lock: File,
    fsync: bool,
}

impl FileStore {
    /// `fsync` false is only for tests that do not care about power loss.
    pub fn open(dir: &Path, fsync: bool) -> io::Result<Self> {
        let fresh = !dir.join("offline.log").exists();
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("offline.lock"))?;
        lock.try_lock_exclusive()?;
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("offline.log"))?;
        if fresh && fsync {
            sync_dir(dir);
        }
        Ok(FileStore { dir: dir.to_path_buf(), file, _lock: lock, fsync })
    }
}

/// make a new or renamed directory entry durable. on windows a directory cannot be opened like
/// this, and ntfs keeps its metadata journal itself.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

impl LogStore for FileStore {
    fn load(&mut self) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.file.seek(SeekFrom::Start(0))?;
        self.file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn append_sync(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(bytes)?;
        if self.fsync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    fn replace(&mut self, bytes: &[u8]) -> io::Result<()> {
        let tmp = self.dir.join("offline.log.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(bytes)?;
            if self.fsync {
                f.sync_all()?;
            }
        }
        fs::rename(&tmp, self.dir.join("offline.log"))?;
        if self.fsync {
            sync_dir(&self.dir);
        }
        self.file = OpenOptions::new().read(true).write(true).open(self.dir.join("offline.log"))?;
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        if self.fsync {
            self.file.sync_data()?;
        }
        Ok(())
    }
}

/// a disk in memory for tests. clones share it, so a test can drop a client (a crash) and open a
/// new one on the same bytes. it can fail syncs and tear writes on purpose.
#[derive(Clone, Default)]
pub struct MemStore {
    disk: Arc<Mutex<MemDisk>>,
}

#[derive(Default)]
struct MemDisk {
    bytes: Vec<u8>,
    fail_syncs: u32,
    syncs: u64,
}

impl MemStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// the next `n` appends fail. half of each one's bytes reach the disk, as a torn write.
    pub fn fail_next_syncs(&self, n: u32) {
        self.disk.lock().unwrap().fail_syncs = n;
    }

    /// what is on the disk.
    pub fn bytes(&self) -> Vec<u8> {
        self.disk.lock().unwrap().bytes.clone()
    }

    /// keep only the first `len` bytes, as a crash in the middle of a write would.
    pub fn cut(&self, len: usize) {
        self.disk.lock().unwrap().bytes.truncate(len);
    }

    /// successful appends so far.
    pub fn syncs(&self) -> u64 {
        self.disk.lock().unwrap().syncs
    }
}

impl LogStore for MemStore {
    fn load(&mut self) -> io::Result<Vec<u8>> {
        Ok(self.bytes())
    }

    fn append_sync(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        if d.fail_syncs > 0 {
            d.fail_syncs -= 1;
            let half = bytes.len() / 2;
            d.bytes.extend_from_slice(&bytes[..half]);
            return Err(io::Error::other("injected sync failure"));
        }
        d.bytes.extend_from_slice(bytes);
        d.syncs += 1;
        Ok(())
    }

    fn replace(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        d.bytes = bytes.to_vec();
        d.syncs += 1;
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.disk.lock().unwrap().bytes.truncate(len as usize);
        Ok(())
    }
}

/// one record in the file format: length, checksum, body (the same framing as the paxos log).
fn encode_record(r: &Record, out: &mut Vec<u8>) {
    let body = bincode::serialize(r).expect("a record serializes");
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&(fnv64(&body) as u32).to_le_bytes());
    out.extend_from_slice(&body);
}

/// read records until the end or the first damaged one (a torn tail). returns them and how many
/// bytes they took.
fn decode_records(bytes: &[u8]) -> (Vec<Record>, usize) {
    let mut pos = 0usize;
    let mut out = Vec::new();
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let sum = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let Some(end) = (pos + 8).checked_add(len).filter(|e| *e <= bytes.len()) else { break };
        if fnv64(&bytes[pos + 8..end]) as u32 != sum {
            break;
        }
        match bincode::deserialize::<Record>(&bytes[pos + 8..end]) {
            Ok(r) => out.push(r),
            Err(_) => break,
        }
        pos = end;
    }
    (out, pos)
}

/// the client's durable state: its speculative actions, the updates it has, and `upto`.
pub struct OfflineLog<S: LogStore> {
    store: S,
    /// set when a write failed; every later write is refused.
    failed: Option<String>,
    next_seq: u64,
    actions: BTreeMap<u64, Logged>,
    /// the newest update per key.
    updates: BTreeMap<UpdateKey, PeerUpdate>,
    upto: Index,
    offline_since: Option<u64>,
    /// records in the file, for deciding when to compact.
    on_disk: usize,
    compact_at: usize,
}

impl<S: LogStore> OfflineLog<S> {
    /// read the log back. a torn tail (a crash during a write) is cut off; anything else that does
    /// not read is an error, because guessing would forget what the client did.
    pub fn open(mut store: S) -> io::Result<Self> {
        let bytes = store.load()?;
        let mut log = OfflineLog { store, failed: None, next_seq: 1, actions: BTreeMap::new(), updates: BTreeMap::new(), upto: 0, offline_since: None, on_disk: 0, compact_at: 4_096 };
        if bytes.len() < MAGIC.len() {
            // empty, or a crash while the very first bytes were written
            if !MAGIC.starts_with(&bytes) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "not an offline log"));
            }
            log.store.replace(MAGIC)?;
            return Ok(log);
        }
        if &bytes[..MAGIC.len()] != MAGIC {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "not an offline log"));
        }
        let (records, valid) = decode_records(&bytes[MAGIC.len()..]);
        if MAGIC.len() + valid < bytes.len() {
            log.store.truncate((MAGIC.len() + valid) as u64)?;
        }
        for r in &records {
            log.apply(r);
        }
        log.on_disk = records.len();
        Ok(log)
    }

    /// compact once the file holds at least this many records (and four times what still matters).
    pub fn set_compact_at(&mut self, records: usize) {
        self.compact_at = records;
    }

    pub fn failed(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    pub fn upto(&self) -> Index {
        self.upto
    }

    pub fn offline_since(&self) -> Option<u64> {
        self.offline_since
    }

    /// the sequence number the next action will get.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn get(&self, seq: u64) -> Option<&Logged> {
        self.actions.get(&seq)
    }

    /// every action still in the log, oldest first (settled ones go at the next compaction).
    pub fn actions(&self) -> impl Iterator<Item = &Logged> {
        self.actions.values()
    }

    /// the actions that are still speculative, oldest first.
    pub fn unsettled(&self) -> impl Iterator<Item = &Logged> {
        self.actions.values().filter(|l| l.settled.is_none())
    }

    /// the newest update the client has for `key`.
    pub fn update(&self, key: &UpdateKey) -> Option<&PeerUpdate> {
        self.updates.get(key)
    }

    pub fn updates(&self) -> impl Iterator<Item = &PeerUpdate> {
        self.updates.values()
    }

    /// forget updates whose incident's ttl has ended (they go from the file at the next compaction).
    pub fn expire(&mut self, now_ms: u64) {
        self.updates.retain(|_, u| u.expires_ms() > now_ms);
    }

    pub fn go_offline(&mut self, now_ms: u64) -> io::Result<()> {
        if self.offline_since.is_some() {
            return Ok(());
        }
        self.commit(&[Record::Offline { at_ms: now_ms }])
    }

    pub fn go_online(&mut self, now_ms: u64) -> io::Result<()> {
        if self.offline_since.is_none() {
            return Ok(());
        }
        self.commit(&[Record::Online { at_ms: now_ms }])
    }

    /// log a new action; `make` gets its sequence number. returns that number once it is on disk.
    pub fn log_action(&mut self, now_ms: u64, make: impl FnOnce(u64) -> SpecAction) -> io::Result<u64> {
        let seq = self.next_seq;
        self.commit(&[Record::Action { seq, made_ms: now_ms, action: make(seq) }])?;
        Ok(seq)
    }

    /// settle actions. ones already settled, unknown, or named twice are skipped.
    pub fn settle(&mut self, items: &[(u64, Settle)]) -> io::Result<()> {
        let mut todo: BTreeMap<u64, Settle> = BTreeMap::new();
        for (seq, how) in items {
            if self.actions.get(seq).is_some_and(|l| l.settled.is_none()) {
                todo.entry(*seq).or_insert(*how);
            }
        }
        if todo.is_empty() {
            return Ok(());
        }
        let recs: Vec<Record> = todo.into_iter().map(|(seq, how)| Record::Settled { seq, how }).collect();
        self.commit(&recs)
    }

    /// claim `seq` was acted on (d139): on disk when this returns. false if it is not an unsettled claim,
    /// was acted on already, or was handed to reconciliation (it may have reached its owner as not
    /// acted on, d136).
    pub fn mark_acted(&mut self, seq: u64) -> io::Result<bool> {
        let ok = matches!(self.actions.get(&seq), Some(Logged { action: SpecAction::Claim(c), settled: None, handed: false, .. }) if !c.acted);
        if ok {
            self.commit(&[Record::Acted { seq }])?;
        }
        Ok(ok)
    }

    /// these claims are handed to reconciliation now: on disk before they go.
    pub fn mark_handed(&mut self, seqs: &[u64]) -> io::Result<()> {
        let new: Vec<u64> = seqs.iter().copied().filter(|s| self.actions.get(s).is_some_and(|l| !l.handed)).collect();
        if new.is_empty() {
            return Ok(());
        }
        self.commit(&[Record::Handed { seqs: new }])
    }

    /// keep the updates that are new to the client, and move `upto` forward if one is given, in one
    /// write. returns the new updates, which may be shown now: they are on disk. an update is new if
    /// its incident has not expired and its version is higher than the one the client has; within
    /// the batch the highest version of a key wins.
    pub fn receive(&mut self, updates: Vec<PeerUpdate>, upto: Option<Index>, now_ms: u64) -> io::Result<Vec<PeerUpdate>> {
        let mut best: BTreeMap<UpdateKey, PeerUpdate> = BTreeMap::new();
        for u in updates {
            if u.expires_ms() <= now_ms {
                continue;
            }
            let k = u.key();
            if self.updates.get(&k).is_some_and(|have| u.version <= have.version) {
                continue;
            }
            if best.get(&k).map_or(true, |b| u.version > b.version) {
                best.insert(k, u);
            }
        }
        let mut recs: Vec<Record> = best.values().cloned().map(Record::Got).collect();
        // upto goes last: a torn write that loses it only makes the next read start earlier
        if let Some(i) = upto.filter(|i| *i > self.upto) {
            recs.push(Record::Upto(i));
        }
        if recs.is_empty() {
            return Ok(Vec::new());
        }
        self.commit(&recs)?;
        Ok(best.into_values().collect())
    }

    /// write `recs` and sync, then (and only then) change what the client shows.
    fn commit(&mut self, recs: &[Record]) -> io::Result<()> {
        if let Some(e) = &self.failed {
            return Err(io::Error::other(e.clone()));
        }
        let mut buf = Vec::new();
        for r in recs {
            encode_record(r, &mut buf);
        }
        if let Err(e) = self.store.append_sync(&buf) {
            self.failed = Some(format!("the offline log could not be written, so it takes no more writes: {e}"));
            return Err(e);
        }
        for r in recs {
            self.apply(r);
        }
        self.on_disk += recs.len();
        self.maybe_compact()
    }

    /// what one record does to the state. used for new writes and for replay, so both agree.
    fn apply(&mut self, r: &Record) {
        match r {
            Record::Base { next_seq, upto, offline_since } => {
                self.next_seq = self.next_seq.max(*next_seq);
                self.upto = self.upto.max(*upto);
                self.offline_since = *offline_since;
            }
            Record::Action { seq, made_ms, action } => {
                self.actions.insert(*seq, Logged { seq: *seq, made_ms: *made_ms, action: action.clone(), settled: None, handed: false });
                self.next_seq = self.next_seq.max(seq + 1);
            }
            Record::Settled { seq, how } => {
                if let Some(l) = self.actions.get_mut(seq) {
                    l.settled.get_or_insert(*how);
                }
            }
            Record::Got(u) => {
                let k = u.key();
                if self.updates.get(&k).map_or(true, |have| u.version > have.version) {
                    self.updates.insert(k, u.clone());
                }
            }
            Record::Upto(i) => self.upto = self.upto.max(*i),
            Record::Offline { at_ms } => {
                self.offline_since.get_or_insert(*at_ms);
            }
            Record::Online { .. } => self.offline_since = None,
            Record::Acted { seq } => {
                if let Some(Logged { action: SpecAction::Claim(c), .. }) = self.actions.get_mut(seq) {
                    c.acted = true;
                }
            }
            Record::Handed { seqs } => {
                for seq in seqs {
                    if let Some(l) = self.actions.get_mut(seq) {
                        l.handed = true;
                    }
                }
            }
        }
    }

    /// rewrite the file with only what still matters, once it is mostly dead records. settled
    /// actions are dropped; `Base` keeps the sequence counter, so a request id is never reused.
    fn maybe_compact(&mut self) -> io::Result<()> {
        let live = 1 + self.actions.values().filter(|l| l.settled.is_none()).count() + self.updates.len();
        if self.on_disk < self.compact_at || self.on_disk < 4 * live {
            return Ok(());
        }
        self.actions.retain(|_, l| l.settled.is_none());
        let mut recs = vec![Record::Base { next_seq: self.next_seq, upto: self.upto, offline_since: self.offline_since }];
        recs.extend(self.actions.values().map(|l| Record::Action { seq: l.seq, made_ms: l.made_ms, action: l.action.clone() }));
        let handed: Vec<u64> = self.actions.values().filter(|l| l.handed).map(|l| l.seq).collect();
        if !handed.is_empty() {
            recs.push(Record::Handed { seqs: handed });
        }
        recs.extend(self.updates.values().cloned().map(Record::Got));
        let mut buf = MAGIC.to_vec();
        for r in &recs {
            encode_record(r, &mut buf);
        }
        if let Err(e) = self.store.replace(&buf) {
            self.failed = Some(format!("the offline log could not be compacted, so it takes no more writes: {e}"));
            return Err(e);
        }
        self.on_disk = recs.len();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// hand-offs to the other roles, with stubs until they are merged
// ---------------------------------------------------------------------------

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// student 4's `reconcile::on_reconnect(claims)`: decide each claim made offline. it must be
/// idempotent per claim, because a client that crashes during reconnection hands the same claims
/// over again.
pub trait Reconciler: Send {
    fn on_reconnect(&mut self, claims: Vec<(u64, OfflineClaim)>) -> BoxFut<'_, Vec<(u64, ClaimOutcome)>>;
}

/// the stub the work plan asks for: it accepts every claim. it keeps what it was given.
#[derive(Default)]
pub struct AcceptAll {
    pub seen: Vec<(u64, OfflineClaim)>,
}

impl Reconciler for AcceptAll {
    fn on_reconnect(&mut self, claims: Vec<(u64, OfflineClaim)>) -> BoxFut<'_, Vec<(u64, ClaimOutcome)>> {
        let out = claims.iter().map(|(seq, _)| (*seq, ClaimOutcome::Held)).collect();
        self.seen.extend(claims);
        Box::pin(async move { out })
    }
}

/// student 6's `peer::state::IncidentView::apply(update)`: the incident view takes every update
/// the client may show. returns whether it was new to the view.
pub trait IncidentSink: Send {
    fn apply(&mut self, update: &PeerUpdate) -> bool;
}

/// the stub: every update is new. it keeps them.
#[derive(Default)]
pub struct AllNew {
    pub applied: Vec<PeerUpdate>,
}

impl IncidentSink for AllNew {
    fn apply(&mut self, update: &PeerUpdate) -> bool {
        self.applied.push(update.clone());
        true
    }
}

/// where a logged acknowledgement goes once the client is back: student 2's dissemination.
pub trait Outbox: Send {
    fn publish(&mut self, update: PeerUpdate);
}

/// the stub: it keeps what it was given.
#[derive(Default)]
pub struct KeepOutbox {
    pub sent: Vec<PeerUpdate>,
}

impl Outbox for KeepOutbox {
    fn publish(&mut self, update: PeerUpdate) {
        self.sent.push(update);
    }
}

// ---------------------------------------------------------------------------
// the client and its reconnection
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconnectConfig {
    /// how often a step that has no answer yet is asked again.
    pub retry_ms: u64,
    /// a holder with no answer by then is given up for this reconnection (held updates are best
    /// effort; the cloud read still covers what the cloud knows).
    pub holder_timeout_ms: u64,
    /// logged actions not settled by then stay logged for the next reconnection; claims not
    /// answered by then likewise.
    pub send_timeout_ms: u64,
}

impl Default for ReconnectConfig {
    /// the numbers and why: d124.
    fn default() -> Self {
        ReconnectConfig { retry_ms: 500, holder_timeout_ms: 3_000, send_timeout_ms: 15_000 }
    }
}

/// the five steps, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Register,
    Collect,
    Catchup,
    Send,
    Claims,
}

/// what one reconnection did and how long each step took (the measurements of d126).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconnectReport {
    /// from going offline to starting the reconnection.
    pub offline_ms: u64,
    /// from starting the reconnection to the end of step 5: the reconciliation delay.
    pub total_ms: u64,
    pub register_ms: u64,
    pub collect_ms: u64,
    pub catchup_ms: u64,
    pub send_ms: u64,
    pub claims_ms: u64,
    pub holders: usize,
    pub holders_unreachable: usize,
    /// updates the holders handed over, and how many of them were new to the client.
    pub held_got: usize,
    pub held_new: usize,
    /// incidents `changes_since` listed, and how many were new to the client.
    pub changes_got: usize,
    pub changes_new: usize,
    pub reports_sent: usize,
    pub acks_sent: usize,
    /// speculative actions not sent because their incident had expired.
    pub obsolete: usize,
    /// reports and acks not settled by the send timeout; they stay logged.
    pub unsent: usize,
    pub claims: usize,
    pub claims_held: usize,
    pub claims_reconciling: usize,
    pub claims_refused: usize,
    /// claims whose lease ended before an answer came (d139).
    pub claims_expired: usize,
    pub claims_unanswered: usize,
    pub upto_before: Index,
    pub upto_after: Index,
}

/// what the client asks its driver to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Out {
    /// step 1: publish the row again, and say `Registered` once the servers have it.
    Register,
    /// step 2: ask holder number `holder` what it keeps for this client.
    Collect { holder: usize },
    /// tell a holder these are on disk now (no answer needed).
    AckHeld { holder: usize, epoch: u64, upto: u64 },
    /// step 3: `changes_since(since)` on the cloud.
    ChangesSince { since: Index },
    /// step 4: send a logged report to the cloud, always with the same request id.
    Submit { seq: u64, id: RequestId, spec: IncidentSpec },
    /// step 4: hand a logged acknowledgement to dissemination.
    Publish { seq: u64, update: PeerUpdate },
    /// step 5: hand the logged claims to reconciliation.
    Reconcile { claims: Vec<(u64, OfflineClaim)> },
    /// this update is on disk now: give it to the incident view.
    Show(PeerUpdate),
    /// the reconnection is over.
    Done(ReconnectReport),
}

/// what the driver tells the client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Registered,
    Held { holder: usize, epoch: u64, items: Vec<(u64, PeerUpdate)> },
    /// the answer to `ChangesSince { since }`.
    Changes { since: Index, changes: Vec<IncidentChange>, upto: Index },
    /// the cloud answered the report with this sequence number.
    Submitted { seq: u64 },
    /// dissemination took the ack with this sequence number.
    Published { seq: u64 },
    Reconciled { results: Vec<(u64, ClaimOutcome)> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HolderState {
    Waiting,
    Answered,
    GaveUp,
}

struct Run {
    phase: Phase,
    started_ms: u64,
    /// when the current step began, and when its request was last sent.
    phase_ms: u64,
    asked_ms: u64,
    holders: Vec<HolderState>,
    /// the reports and acks sent in step 4, and the claims handed over in step 5.
    sending: Vec<u64>,
    claims: Vec<u64>,
    report: ReconnectReport,
}

/// a client that can go offline, act speculatively, and come back.
pub struct OfflineClient<S: LogStore> {
    id: ClientId,
    /// the client id its reports are sent with. it must be used for nothing else, so that the log's
    /// sequence numbers make request ids that never clash.
    report_client: u64,
    cfg: ReconnectConfig,
    log: OfflineLog<S>,
    run: Option<Run>,
}

impl<S: LogStore> OfflineClient<S> {
    /// open the client's log. a client that crashed during a reconnection is still offline after
    /// this; call `start_reconnect` again.
    pub fn open(id: ClientId, report_client: u64, store: S, cfg: ReconnectConfig) -> io::Result<Self> {
        Ok(OfflineClient { id, report_client, cfg, log: OfflineLog::open(store)?, run: None })
    }

    pub fn id(&self) -> ClientId {
        self.id
    }

    pub fn log(&self) -> &OfflineLog<S> {
        &self.log
    }

    pub fn log_mut(&mut self) -> &mut OfflineLog<S> {
        &mut self.log
    }

    pub fn is_offline(&self) -> bool {
        self.log.offline_since().is_some()
    }

    /// the step a reconnection is in, if one is running.
    pub fn phase(&self) -> Option<Phase> {
        self.run.as_ref().map(|r| r.phase)
    }

    /// the client has lost its connection. a reconnection in progress is abandoned (it starts over).
    pub fn go_offline(&mut self, now_ms: u64) -> io::Result<()> {
        self.run = None;
        self.log.go_offline(now_ms)
    }

    /// report an incident while offline. it is speculative until the cloud has it.
    pub fn report(&mut self, spec: IncidentSpec, now_ms: u64) -> io::Result<RequestId> {
        let client = self.report_client;
        let seq = self.log.log_action(now_ms, |seq| SpecAction::Report { id: RequestId { client, seq }, spec })?;
        Ok(RequestId { client, seq })
    }

    /// acknowledge `incident` at `version` while offline.
    pub fn ack(&mut self, incident: Incident, version: Index, now_ms: u64) -> io::Result<u64> {
        self.log.log_action(now_ms, |_| SpecAction::Ack { incident, version })
    }

    /// claim a resource while offline: the owner's row key it was seen free at, the request the claim is
    /// made under, and how long the client may count on it. not acted on yet (`act`).
    pub fn claim(&mut self, item: ResourceRef, seen: Key, request: RequestId, lease_ms: u64, now_ms: u64) -> io::Result<u64> {
        let claimer = self.id;
        self.log.log_action(now_ms, |_| SpecAction::Claim(OfflineClaim { target: ClaimTarget::Resource(item), claimer, seen, made_ms: now_ms, request, lease_ms, acted: false }))
    }

    /// claim a response task while offline (d134, d139); the shared log decides it on reconnect.
    pub fn claim_task(&mut self, task: TaskRef, request: RequestId, lease_ms: u64, now_ms: u64) -> io::Result<u64> {
        let claimer = self.id;
        self.log.log_action(now_ms, |_| SpecAction::Claim(OfflineClaim { target: ClaimTarget::Task(task), claimer, seen: (0, 0), made_ms: now_ms, request, lease_ms, acted: false }))
    }

    /// act on claim `seq` (send a responder, start the task). only before the claim was ever handed to
    /// reconciliation, and on disk before it returns true: show the action only then (d139).
    pub fn act(&mut self, seq: u64) -> io::Result<bool> {
        self.log.mark_acted(seq)
    }

    /// the claims reconciliation answered `Held`: the client holds them until their lease ends, or until
    /// it gives them back (`reconcile::LiveReconciler::release_logged`, d139).
    pub fn held(&self) -> Vec<(u64, OfflineClaim)> {
        self.settled_as(ClaimOutcome::Held)
    }

    fn settled_as(&self, outcome: ClaimOutcome) -> Vec<(u64, OfflineClaim)> {
        self.log
            .actions()
            .filter(|l| l.settled == Some(Settle::Claim(outcome)))
            .filter_map(|l| match &l.action {
                SpecAction::Claim(c) => Some((l.seq, c.clone())),
                _ => None,
            })
            .collect()
    }

    /// the claims reconciliation answered `Reconciling`: the client acted on them and lost, so it must
    /// undo what it did and withdraw. kept here so that a restarted client can still withdraw
    /// (`reconcile::LiveReconciler::undone_logged`, d139), until a compaction drops settled actions.
    pub fn reconciling(&self) -> Vec<(u64, OfflineClaim)> {
        self.settled_as(ClaimOutcome::Reconciling)
    }

    /// the unsettled claim on `target`, if there is one.
    pub fn claim_on(&self, target: ClaimTarget) -> Option<&Logged> {
        self.log.unsettled().find(|l| matches!(&l.action, SpecAction::Claim(c) if c.target == target))
    }

    /// an update that arrived while online (from a peer, or from the cloud). returns it if it is new
    /// to the client, once it is on disk.
    pub fn receive(&mut self, update: PeerUpdate, now_ms: u64) -> io::Result<Option<PeerUpdate>> {
        Ok(self.log.receive(vec![update], None, now_ms)?.pop())
    }

    /// what the client shows: every update it has whose incident has not expired. an update with
    /// version 0 is labelled speculative (`is_speculative`).
    pub fn view(&self, now_ms: u64) -> Vec<&PeerUpdate> {
        self.log.updates().filter(|u| u.expires_ms() > now_ms).collect()
    }

    /// the client's own actions that are still speculative.
    pub fn speculative(&self) -> Vec<&Logged> {
        self.log.unsettled().collect()
    }

    /// start (or start over) a reconnection with `holders` holders to collect from.
    pub fn start_reconnect(&mut self, now_ms: u64, holders: usize) -> io::Result<Vec<Out>> {
        if let Some(e) = self.log.failed() {
            return Err(io::Error::other(e.to_string()));
        }
        self.log.expire(now_ms);
        let report = ReconnectReport { offline_ms: self.log.offline_since().map_or(0, |t| now_ms.saturating_sub(t)), holders, upto_before: self.log.upto(), ..ReconnectReport::default() };
        self.run = Some(Run { phase: Phase::Register, started_ms: now_ms, phase_ms: now_ms, asked_ms: now_ms, holders: vec![HolderState::Waiting; holders], sending: Vec::new(), claims: Vec::new(), report });
        Ok(vec![Out::Register])
    }

    pub fn on_event(&mut self, now_ms: u64, ev: Event) -> io::Result<Vec<Out>> {
        match ev {
            Event::Registered => {
                let Some(run) = self.run.as_mut() else { return Ok(Vec::new()) };
                if run.phase != Phase::Register {
                    return Ok(Vec::new());
                }
                run.report.register_ms = now_ms.saturating_sub(run.phase_ms);
                self.enter_collect(now_ms)
            }
            Event::Held { holder, epoch, items } => self.on_held(now_ms, holder, epoch, items),
            Event::Changes { since, changes, upto } => self.on_changes(now_ms, since, changes, upto),
            Event::Submitted { seq } => self.on_settled(now_ms, seq, Settle::Confirmed),
            Event::Published { seq } => self.on_settled(now_ms, seq, Settle::Delivered),
            Event::Reconciled { results } => self.on_reconciled(now_ms, results),
        }
    }

    /// time passed: ask again what has no answer, and give up what waited too long.
    pub fn tick(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        self.log.expire(now_ms);
        let retry_ms = self.cfg.retry_ms;
        let Some(run) = self.run.as_mut() else { return Ok(Vec::new()) };
        let due = now_ms >= run.asked_ms.saturating_add(retry_ms);
        match run.phase {
            Phase::Register => {
                if due {
                    run.asked_ms = now_ms;
                    return Ok(vec![Out::Register]);
                }
            }
            Phase::Collect => {
                if now_ms >= run.phase_ms.saturating_add(self.cfg.holder_timeout_ms) {
                    for h in run.holders.iter_mut().filter(|h| **h == HolderState::Waiting) {
                        *h = HolderState::GaveUp;
                    }
                }
                if run.holders.iter().all(|h| *h != HolderState::Waiting) {
                    return self.enter_catchup(now_ms);
                }
                if due {
                    run.asked_ms = now_ms;
                    return Ok((0..run.holders.len()).filter(|h| run.holders[*h] == HolderState::Waiting).map(|holder| Out::Collect { holder }).collect());
                }
            }
            Phase::Catchup => {
                if due {
                    run.asked_ms = now_ms;
                    return Ok(vec![Out::ChangesSince { since: self.log.upto() }]);
                }
            }
            Phase::Send => {
                if now_ms >= run.phase_ms.saturating_add(self.cfg.send_timeout_ms) {
                    return self.enter_claims(now_ms);
                }
                if due {
                    run.asked_ms = now_ms;
                    return Ok(run.sending.iter().filter_map(|seq| send_out(&self.log, self.id, *seq)).collect());
                }
            }
            Phase::Claims => {
                // handed over once per reconnection; reconciliation does its own retries
                if now_ms >= run.phase_ms.saturating_add(self.cfg.send_timeout_ms) {
                    return self.finish(now_ms);
                }
            }
        }
        Ok(Vec::new())
    }

    /// a holder's answer. taken at any time, even late or twice: what is new goes to disk, is
    /// shown, and then acknowledged to the holder.
    fn on_held(&mut self, now_ms: u64, holder: usize, epoch: u64, items: Vec<(u64, PeerUpdate)>) -> io::Result<Vec<Out>> {
        let count = items.len();
        let upto = items.iter().map(|(seq, _)| *seq).max();
        let new = self.log.receive(items.into_iter().map(|(_, u)| u).collect(), None, now_ms)?;
        let mut out: Vec<Out> = new.iter().cloned().map(Out::Show).collect();
        if let Some(upto) = upto {
            out.push(Out::AckHeld { holder, epoch, upto });
        }
        let mut collect_done = false;
        if let Some(run) = self.run.as_mut() {
            if let Some(h) = run.holders.get_mut(holder) {
                if *h != HolderState::Answered {
                    *h = HolderState::Answered;
                    run.report.held_got += count;
                    run.report.held_new += new.len();
                }
            }
            collect_done = run.phase == Phase::Collect && run.holders.iter().all(|h| *h != HolderState::Waiting);
        }
        if collect_done {
            out.extend(self.enter_catchup(now_ms)?);
        }
        Ok(out)
    }

    /// the cloud's answer to step 3. only the answer to the read from the saved `upto` counts.
    fn on_changes(&mut self, now_ms: u64, since: Index, changes: Vec<IncidentChange>, upto: Index) -> io::Result<Vec<Out>> {
        if self.run.as_ref().map_or(true, |r| r.phase != Phase::Catchup) || since != self.log.upto() {
            return Ok(Vec::new());
        }
        let updates: Vec<PeerUpdate> = changes.iter().map(PeerUpdate::from_change).collect();
        let got = updates.len();
        // the updates and the new upto go to disk in one write
        let new = self.log.receive(updates, Some(upto.max(since)), now_ms)?;
        let run = self.run.as_mut().expect("checked above");
        run.report.changes_got = got;
        run.report.changes_new = new.len();
        run.report.catchup_ms = now_ms.saturating_sub(run.phase_ms);
        let mut out: Vec<Out> = new.into_iter().map(Out::Show).collect();
        out.extend(self.enter_send(now_ms)?);
        Ok(out)
    }

    /// a report or an ack was taken. settled at any time; step 4 ends when all of its are.
    fn on_settled(&mut self, now_ms: u64, seq: u64, how: Settle) -> io::Result<Vec<Out>> {
        let fresh = self.log.get(seq).is_some_and(|l| l.settled.is_none());
        if fresh {
            self.log.settle(&[(seq, how)])?;
        }
        let Some(run) = self.run.as_mut() else { return Ok(Vec::new()) };
        if fresh && run.sending.contains(&seq) {
            match how {
                Settle::Confirmed => run.report.reports_sent += 1,
                Settle::Delivered => run.report.acks_sent += 1,
                _ => {}
            }
        }
        let log = &self.log;
        if run.phase == Phase::Send && run.sending.iter().all(|s| log.get(*s).map_or(true, |l| l.settled.is_some())) {
            return self.enter_claims(now_ms);
        }
        Ok(Vec::new())
    }

    /// reconciliation's answers for the claims of step 5.
    fn on_reconciled(&mut self, now_ms: u64, results: Vec<(u64, ClaimOutcome)>) -> io::Result<Vec<Out>> {
        let Some(run) = self.run.as_ref() else { return Ok(Vec::new()) };
        if run.phase != Phase::Claims {
            return Ok(Vec::new());
        }
        let handed: BTreeSet<u64> = run.claims.iter().copied().collect();
        let mut settle: BTreeMap<u64, Settle> = BTreeMap::new();
        for (seq, outcome) in results {
            if handed.contains(&seq) && self.log.get(seq).is_some_and(|l| l.settled.is_none()) {
                settle.entry(seq).or_insert(Settle::Claim(outcome));
            }
        }
        let settle: Vec<(u64, Settle)> = settle.into_iter().collect();
        self.log.settle(&settle)?;
        let run = self.run.as_mut().expect("checked above");
        for (_, how) in &settle {
            match how {
                Settle::Claim(ClaimOutcome::Held) => run.report.claims_held += 1,
                Settle::Claim(ClaimOutcome::Reconciling) => run.report.claims_reconciling += 1,
                Settle::Claim(ClaimOutcome::Refused) => run.report.claims_refused += 1,
                Settle::Claim(ClaimOutcome::Expired) => run.report.claims_expired += 1,
                _ => {}
            }
        }
        self.finish(now_ms)
    }

    /// step 2: ask every holder.
    fn enter_collect(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        let run = self.run.as_mut().expect("a step change happens during a run");
        run.phase = Phase::Collect;
        run.phase_ms = now_ms;
        run.asked_ms = now_ms;
        let waiting: Vec<usize> = (0..run.holders.len()).filter(|h| run.holders[*h] == HolderState::Waiting).collect();
        if waiting.is_empty() {
            return self.enter_catchup(now_ms);
        }
        Ok(waiting.into_iter().map(|holder| Out::Collect { holder }).collect())
    }

    /// step 3: read what changed in the cloud since the saved `upto`.
    fn enter_catchup(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        let run = self.run.as_mut().expect("a step change happens during a run");
        run.report.collect_ms = now_ms.saturating_sub(run.phase_ms);
        run.report.holders_unreachable = run.holders.iter().filter(|h| **h == HolderState::GaveUp).count();
        run.phase = Phase::Catchup;
        run.phase_ms = now_ms;
        run.asked_ms = now_ms;
        Ok(vec![Out::ChangesSince { since: self.log.upto() }])
    }

    /// step 4: send the logged reports and acks. those whose incident has expired are obsolete and
    /// are not sent.
    fn enter_send(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        let mut obsolete = Vec::new();
        let mut sending = Vec::new();
        for l in self.log.unsettled() {
            let ends = match &l.action {
                SpecAction::Report { spec, .. } => expiry(spec),
                SpecAction::Ack { incident, .. } => expiry(&incident.spec),
                SpecAction::Claim(_) => continue,
            };
            if ends <= now_ms {
                obsolete.push((l.seq, Settle::Obsolete));
            } else {
                sending.push(l.seq);
            }
        }
        self.log.settle(&obsolete)?;
        let out: Vec<Out> = sending.iter().filter_map(|seq| send_out(&self.log, self.id, *seq)).collect();
        let run = self.run.as_mut().expect("a step change happens during a run");
        run.report.obsolete += obsolete.len();
        run.phase = Phase::Send;
        run.phase_ms = now_ms;
        run.asked_ms = now_ms;
        run.sending = sending;
        if run.sending.is_empty() {
            return self.enter_claims(now_ms);
        }
        Ok(out)
    }

    /// step 5: hand the logged claims to reconciliation.
    fn enter_claims(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        // on disk before they go: from now on none of them is acted on (d139)
        let seqs: Vec<u64> = self.log.unsettled().filter(|l| matches!(l.action, SpecAction::Claim(_))).map(|l| l.seq).collect();
        self.log.mark_handed(&seqs)?;
        let log = &self.log;
        let run = self.run.as_mut().expect("a step change happens during a run");
        if run.phase == Phase::Send {
            run.report.send_ms = now_ms.saturating_sub(run.phase_ms);
            run.report.unsent = run.sending.iter().filter(|s| log.get(**s).is_some_and(|l| l.settled.is_none())).count();
        }
        let claims: Vec<(u64, OfflineClaim)> = log
            .unsettled()
            .filter_map(|l| match &l.action {
                SpecAction::Claim(c) => Some((l.seq, c.clone())),
                _ => None,
            })
            .collect();
        run.phase = Phase::Claims;
        run.phase_ms = now_ms;
        run.asked_ms = now_ms;
        run.claims = claims.iter().map(|(seq, _)| *seq).collect();
        run.report.claims = claims.len();
        if claims.is_empty() {
            return self.finish(now_ms);
        }
        Ok(vec![Out::Reconcile { claims }])
    }

    /// the end: the client is online again.
    fn finish(&mut self, now_ms: u64) -> io::Result<Vec<Out>> {
        let mut run = self.run.take().expect("finish happens during a run");
        if run.phase == Phase::Claims {
            run.report.claims_ms = now_ms.saturating_sub(run.phase_ms);
        }
        let log = &self.log;
        run.report.claims_unanswered = run.claims.iter().filter(|s| log.get(**s).is_some_and(|l| l.settled.is_none())).count();
        run.report.total_ms = now_ms.saturating_sub(run.started_ms);
        run.report.upto_after = self.log.upto();
        self.log.go_online(now_ms)?;
        Ok(vec![Out::Done(run.report)])
    }
}

/// what to send for logged action `seq` in step 4, if it still needs sending.
fn send_out<S: LogStore>(log: &OfflineLog<S>, me: ClientId, seq: u64) -> Option<Out> {
    let l = log.get(seq).filter(|l| l.settled.is_none())?;
    match &l.action {
        SpecAction::Report { id, spec } => Some(Out::Submit { seq, id: *id, spec: spec.clone() }),
        SpecAction::Ack { incident, version } => Some(Out::Publish { seq, update: PeerUpdate::ack(incident.clone(), *version, me) }),
        SpecAction::Claim(_) => None,
    }
}

// ---------------------------------------------------------------------------
// the driver on the real network
// ---------------------------------------------------------------------------

/// step 1 on the real network: publish the row again and wait until the servers have it.
pub trait Registrar: Send + Sync {
    /// true once registered, false if it gave up.
    fn register(&self) -> BoxFut<'_, bool>;
}

/// a client hosted by a `ClientHost` (the simulated clients of rm-load and the tests): `reconnect`
/// sends its row at once, then this waits until `need` servers list it again.
pub struct HostRegistrar {
    pub host: Arc<ClientHost>,
    pub id: ClientId,
    pub servers: Vec<String>,
    pub need: usize,
    pub give_up_ms: u64,
}

impl HostRegistrar {
    /// waits for a majority of `servers`, for up to 30 s.
    pub fn new(host: Arc<ClientHost>, id: ClientId, servers: Vec<String>) -> Self {
        let need = servers.len() / 2 + 1;
        HostRegistrar { host, id, servers, need, give_up_ms: 30_000 }
    }
}

impl Registrar for HostRegistrar {
    fn register(&self) -> BoxFut<'_, bool> {
        Box::pin(async move {
            self.host.reconnect(self.id);
            let Some(row) = self.host.row(self.id) else { return false };
            let started = Instant::now();
            loop {
                // ask every server at once; a silent one takes 2 s to time out
                let mut asks = tokio::task::JoinSet::new();
                for a in self.servers.clone() {
                    let zone = row.zone;
                    asks.spawn(async move { dir_query_at(&a, Query::InZone(zone)).await });
                }
                let mut have = 0;
                while let Some(r) = asks.join_next().await {
                    if let Ok(Ok(rows)) = r {
                        if rows.iter().any(|r| r.id == row.id && r.key() >= row.key()) {
                            have += 1;
                        }
                    }
                }
                if have >= self.need {
                    return true;
                }
                if started.elapsed() >= Duration::from_millis(self.give_up_ms) {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    }
}

/// what the driver needs from the outside.
pub struct Wiring {
    pub cloud: Client,
    pub registrar: Arc<dyn Registrar>,
    /// the holders to collect from, by address.
    pub holders: Vec<String>,
    /// the zones `changes_since` reads (the client's subscribed zones); empty means every zone.
    pub zones: Vec<ZoneId>,
    /// a client id used only for `changes_since` requests, and its counter (student 5's advice:
    /// the read makes a new request id each time).
    pub changes_client: u64,
    pub changes_seq: Arc<AtomicU64>,
    /// how long one call to a holder may take.
    pub hold_call_ms: u64,
    /// how often the client's timers are looked at.
    pub tick_ms: u64,
}

/// a call the driver has running, so a retry does not start a second one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Busy {
    Register,
    Collect(usize),
    Changes,
    Submit(u64),
}

enum Msg {
    Ev(Event),
    Free(Busy),
}

/// run one reconnection of `client` on the real network, from start to `Done`. updates go to
/// `sink` once they are on disk; logged acks go to `outbox`; logged claims go to `reconciler`.
pub async fn reconnect<S: LogStore>(client: &mut OfflineClient<S>, w: &Wiring, reconciler: &mut dyn Reconciler, sink: &mut dyn IncidentSink, outbox: &mut dyn Outbox) -> io::Result<ReconnectReport> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Msg>();
    let mut busy: BTreeSet<Busy> = BTreeSet::new();
    let mut tasks = tokio::task::JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(w.tick_ms.max(1)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let me = client.id();
    let mut outs = client.start_reconnect(now_ms(), w.holders.len())?;
    // events made right here (dissemination and reconciliation answer at once), fed back one by one
    let mut local: std::collections::VecDeque<Event> = std::collections::VecDeque::new();
    loop {
        let mut done = None;
        for out in outs.drain(..) {
            match out {
                Out::Register => {
                    if busy.insert(Busy::Register) {
                        let (r, tx) = (w.registrar.clone(), tx.clone());
                        tasks.spawn(async move {
                            if r.register().await {
                                let _ = tx.send(Msg::Ev(Event::Registered));
                            }
                            let _ = tx.send(Msg::Free(Busy::Register));
                        });
                    }
                }
                Out::Collect { holder } => {
                    if busy.insert(Busy::Collect(holder)) {
                        let (addr, tx, ms) = (w.holders[holder].clone(), tx.clone(), w.hold_call_ms);
                        tasks.spawn(async move {
                            if let Ok(HoldReply::Items { epoch, items }) = hold_call::<PeerUpdate>(&addr, &HoldMsg::Collect { me }, ms).await {
                                let _ = tx.send(Msg::Ev(Event::Held { holder, epoch, items }));
                            }
                            let _ = tx.send(Msg::Free(Busy::Collect(holder)));
                        });
                    }
                }
                Out::AckHeld { holder, epoch, upto } => {
                    // fire and forget, and not tied to this function: an ack that is lost only
                    // means the holder hands the same updates over again next time
                    let (addr, ms) = (w.holders[holder].clone(), w.hold_call_ms);
                    tokio::spawn(async move {
                        let _ = hold_call::<PeerUpdate>(&addr, &HoldMsg::Ack { me, epoch, upto }, ms).await;
                    });
                }
                Out::ChangesSince { since } => {
                    if busy.insert(Busy::Changes) {
                        let (cloud, tx, zones, cid, seq) = (w.cloud.clone(), tx.clone(), w.zones.clone(), w.changes_client, w.changes_seq.clone());
                        tasks.spawn(async move {
                            if let Ok(a) = cloud.changes_since(cid, &seq, since, &zones).await {
                                let _ = tx.send(Msg::Ev(Event::Changes { since, changes: a.changes, upto: a.upto }));
                            }
                            let _ = tx.send(Msg::Free(Busy::Changes));
                        });
                    }
                }
                Out::Submit { seq, id, spec } => {
                    if busy.insert(Busy::Submit(seq)) {
                        let (cloud, tx) = (w.cloud.clone(), tx.clone());
                        tasks.spawn(async move {
                            // the same request id every time, so the cloud keeps one incident however
                            // often this is sent
                            if cloud.request(id, ClientOp::SubmitIncident(spec)).await.is_ok() {
                                let _ = tx.send(Msg::Ev(Event::Submitted { seq }));
                            }
                            let _ = tx.send(Msg::Free(Busy::Submit(seq)));
                        });
                    }
                }
                Out::Publish { seq, update } => {
                    outbox.publish(update);
                    local.push_back(Event::Published { seq });
                }
                Out::Reconcile { claims } => {
                    let results = reconciler.on_reconnect(claims).await;
                    local.push_back(Event::Reconciled { results });
                }
                Out::Show(update) => {
                    sink.apply(&update);
                }
                Out::Done(report) => done = Some(report),
            }
        }
        if let Some(report) = done {
            return Ok(report);
        }
        if let Some(ev) = local.pop_front() {
            // one at a time, because each may move the client to the next step
            outs = client.on_event(now_ms(), ev)?;
            continue;
        }
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(Msg::Ev(ev)) => outs = client.on_event(now_ms(), ev)?,
                Some(Msg::Free(b)) => { busy.remove(&b); }
                None => {}
            },
            _ = tick.tick() => outs = client.tick(now_ms())?,
            _ = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
}

#[cfg(test)]
pub(crate) fn sample_update(n: u64, version: Index) -> PeerUpdate {
    use crate::types::{Category, IncidentStatus};
    let spec = IncidentSpec { reporter: 1, category: Category::ALL[(n % 7) as usize], zone: (n % 50) as ZoneId, severity: 1 + (n % 5) as u8, created_ms: now_ms(), ttl_ms: 600_000 };
    PeerUpdate { incident: Incident { id: RequestId { client: 1, seq: n }, spec, status: IncidentStatus::Open }, kind: UpdateKind::Summary, version, outcome: None, from: 2 }
}

#[cfg(test)]
mod tests;
