//! The directory: who is online, in which zone, what they can do or provide, and where to reach
//! them. Each of the three cloud servers keeps a full copy. The copies stay the same without the
//! servers coordinating:
//!
//! 1. Only the client sends updates about its own row. Servers never edit a client's row on their own.
//! 2. Each time the client changes something (zone, availability, capabilities), it adds 1 to its version.
//! 3. The client sends every update to all 3 servers.
//! 4. A server applies an update only if its version is higher than the one it already has.
//! 5. The client re-sends its current full row every 2 s (heartbeat).
//! 6. A server deletes a row when it has heard nothing from that client for 6 s.
//!
//! The version compared in rule 4 is the pair `(incarnation, version)`: a restarted client starts a
//! new, higher incarnation. Rules 1-3 and 5 are the client's side (`owner`); this module is one
//! server's copy, a plain state machine with no I/O that takes time as an argument (as the Raft core
//! does, design log D3). It lives in memory only: after a restart, heartbeats rebuild it.
//!
//! Using a resource is a separate step: the claimer asks the resource itself (`claim`). The table is
//! only used to find candidates, so a copy that is briefly behind costs at most a refused claim.
//!
//! `net` connects these cores to TCP; the node holds a `Directory` and answers from it (design log
//! D77-D83).

pub mod claim;
mod durable;
pub mod msg;
pub mod net;
pub mod owner;
#[cfg(test)]
mod tests;
pub mod watch;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::types::{ResourceKind, ZoneId};
use crate::util::fnv64;
use msg::*;

#[derive(Clone, Debug)]
pub struct DirConfig {
    /// How often clients re-send their row; a returning server waits this long before it counts as current.
    pub heartbeat_ms: u64,
    /// A row is deleted after this long without hearing from its client (three missed heartbeats).
    pub expiry_ms: u64,
    /// How long a server remembers the key of a row it deleted.
    pub forget_ms: u64,
}

impl Default for DirConfig {
    fn default() -> Self {
        DirConfig { heartbeat_ms: 2_000, expiry_ms: 6_000, forget_ms: 30_000 }
    }
}

/// What `apply` did with one update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    Added,
    Changed,
    /// A heartbeat: the same key as the stored row. Only the time last heard changes.
    Refreshed,
    Left,
    /// Older than what this copy holds or remembers; nothing changed.
    Old,
    /// From a lower incarnation while a higher one is online: either a delayed message from before a
    /// restart, or a second process using the same client ID. Nothing changed.
    OtherIncarnation,
    Invalid(&'static str),
}

// Defined with the messages, because clients receive them too (design log D140).
pub use msg::{Change, Filter};

pub type SubId = u32;

/// Changes are kept for a subscriber that has not read them up to this many; older ones are dropped
/// and counted, and the subscriber should read a fresh query instead.
pub const SUB_QUEUE: usize = 10_000;

struct Subscriber {
    filter: Filter,
    queue: VecDeque<Change>,
    missed: u64,
}

/// Things the node should write to its event log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Notice {
    /// An update from incarnation `other` arrived while `kept` (higher) is online. Repeated notices for
    /// one ID mean two live processes share it; the higher incarnation is kept.
    DuplicateRegistration { id: ClientId, kept: u64, other: u64 },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirStats {
    pub added: u64,
    pub changed: u64,
    pub refreshed: u64,
    pub left: u64,
    pub expired: u64,
    pub old: u64,
    pub duplicates: u64,
    pub invalid: u64,
    pub restores: u64,
}

/// A free resource as the directory shows it: a candidate for a plan, to be claimed from its owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FreeResource {
    pub item: ResourceRef,
    pub kind: ResourceKind,
    pub zone: ZoneId,
    pub quantity: u32,
    /// The owner's row version this was read at.
    pub version: u64,
}

struct Entry {
    row: Row,
    /// When this server last heard from the client, on its own clock.
    heard_ms: u64,
}

struct MarkEntry {
    mark: Mark,
    until_ms: u64,
}

/// One server's copy of the directory.
pub struct Directory {
    cfg: DirConfig,
    rows: BTreeMap<ClientId, Entry>,
    marks: BTreeMap<ClientId, MarkEntry>,
    subs: BTreeMap<SubId, Subscriber>,
    /// Subscribers with something to read, so that a server with thousands of subscribers sends only to
    /// these after an update (design log D140).
    ready: BTreeSet<SubId>,
    /// Subscribers by the zone their filter names, by the zone they listen to (when they name no
    /// zone), and the rest, so that a change visits only those that may match it (design log D145).
    by_zone: BTreeMap<ZoneId, BTreeSet<SubId>>,
    by_listening: BTreeMap<ZoneId, BTreeSet<SubId>>,
    unzoned: BTreeSet<SubId>,
    next_sub: SubId,
    notices: Vec<Notice>,
    /// Until then the copy may be missing clients (it has just started or returned).
    settled_ms: u64,
    pub stats: DirStats,
}

impl Directory {
    /// An empty copy. It counts as current one heartbeat period from `now_ms`, when every online
    /// client has sent its row.
    pub fn new(cfg: DirConfig, now_ms: u64) -> Self {
        let settled_ms = now_ms + cfg.heartbeat_ms;
        Directory { cfg, rows: BTreeMap::new(), marks: BTreeMap::new(), subs: BTreeMap::new(), ready: BTreeSet::new(), by_zone: BTreeMap::new(), by_listening: BTreeMap::new(), unzoned: BTreeSet::new(), next_sub: 1, notices: Vec::new(), settled_ms, stats: DirStats::default() }
    }

    pub fn config(&self) -> &DirConfig {
        &self.cfg
    }

    // ----- updates from clients -----

    pub fn apply(&mut self, update: &Update, now_ms: u64) -> Applied {
        match update {
            Update::Publish(row) => {
                if let Err(e) = row.check() {
                    self.stats.invalid += 1;
                    return Applied::Invalid(e);
                }
                self.publish(row, now_ms)
            }
            Update::Leave { id, incarnation, version } => self.leave(*id, (*incarnation, *version), now_ms),
        }
    }

    /// Rules 4 and 6 for one row. `heard_ms` is when the row was heard from its client: now, or
    /// earlier for a row copied from another server.
    fn publish(&mut self, row: &Row, heard_ms: u64) -> Applied {
        let key = row.key();
        if let Some(e) = self.rows.get_mut(&row.id) {
            let have = e.row.key();
            if key == have {
                e.heard_ms = e.heard_ms.max(heard_ms);
                self.stats.refreshed += 1;
                return Applied::Refreshed;
            }
            if key < have {
                if row.incarnation < have.0 {
                    self.stats.duplicates += 1;
                    self.notices.push(Notice::DuplicateRegistration { id: row.id, kept: have.0, other: row.incarnation });
                    return Applied::OtherIncarnation;
                }
                self.stats.old += 1;
                return Applied::Old;
            }
            let old = std::mem::replace(&mut e.row, row.clone());
            e.heard_ms = heard_ms;
            self.stats.changed += 1;
            self.notify(Change::Changed { old, new: row.clone() });
            return Applied::Changed;
        }
        if let Some(m) = self.marks.get(&row.id) {
            let back = match m.mark.kind {
                MarkKind::Left => key > m.mark.key,
                MarkKind::Expired => key >= m.mark.key,
            };
            if !back {
                self.stats.old += 1;
                return Applied::Old;
            }
        }
        self.marks.remove(&row.id);
        self.rows.insert(row.id, Entry { row: row.clone(), heard_ms });
        self.stats.added += 1;
        self.notify(Change::Added(row.clone()));
        Applied::Added
    }

    fn leave(&mut self, id: ClientId, key: Key, now_ms: u64) -> Applied {
        let newest = self.rows.get(&id).map(|e| e.row.key()).or(self.marks.get(&id).map(|m| m.mark.key));
        if newest.is_some_and(|have| key <= have) {
            self.stats.old += 1;
            return Applied::Old;
        }
        // The mark stops a delayed, older update from bringing the row back.
        self.marks.insert(id, MarkEntry { mark: Mark { kind: MarkKind::Left, key }, until_ms: now_ms + self.cfg.forget_ms });
        if let Some(e) = self.rows.remove(&id) {
            self.stats.left += 1;
            self.notify(Change::Left(e.row));
        }
        Applied::Left
    }

    /// Delete rows not heard from for `expiry_ms` on this server's clock, and forget old marks.
    /// Returns the number of rows deleted.
    pub fn expire(&mut self, now_ms: u64) -> usize {
        let expiry = self.cfg.expiry_ms;
        let gone: Vec<ClientId> = self.rows.iter().filter(|(_, e)| now_ms.saturating_sub(e.heard_ms) >= expiry).map(|(id, _)| *id).collect();
        for id in &gone {
            let e = self.rows.remove(id).unwrap();
            self.marks.insert(*id, MarkEntry { mark: Mark { kind: MarkKind::Expired, key: e.row.key() }, until_ms: now_ms + self.cfg.forget_ms });
            self.stats.expired += 1;
            self.notify(Change::Expired(e.row));
        }
        self.marks.retain(|_, m| m.until_ms > now_ms);
        gone.len()
    }

    // ----- copying a table between servers -----

    pub fn snapshot(&self, now_ms: u64) -> DirSnapshot {
        DirSnapshot {
            rows: self.rows.values().map(|e| (e.row.clone(), now_ms.saturating_sub(e.heard_ms))).collect(),
            marks: self.marks.iter().map(|(id, m)| (*id, m.mark, m.until_ms.saturating_sub(now_ms))).collect(),
        }
    }

    /// Take in another server's table. Each of its rows is applied as an update heard as long ago as
    /// the other server heard it, so the higher key wins row by row and no key here goes down. Rows
    /// only this copy holds stay, and expire on this server's clock if their client is gone. The copy
    /// counts as current one heartbeat period from now. Returns the number of rows added or changed.
    pub fn restore(&mut self, snap: &DirSnapshot, now_ms: u64) -> usize {
        for (id, mark, left_ms) in &snap.marks {
            if mark.kind == MarkKind::Left && self.rows.get(id).is_some_and(|e| e.row.key() < mark.key) {
                let e = self.rows.remove(id).unwrap();
                self.stats.left += 1;
                self.notify(Change::Left(e.row));
            }
            if self.rows.contains_key(id) {
                continue;
            }
            let until_ms = now_ms + (*left_ms).min(self.cfg.forget_ms);
            match self.marks.get_mut(id) {
                Some(m) if m.mark.key >= mark.key => m.until_ms = m.until_ms.max(until_ms),
                _ => {
                    self.marks.insert(*id, MarkEntry { mark: *mark, until_ms });
                }
            }
        }
        let mut taken = 0;
        for (row, age_ms) in &snap.rows {
            if row.check().is_err() {
                self.stats.invalid += 1;
                continue;
            }
            if matches!(self.publish(row, now_ms.saturating_sub(*age_ms)), Applied::Added | Applied::Changed) {
                taken += 1;
            }
        }
        self.stats.restores += 1;
        self.settled_ms = now_ms + self.cfg.heartbeat_ms;
        taken
    }

    /// False for one heartbeat period after the copy started, took in another table, or was marked
    /// behind: until then it may be missing clients.
    pub fn is_settled(&self, now_ms: u64) -> bool {
        now_ms >= self.settled_ms
    }

    /// The copy may have missed updates (its server was silent): it counts as current only one
    /// heartbeat period from now, when every online client has sent its row again. A peer's table,
    /// if one arrives, fills it in sooner but does not shorten the wait (design log D83).
    pub fn mark_behind(&mut self, now_ms: u64) {
        self.settled_ms = self.settled_ms.max(now_ms + self.cfg.heartbeat_ms);
    }

    // ----- queries -----

    pub fn get(&self, id: ClientId) -> Option<&Row> {
        self.rows.get(&id).map(|e| &e.row)
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The rows a query asks for, by client ID.
    pub fn query(&self, query: &Query) -> Vec<Row> {
        self.matching(&Filter::of(query))
    }

    /// The rows a filter matches, by client ID.
    pub fn matching(&self, filter: &Filter) -> Vec<Row> {
        self.rows.values().filter(|e| filter.matches(&e.row)).map(|e| e.row.clone()).collect()
    }

    /// Every resource that its owner shows as free.
    pub fn free_resources(&self) -> Vec<FreeResource> {
        let mut out = Vec::new();
        for e in self.rows.values() {
            for it in e.row.resources.iter().filter(|it| it.available) {
                out.push(FreeResource { item: ResourceRef { owner: e.row.id, item: it.item }, kind: it.kind, zone: e.row.zone, quantity: it.quantity, version: e.row.version });
            }
        }
        out
    }

    /// Fingerprint of the live rows' `(id, incarnation, version)`. Two copies with the same hash
    /// hold the same rows.
    pub fn hash(&self) -> u64 {
        let keys: Vec<(ClientId, u64, u64)> = self.rows.values().map(|e| (e.row.id, e.row.incarnation, e.row.version)).collect();
        fnv64(&bincode::serialize(&keys).expect("keys serialize"))
    }

    /// The key this copy holds for a client, or remembers for a row it deleted.
    pub fn key_of(&self, id: ClientId) -> Option<Key> {
        self.rows.get(&id).map(|e| e.row.key()).or(self.marks.get(&id).map(|m| m.mark.key))
    }

    // ----- publish-subscribe inside the server process -----

    /// Start receiving every row change that matches `filter` (before or after the change).
    pub fn subscribe(&mut self, filter: Filter) -> SubId {
        let id = self.next_sub;
        self.next_sub += 1;
        self.subs.insert(id, Subscriber { filter, queue: VecDeque::new(), missed: 0 });
        match (filter.zone, filter.listening) {
            (Some(z), _) => self.by_zone.entry(z).or_default().insert(id),
            (None, Some(z)) => self.by_listening.entry(z).or_default().insert(id),
            (None, None) => self.unzoned.insert(id),
        };
        id
    }

    pub fn unsubscribe(&mut self, id: SubId) {
        let Some(s) = self.subs.remove(&id) else { return };
        self.ready.remove(&id);
        let index = match (s.filter.zone, s.filter.listening) {
            (Some(z), _) => self.by_zone.get_mut(&z),
            (None, Some(z)) => self.by_listening.get_mut(&z),
            (None, None) => Some(&mut self.unzoned),
        };
        if let Some(set) = index {
            set.remove(&id);
        }
    }

    /// The subscriber's queue overflowed since it was last taken: it should get a full list.
    pub fn overflowed(&self, id: SubId) -> bool {
        self.subs.get(&id).is_some_and(|s| s.missed > 0)
    }

    pub fn filter_of(&self, id: SubId) -> Option<Filter> {
        self.subs.get(&id).map(|s| s.filter)
    }

    /// Number of subscribers.
    pub fn subscribers(&self) -> usize {
        self.subs.len()
    }

    /// Changes since the last call, oldest first, and how many were dropped because the queue was
    /// full. After a drop the subscriber should read a fresh query.
    pub fn take(&mut self, id: SubId) -> (Vec<Change>, u64) {
        self.ready.remove(&id);
        match self.subs.get_mut(&id) {
            Some(s) => (s.queue.drain(..).collect(), std::mem::take(&mut s.missed)),
            None => (Vec::new(), 0),
        }
    }

    /// The subscribers that have changes to read since they were last taken, and forget that they do.
    pub fn take_ready(&mut self) -> Vec<SubId> {
        std::mem::take(&mut self.ready).into_iter().collect()
    }

    /// Queue a change for every subscriber whose filter matches the row before or after it. Only the
    /// subscribers of the zones involved are visited (design log D145).
    fn notify(&mut self, change: Change) {
        let (row, old) = change.rows();
        let mut candidates: BTreeSet<SubId> = self.unzoned.clone();
        for r in std::iter::once(row).chain(old) {
            if let Some(set) = self.by_zone.get(&r.zone) {
                candidates.extend(set);
            }
            for z in &r.subscribed {
                if let Some(set) = self.by_listening.get(z) {
                    candidates.extend(set);
                }
            }
        }
        for id in candidates {
            let Some(s) = self.subs.get_mut(&id) else { continue };
            if s.filter.matches(row) || old.is_some_and(|o| s.filter.matches(o)) {
                if s.queue.len() >= SUB_QUEUE {
                    s.queue.pop_front();
                    s.missed += 1;
                }
                s.queue.push_back(change.clone());
                self.ready.insert(id);
            }
        }
    }

    pub fn take_notices(&mut self) -> Vec<Notice> {
        std::mem::take(&mut self.notices)
    }
}
