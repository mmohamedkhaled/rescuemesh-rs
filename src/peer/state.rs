//! The peer's incident view (Phase 2, design log D151): a client's own copy of the incidents it knows,
//! merged from three sources, with no I/O and no clock (time is an argument):
//!
//! - **the cloud:** the plan answered to this client's request, and `changes_since` answers;
//! - **its peers:** summaries (`Body::Summary`) and acknowledgements (`Body::IncidentAck`);
//! - **held updates:** what was kept for it while it was offline and delivered on its return.
//!
//! Every update is an `IncidentChange`, the type `changes_since` returns. Its `changed_at` is the
//! incident's version: the index of the last log command that changed it (design log D145), so a higher
//! one is newer and an equal one is the same content. 0 means the cloud has not confirmed it (yet): a
//! peer's own report made offline, or a plan the client got straight from a server before the log
//! recorded it (D90). Those are *speculative*.
//!
//! The rules:
//!
//! 1. **A higher version wins; an equal one is a duplicate.** The view keeps the newest confirmed
//!    version of each incident.
//! 2. **Speculative entries are labelled** until the cloud confirms them. A speculative plan is shown
//!    over a confirmed version that has no plan (the log records `Started` before `Taken`), and gives
//!    way as soon as a confirmed version carries a plan.
//! 3. **A plan the cloud refused is never shown** (`refuse`, from the client's `TakeRefused`, design log
//!    D150), not even when a peer repeats it later.
//! 4. **Acknowledgements** are kept per peer, the highest version each acknowledged, also when they
//!    arrive before the incident.
//! 5. **Expired incidents are dropped** (`created_ms + ttl_ms` passed): `expire` removes them, and an
//!    update for one that has expired is not taken in. The cloud collects them the same way, without
//!    saying so (`docs/directory-design.md`, section 9).
//!
//! **Order does not matter.** The state of an entry is a set of candidates combined by union and
//! maximum (the newest confirmed version, the speculative plans by `(attempt, worker)`, the refused
//! plans, the acknowledgements), and what is shown is a function of that state. So the same updates in
//! any order, from any source, any number of times, give the same view (`digest`). The randomized test
//! `the_view_is_the_same_whatever_the_order_and_source` checks this over 1,000 seeds.
//!
//! **Limits.** A speculative plan that was given up, which this peer heard of only from another peer
//! (it never got the `TakeRefused`), is shown until the cloud confirms another plan or the incident
//! expires: an outcome-less confirmed version does not say which plan was given up. Acknowledgements
//! and refusals for incidents the view does not hold are kept for at most `MAX_ORPHANS` incidents.

use std::collections::{BTreeMap, BTreeSet};

use super::msg::{Body, IncidentAck, PeerId};
use crate::types::{Incident, IncidentChange, IncidentOutcome, IncidentStatus, Index, NodeId, RequestId};
use crate::util::fnv64;

/// Incidents not (yet) in the view for which acknowledgements or refusals are kept.
pub const MAX_ORPHANS: usize = 10_000;

/// Where an update came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Source {
    /// The cloud: the plan answered to this client's own request, or a `changes_since` answer.
    Cloud,
    /// A summary from another peer.
    Peer(PeerId),
    /// An update held for this peer while it was offline (student 3's pending store).
    Held,
    /// This peer's own report or action, made before the cloud has it (offline, student 3).
    Local,
}

/// What an update did to the view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    /// The first word of this incident.
    New,
    /// It changed what the view shows.
    Newer,
    /// Already known: the same version, or a speculative update already held.
    Duplicate,
    /// Older than what the view shows: changes nothing.
    Older,
    /// Its time to live had passed: not taken in.
    Expired,
    /// A plan the cloud refused: ignored.
    Refused,
}

impl Applied {
    /// News worth passing on (dissemination forwards only these).
    pub fn is_news(self) -> bool {
        matches!(self, Applied::New | Applied::Newer)
    }
}

/// What the view shows for one incident.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncidentState {
    pub incident: Incident,
    /// The newest version the cloud confirmed; 0 if none.
    pub version: Index,
    /// The plan taken for it, confirmed or speculative.
    pub outcome: Option<IncidentOutcome>,
    /// Something shown is not confirmed: the whole entry (no confirmed version), or its plan.
    pub speculative: bool,
    /// The peers that acknowledged it, with the highest version each acknowledged.
    pub acks: BTreeMap<PeerId, Index>,
}

/// Counts, for the workload's measurements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewStats {
    pub new: u64,
    pub newer: u64,
    pub duplicate: u64,
    pub older: u64,
    pub expired: u64,
    pub refused: u64,
    /// Updates by source: cloud, peers, held, local.
    pub from_cloud: u64,
    pub from_peers: u64,
    pub from_held: u64,
    pub from_local: u64,
    pub acks: u64,
    /// Two different contents with one confirmed version, or two plans with one `(attempt, worker)`:
    /// should stay 0. The larger by a fixed order is kept, so the view still converges.
    pub conflicts: u64,
    /// Incidents dropped by `expire`.
    pub dropped: u64,
    /// Orphan acknowledgements and refusals not kept (over `MAX_ORPHANS`).
    pub orphans_dropped: u64,
}

/// What is known of an incident the view does not hold yet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Orphan {
    acks: BTreeMap<PeerId, Index>,
    refused: BTreeSet<(u32, NodeId)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    /// The newest confirmed version (`changed_at` > 0).
    confirmed: Option<IncidentChange>,
    /// The incident as known without the cloud (`changed_at` = 0).
    report: Option<Incident>,
    /// Speculative plans, by `(attempt, worker)`.
    plans: BTreeMap<(u32, NodeId), IncidentOutcome>,
    refused: BTreeSet<(u32, NodeId)>,
    acks: BTreeMap<PeerId, Index>,
    /// Every source that contributed (a set, so that it does not depend on order).
    sources: BTreeSet<Source>,
    expires_ms: u64,
}

fn rank<T: serde::Serialize>(x: &T) -> u64 {
    fnv64(&bincode::serialize(x).expect("serializes"))
}

fn status_rank(s: IncidentStatus) -> u8 {
    match s {
        IncidentStatus::Open => 0,
        IncidentStatus::Planned => 1,
        IncidentStatus::Reconciling => 2,
    }
}

fn expires(incident: &Incident) -> u64 {
    incident.spec.created_ms.saturating_add(incident.spec.ttl_ms)
}

impl Entry {
    fn new(incident: &Incident) -> Self {
        Entry { confirmed: None, report: None, plans: BTreeMap::new(), refused: BTreeSet::new(), acks: BTreeMap::new(), sources: BTreeSet::new(), expires_ms: expires(incident) }
    }

    /// The speculative plan shown when no confirmed version carries one: the newest attempt not refused.
    fn best_plan(&self) -> Option<&IncidentOutcome> {
        self.plans.iter().rev().find(|(k, _)| !self.refused.contains(k)).map(|(_, o)| o)
    }

    fn shown(&self) -> IncidentState {
        let base = self.confirmed.as_ref().map(|c| &c.incident).or(self.report.as_ref()).expect("an entry holds an incident");
        let mut incident = base.clone();
        let version = self.confirmed.as_ref().map_or(0, |c| c.changed_at);
        let confirmed_plan = self.confirmed.as_ref().and_then(|c| c.outcome.clone());
        let (outcome, speculative) = match confirmed_plan {
            Some(o) => (Some(o), false),
            None => {
                let spec = self.best_plan().cloned();
                let speculative = self.confirmed.is_none() || spec.is_some();
                (spec, speculative)
            }
        };
        if outcome.is_some() && incident.status == IncidentStatus::Open {
            incident.status = IncidentStatus::Planned;
        }
        // Nothing confirmed and no plan shown (the only plan was refused): not planned, whatever a copy
        // of the report said.
        if outcome.is_none() && self.confirmed.is_none() && incident.status == IncidentStatus::Planned {
            incident.status = IncidentStatus::Open;
        }
        IncidentState { incident, version, outcome, speculative, acks: self.acks.clone() }
    }

    /// Take in one change; returns whether two contents disagreed (a conflict).
    fn merge(&mut self, change: &IncidentChange) -> bool {
        let mut conflict = false;
        if change.changed_at > 0 {
            match &self.confirmed {
                None => self.confirmed = Some(change.clone()),
                Some(c) if change.changed_at > c.changed_at => self.confirmed = Some(change.clone()),
                Some(c) if change.changed_at == c.changed_at && c != change => {
                    conflict = true;
                    if rank(change) > rank(c) {
                        self.confirmed = Some(change.clone());
                    }
                }
                Some(_) => {}
            }
        } else {
            match &self.report {
                None => self.report = Some(change.incident.clone()),
                Some(r) if r != &change.incident => {
                    let key = |i: &Incident| (status_rank(i.status), rank(i));
                    if key(&change.incident) > key(r) {
                        self.report = Some(change.incident.clone());
                    }
                }
                Some(_) => {}
            }
            if let Some(o) = &change.outcome {
                let k = (o.attempt, o.worker);
                match self.plans.get(&k) {
                    None => {
                        self.plans.insert(k, o.clone());
                    }
                    Some(have) if have != o => {
                        conflict = true;
                        if rank(o) > rank(have) {
                            self.plans.insert(k, o.clone());
                        }
                    }
                    Some(_) => {}
                }
            }
        }
        conflict
    }

    fn take_orphan(&mut self, o: Orphan) {
        for (by, v) in o.acks {
            let e = self.acks.entry(by).or_insert(v);
            *e = (*e).max(v);
        }
        self.refused.extend(o.refused);
    }
}

/// A peer's view of the incidents it knows.
#[derive(Clone, Debug, Default)]
pub struct IncidentView {
    entries: BTreeMap<RequestId, Entry>,
    orphans: BTreeMap<RequestId, Orphan>,
    stats: ViewStats,
}

impl IncidentView {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take in one update from `source` at `now_ms`. Students 2 and 3 hand every incident update they
    /// receive to this; dissemination forwards those that are news (`Applied::is_news`).
    pub fn apply(&mut self, change: &IncidentChange, source: Source, now_ms: u64) -> Applied {
        match source {
            Source::Cloud => self.stats.from_cloud += 1,
            Source::Peer(_) => self.stats.from_peers += 1,
            Source::Held => self.stats.from_held += 1,
            Source::Local => self.stats.from_local += 1,
        }
        let result = self.take_in(change, source, now_ms);
        match result {
            Applied::New => self.stats.new += 1,
            Applied::Newer => self.stats.newer += 1,
            Applied::Duplicate => self.stats.duplicate += 1,
            Applied::Older => self.stats.older += 1,
            Applied::Expired => self.stats.expired += 1,
            Applied::Refused => self.stats.refused += 1,
        }
        result
    }

    fn take_in(&mut self, change: &IncidentChange, source: Source, now_ms: u64) -> Applied {
        let id = change.incident.id;
        if expires(&change.incident) <= now_ms {
            return Applied::Expired;
        }
        let plan_key = change.outcome.as_ref().map(|o| (o.attempt, o.worker));
        let refused =
            |e: Option<&Entry>, orphan: Option<&Orphan>| plan_key.is_some_and(|k| e.is_some_and(|e| e.refused.contains(&k)) || orphan.is_some_and(|o| o.refused.contains(&k)));
        if change.changed_at == 0 && refused(self.entries.get(&id), self.orphans.get(&id)) {
            return Applied::Refused;
        }
        let before = self.entries.get(&id).map(|e| e.shown());
        let entry = self.entries.entry(id).or_insert_with(|| Entry::new(&change.incident));
        if before.is_none() {
            if let Some(o) = self.orphans.remove(&id) {
                entry.take_orphan(o);
            }
        }
        if entry.merge(change) {
            self.stats.conflicts += 1;
        }
        entry.sources.insert(source);
        let after = entry.shown();
        match before {
            None => Applied::New,
            Some(b) if b != after => Applied::Newer,
            Some(b) if change.changed_at < b.version => Applied::Older,
            Some(_) => Applied::Duplicate,
        }
    }

    /// A peer acknowledged an incident. Returns whether that peer's acknowledgement is newer than what
    /// the view held. Kept also before the incident arrives.
    pub fn ack(&mut self, ack: &IncidentAck) -> bool {
        self.stats.acks += 1;
        let acks = match self.entries.get_mut(&ack.incident) {
            Some(e) => &mut e.acks,
            None => match self.orphan(ack.incident) {
                Some(o) => &mut o.acks,
                None => return false,
            },
        };
        match acks.get(&ack.by) {
            Some(v) if *v >= ack.version => false,
            _ => {
                acks.insert(ack.by, ack.version);
                true
            }
        }
    }

    /// The cloud refused the plan `(worker, attempt)` of `incident` (the client's `TakeRefused`,
    /// design log D150): it is not shown again, whoever repeats it.
    pub fn refuse(&mut self, incident: RequestId, worker: NodeId, attempt: u32) {
        match self.entries.get_mut(&incident) {
            Some(e) => {
                e.refused.insert((attempt, worker));
            }
            None => {
                if let Some(o) = self.orphan(incident) {
                    o.refused.insert((attempt, worker));
                }
            }
        }
    }

    fn orphan(&mut self, id: RequestId) -> Option<&mut Orphan> {
        if !self.orphans.contains_key(&id) && self.orphans.len() >= MAX_ORPHANS {
            self.stats.orphans_dropped += 1;
            return None;
        }
        Some(self.orphans.entry(id).or_default())
    }

    /// A message from a peer: a summary or an acknowledgement. `None` for a body that is not about an
    /// incident (the other roles' variants).
    pub fn apply_body(&mut self, from: PeerId, body: &Body, now_ms: u64) -> Option<Applied> {
        match body {
            Body::ResourceOffer(_) => None,
            Body::Summary(change) => Some(self.apply(change, Source::Peer(from), now_ms)),
            // A summary on its way through the zone (student 2): taken in like a summary.
            Body::Disseminate(d) => Some(self.apply(&d.summary, Source::Peer(from), now_ms)),
            Body::IncidentAck(ack) => {
                let news = self.ack(ack);
                Some(if news { Applied::Newer } else { Applied::Duplicate })
            }
        }
    }

    /// Drop every incident whose time to live has passed; returns their IDs.
    pub fn expire(&mut self, now_ms: u64) -> Vec<RequestId> {
        let gone: Vec<RequestId> = self.entries.iter().filter(|(_, e)| e.expires_ms <= now_ms).map(|(id, _)| *id).collect();
        for id in &gone {
            self.entries.remove(id);
        }
        self.stats.dropped += gone.len() as u64;
        gone
    }

    pub fn get(&self, id: RequestId) -> Option<IncidentState> {
        self.entries.get(&id).map(|e| e.shown())
    }

    /// Every incident the view shows, by ID.
    pub fn states(&self) -> BTreeMap<RequestId, IncidentState> {
        self.entries.iter().map(|(id, e)| (*id, e.shown())).collect()
    }

    pub fn ids(&self) -> impl Iterator<Item = &RequestId> {
        self.entries.keys()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Incidents with something speculative shown.
    pub fn speculative(&self) -> usize {
        self.entries.values().filter(|e| e.shown().speculative).count()
    }

    /// The sources that contributed to an incident.
    pub fn sources(&self, id: RequestId) -> BTreeSet<Source> {
        self.entries.get(&id).map(|e| e.sources.clone()).unwrap_or_default()
    }

    /// The version to put in an acknowledgement of `id`: the newest confirmed one, 0 if none.
    pub fn version(&self, id: RequestId) -> Index {
        self.entries.get(&id).and_then(|e| e.confirmed.as_ref()).map_or(0, |c| c.changed_at)
    }

    /// What to tell a peer about `id`: the newest confirmed version, and the speculative plan shown over
    /// it, if any, as a version-0 change of its own (it must not look confirmed).
    pub fn summaries(&self, id: RequestId) -> Vec<IncidentChange> {
        let Some(e) = self.entries.get(&id) else { return Vec::new() };
        let mut out = Vec::new();
        if let Some(c) = &e.confirmed {
            out.push(c.clone());
        }
        let confirmed_plan = e.confirmed.as_ref().is_some_and(|c| c.outcome.is_some());
        if !confirmed_plan {
            let incident = e.report.clone().or_else(|| e.confirmed.as_ref().map(|c| c.incident.clone())).expect("an entry holds an incident");
            let outcome = e.best_plan().cloned();
            if outcome.is_some() || e.confirmed.is_none() {
                out.push(IncidentChange { incident, changed_at: 0, outcome });
            }
        }
        out
    }

    /// A fingerprint of what the view shows, to compare the views of two peers.
    pub fn digest(&self) -> u64 {
        let shown: Vec<(RequestId, IncidentState)> = self.entries.iter().map(|(id, e)| (*id, e.shown())).collect();
        let key: Vec<(RequestId, &Incident, Index, &Option<IncidentOutcome>, bool, &BTreeMap<PeerId, Index>)> =
            shown.iter().map(|(id, s)| (*id, &s.incident, s.version, &s.outcome, s.speculative, &s.acks)).collect();
        rank(&key)
    }

    pub fn stats(&self) -> ViewStats {
        self.stats
    }
}

/// Student 3's hand-off (`offline::IncidentSink`, D124): an offline client's returning updates go
/// into its view. A summary from the cloud's `changes_since` has `from` 0; one held for it by a peer
/// has that peer's ID and is taken in as `Source::Held`; an acknowledgement becomes the peer's
/// acknowledgement. Returns whether it was news (what the stub `AllNew` always said).
impl super::offline::IncidentSink for IncidentView {
    fn apply(&mut self, update: &super::offline::PeerUpdate) -> bool {
        use super::offline::UpdateKind;
        match update.kind {
            UpdateKind::Summary => {
                let change = IncidentChange { incident: update.incident.clone(), changed_at: update.version, outcome: update.outcome.clone() };
                let source = if update.from == 0 { Source::Cloud } else { Source::Held };
                IncidentView::apply(self, &change, source, crate::util::now_ms()).is_news()
            }
            UpdateKind::Ack { by } => self.ack(&IncidentAck { incident: update.incident.id, by, version: update.version }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Category, IncidentSpec, Plan};
    use crate::util::SplitMix64;

    const NOW: u64 = 100_000;

    fn incident(seq: u64, ttl_ms: u64) -> Incident {
        let spec = IncidentSpec { reporter: 7, category: Category::Flooding, zone: 3, severity: 2, created_ms: 50_000, ttl_ms };
        Incident { id: RequestId { client: 7, seq }, spec, status: IncidentStatus::Open }
    }

    fn plan(attempt: u32, worker: NodeId, priority: u32) -> IncidentOutcome {
        IncidentOutcome { worker, attempt, plan: Plan { priority, ..Plan::default() } }
    }

    fn change(seq: u64, version: Index, outcome: Option<IncidentOutcome>) -> IncidentChange {
        let mut inc = incident(seq, 600_000);
        if outcome.is_some() {
            inc.status = IncidentStatus::Planned;
        }
        IncidentChange { incident: inc, changed_at: version, outcome }
    }

    fn id(seq: u64) -> RequestId {
        RequestId { client: 7, seq }
    }

    #[test]
    fn a_higher_version_wins_and_an_equal_one_is_a_duplicate() {
        let mut v = IncidentView::new();
        assert_eq!(v.apply(&change(1, 5, None), Source::Cloud, NOW), Applied::New);
        assert_eq!(v.apply(&change(1, 9, Some(plan(1, 2, 0))), Source::Peer(4), NOW), Applied::Newer);
        assert_eq!(v.apply(&change(1, 9, Some(plan(1, 2, 0))), Source::Held, NOW), Applied::Duplicate);
        assert_eq!(v.apply(&change(1, 5, None), Source::Cloud, NOW), Applied::Older);
        let s = v.get(id(1)).unwrap();
        assert_eq!((s.version, s.outcome.map(|o| o.worker), s.speculative), (9, Some(2), false));
        assert_eq!(s.incident.status, IncidentStatus::Planned);
        assert_eq!(v.stats().conflicts, 0);
    }

    #[test]
    fn a_speculative_report_is_labelled_until_the_cloud_confirms_it() {
        let mut v = IncidentView::new();
        assert_eq!(v.apply(&change(1, 0, None), Source::Local, NOW), Applied::New);
        assert!(v.get(id(1)).unwrap().speculative && v.speculative() == 1);
        assert_eq!(v.apply(&change(1, 4, None), Source::Cloud, NOW), Applied::Newer);
        let s = v.get(id(1)).unwrap();
        assert!(!s.speculative && s.version == 4);
        assert_eq!(v.apply(&change(1, 0, None), Source::Peer(3), NOW), Applied::Older, "a speculative copy is older than a confirmed one");
    }

    /// The log records `Started` (no plan) before `Taken`: the plan the client got straight from its
    /// worker is shown over the confirmed, plan-less version, marked speculative, until a confirmed
    /// version carries a plan; then the confirmed plan is shown, whatever was speculated.
    #[test]
    fn a_speculative_plan_shows_over_a_planless_version_until_a_plan_is_confirmed() {
        let mut v = IncidentView::new();
        v.apply(&change(1, 0, Some(plan(1, 3, 1))), Source::Cloud, NOW);
        v.apply(&change(1, 6, None), Source::Cloud, NOW);
        let s = v.get(id(1)).unwrap();
        assert_eq!((s.version, s.outcome.as_ref().map(|o| o.worker), s.speculative), (6, Some(3), true));
        assert_eq!(v.summaries(id(1)).len(), 2, "the confirmed version and the speculative plan, apart");
        assert!(v.summaries(id(1))[1].changed_at == 0);
        assert_eq!(v.apply(&change(1, 8, Some(plan(2, 1, 5))), Source::Cloud, NOW), Applied::Newer);
        let s = v.get(id(1)).unwrap();
        assert_eq!((s.outcome.as_ref().map(|o| (o.attempt, o.worker)), s.speculative), (Some((2, 1)), false));
        assert_eq!(v.summaries(id(1)).len(), 1);
    }

    #[test]
    fn a_refused_plan_is_never_shown_even_when_a_peer_repeats_it() {
        let mut v = IncidentView::new();
        v.apply(&change(1, 0, Some(plan(1, 3, 1))), Source::Cloud, NOW);
        v.refuse(id(1), 3, 1);
        let s = v.get(id(1)).unwrap();
        assert!(s.outcome.is_none() && s.speculative);
        assert_eq!(v.apply(&change(1, 0, Some(plan(1, 3, 1))), Source::Peer(5), NOW), Applied::Refused);
        // A refusal that comes first is kept for the incident.
        v.refuse(id(2), 1, 1);
        assert_eq!(v.apply(&change(2, 0, Some(plan(1, 1, 0))), Source::Peer(5), NOW), Applied::Refused);
        // The retry's plan, a later attempt, is shown.
        assert_eq!(v.apply(&change(1, 0, Some(plan(2, 2, 0))), Source::Cloud, NOW), Applied::Newer);
        assert_eq!(v.get(id(1)).unwrap().outcome.map(|o| o.attempt), Some(2));
    }

    #[test]
    fn acknowledgements_are_kept_per_peer_also_before_the_incident() {
        let mut v = IncidentView::new();
        assert!(v.ack(&IncidentAck { incident: id(1), by: 4, version: 3 }));
        assert!(!v.ack(&IncidentAck { incident: id(1), by: 4, version: 2 }), "an older one adds nothing");
        v.apply(&change(1, 3, None), Source::Cloud, NOW);
        assert!(v.ack(&IncidentAck { incident: id(1), by: 5, version: 3 }));
        let acks = v.get(id(1)).unwrap().acks;
        assert_eq!(acks, BTreeMap::from([(4, 3), (5, 3)]));
        assert_eq!(v.apply_body(6, &Body::IncidentAck(IncidentAck { incident: id(1), by: 6, version: 3 }), NOW), Some(Applied::Newer));
    }

    #[test]
    fn expired_incidents_are_dropped_and_not_taken_back() {
        let mut v = IncidentView::new();
        let short = IncidentChange { incident: incident(1, 10_000), changed_at: 2, outcome: None };
        assert_eq!(v.apply(&short, Source::Cloud, 55_000), Applied::New);
        assert_eq!(v.expire(59_999), Vec::<RequestId>::new());
        assert_eq!(v.expire(60_000), vec![id(1)]);
        assert_eq!(v.apply(&short, Source::Held, 60_500), Applied::Expired, "a held copy does not bring it back");
        assert!(v.is_empty());
    }

    /// A `Gc` that collects a plan's record shows as a newer version with no plan (design log D145); the
    /// plan given up by presumed abort (D150) does too.
    #[test]
    fn a_newer_version_without_a_plan_replaces_a_confirmed_plan() {
        let mut v = IncidentView::new();
        v.apply(&change(1, 7, Some(plan(1, 2, 0))), Source::Cloud, NOW);
        assert_eq!(v.apply(&change(1, 12, None), Source::Cloud, NOW), Applied::Newer);
        let s = v.get(id(1)).unwrap();
        assert!(s.outcome.is_none() && !s.speculative && s.version == 12);
    }

    #[test]
    fn a_disagreement_at_one_version_is_counted_and_still_converges() {
        let (mut a, mut b) = (IncidentView::new(), IncidentView::new());
        let (x, y) = (change(1, 4, Some(plan(1, 2, 0))), change(1, 4, Some(plan(1, 3, 0))));
        a.apply(&x, Source::Cloud, NOW);
        a.apply(&y, Source::Cloud, NOW);
        b.apply(&y, Source::Cloud, NOW);
        b.apply(&x, Source::Cloud, NOW);
        assert_eq!(a.digest(), b.digest());
        assert_eq!((a.stats().conflicts, b.stats().conflicts), (1, 1));
    }

    /// Two speculative reports of one incident that disagree (a copy changed on the way, or a bug) end in
    /// the same view in either order; and an unconfirmed incident whose only plan was refused is open.
    #[test]
    fn speculative_reports_that_disagree_still_converge() {
        let a = change(1, 0, None);
        let mut b = change(1, 0, Some(plan(1, 2, 0)));
        b.incident.spec.severity = 5;
        let (mut x, mut y) = (IncidentView::new(), IncidentView::new());
        x.apply(&a, Source::Local, NOW);
        x.apply(&b, Source::Peer(4), NOW);
        y.apply(&b, Source::Peer(4), NOW);
        y.apply(&a, Source::Local, NOW);
        assert_eq!(x.states(), y.states());
        x.refuse(id(1), 2, 1);
        let s = x.get(id(1)).unwrap();
        assert!(s.outcome.is_none() && s.incident.status == IncidentStatus::Open);
    }

    /// The offline client's reconnection (student 3) hands its updates to the view through
    /// `IncidentSink`: the cloud's and the held ones are told apart, copies are not news, and a held
    /// speculative plan shows over the cloud's planless version.
    #[test]
    fn an_offline_clients_returning_updates_go_into_the_view() {
        use crate::peer::offline::{IncidentSink, PeerUpdate};
        let mut v = IncidentView::new();
        let ttl_far = |mut c: IncidentChange| {
            c.incident.spec.created_ms = crate::util::now_ms();
            c
        };
        let cloud = PeerUpdate::from_change(&ttl_far(change(1, 5, None)));
        assert!(IncidentSink::apply(&mut v, &cloud), "first word of the incident");
        assert!(!IncidentSink::apply(&mut v, &cloud), "the same change again");
        let mut held = PeerUpdate::from_change(&ttl_far(change(1, 0, Some(plan(1, 2, 0)))));
        held.from = 7;
        assert!(IncidentSink::apply(&mut v, &held), "a held speculative plan is news over a planless version");
        let s = v.get(id(1)).unwrap();
        assert!(s.speculative && s.outcome.is_some() && s.version == 5);
        assert_eq!(v.sources(id(1)), BTreeSet::from([Source::Cloud, Source::Held]));
        let ack = PeerUpdate::ack(s.incident.clone(), 5, 9);
        assert!(IncidentSink::apply(&mut v, &ack) && !IncidentSink::apply(&mut v, &ack));
        assert_eq!(v.get(id(1)).unwrap().acks, BTreeMap::from([(9, 5)]));
    }

    // ----- the randomized test: the same view whatever the order and source -----

    /// One delivery of the workload: an update from a source, an acknowledgement, or a refusal.
    #[derive(Clone, Debug)]
    enum Ev {
        Change(IncidentChange, Source),
        Ack(IncidentAck),
        Refuse(RequestId, NodeId, u32),
    }

    /// The history of a few incidents, as the cloud and the peers would tell it: the log's versions
    /// (`Started` with no plan, then a plan; or an abort and a retry's plan; or a `Gc`), speculative
    /// reports and plans, refusals of given-up plans, and acknowledgements. Returns the deliveries and,
    /// per incident, what the final view must show: the newest confirmed version, whether it expired,
    /// the refused plans, and the acknowledgements.
    #[allow(clippy::type_complexity)]
    fn history(rng: &mut SplitMix64) -> (Vec<Ev>, BTreeMap<RequestId, (Index, bool, BTreeSet<(u32, NodeId)>, BTreeMap<PeerId, Index>)>) {
        let mut evs = Vec::new();
        let mut want = BTreeMap::new();
        let mut index: Index = 0;
        for seq in 0..(2 + rng.below(5)) {
            let ttl = if rng.below(6) == 0 { 40_000 } else { 600_000 };
            let mut inc = incident(seq, ttl);
            inc.spec.severity = 1 + rng.below(5) as u8;
            let src = |rng: &mut SplitMix64| match rng.below(4) {
                0 => Source::Cloud,
                1 => Source::Peer(10 + rng.below(4)),
                2 => Source::Held,
                _ => Source::Local,
            };
            let mut top = 0;
            let mut refused = BTreeSet::new();
            // The report, speculative.
            evs.push(Ev::Change(IncidentChange { incident: inc.clone(), changed_at: 0, outcome: None }, Source::Local));
            // Confirmed versions, rising; a sixth of the incidents are never confirmed (reported offline).
            let mut attempt = 1;
            let confirmed = if rng.below(6) == 0 { 0 } else { 1 + rng.below(4) };
            for _ in 0..confirmed {
                index += 1 + rng.below(5);
                let worker = 1 + rng.below(3) as NodeId;
                let kind = rng.below(4);
                let outcome = match kind {
                    0 | 1 => None,
                    _ => Some(plan(attempt, worker, rng.below(3) as u32)),
                };
                if kind == 1 {
                    // A plan given up: the client got it straight away, then a refusal; the next attempt.
                    let given_up = plan(attempt, worker, 9);
                    let mut i = inc.clone();
                    i.status = IncidentStatus::Planned;
                    evs.push(Ev::Change(IncidentChange { incident: i, changed_at: 0, outcome: Some(given_up) }, src(rng)));
                    if rng.below(5) > 0 {
                        evs.push(Ev::Refuse(inc.id, worker, attempt));
                        refused.insert((attempt, worker));
                    }
                    attempt += 1;
                }
                let mut i = inc.clone();
                if outcome.is_some() {
                    i.status = IncidentStatus::Planned;
                }
                let c = IncidentChange { incident: i.clone(), changed_at: index, outcome: outcome.clone() };
                for _ in 0..(1 + rng.below(3)) {
                    evs.push(Ev::Change(c.clone(), src(rng)));
                }
                if let Some(o) = &outcome {
                    // The plan came straight from the server first, speculative. A server sends one plan
                    // per attempt, so the next plan (after a `Gc` and a new report) is a later attempt.
                    evs.push(Ev::Change(IncidentChange { incident: i, changed_at: 0, outcome: Some(o.clone()) }, Source::Cloud));
                    attempt += 1;
                }
                top = index;
            }
            let mut acks = BTreeMap::new();
            for _ in 0..rng.below(5) {
                let by = 20 + rng.below(3);
                let version = rng.below(top + 1);
                evs.push(Ev::Ack(IncidentAck { incident: inc.id, by, version }));
                let e = acks.entry(by).or_insert(version);
                *e = (*e).max(version);
            }
            want.insert(inc.id, (top, ttl < 50_000, refused, acks));
        }
        (evs, want)
    }

    fn play(evs: &[Ev], now: u64) -> IncidentView {
        let mut v = IncidentView::new();
        for e in evs {
            match e {
                Ev::Change(c, s) => {
                    v.apply(c, *s, now);
                }
                Ev::Ack(a) => {
                    v.ack(a);
                }
                Ev::Refuse(id, w, a) => v.refuse(*id, *w, *a),
            }
        }
        v.expire(now);
        v
    }

    /// Student 6's invariant: the incident view is the same whatever order its updates arrive in, and
    /// from whichever source, with copies; and it shows the newest confirmed version, never a refused
    /// plan, no expired incident, and every peer's highest acknowledgement.
    #[test]
    fn the_view_is_the_same_whatever_the_order_and_source() {
        for seed in 0..1_000 {
            let mut rng = SplitMix64::new(seed);
            let (evs, want) = history(&mut rng);
            let reference = play(&evs, NOW);
            for round in 0..4 {
                let mut shuffled = evs.clone();
                // Copies arrive more than once, from wherever they come.
                for _ in 0..rng.below(evs.len() as u64) {
                    let i = rng.below(evs.len() as u64) as usize;
                    shuffled.push(evs[i].clone());
                }
                for i in (1..shuffled.len()).rev() {
                    let j = rng.below(i as u64 + 1) as usize;
                    shuffled.swap(i, j);
                }
                // Expiry in the middle as well as at the end must not matter.
                let mut v = IncidentView::new();
                let half = shuffled.len() / 2;
                for (n, e) in shuffled.iter().enumerate() {
                    if n == half {
                        v.expire(NOW);
                    }
                    match e {
                        Ev::Change(c, s) => {
                            v.apply(c, *s, NOW);
                        }
                        Ev::Ack(a) => {
                            v.ack(a);
                        }
                        Ev::Refuse(id, w, a) => v.refuse(*id, *w, *a),
                    }
                }
                v.expire(NOW);
                assert_eq!(v.states(), reference.states(), "seed {seed} round {round}");
                assert_eq!(v.digest(), reference.digest(), "seed {seed} round {round}");
            }
            for (id, (top, expired, refused, acks)) in &want {
                let got = reference.get(*id);
                if *expired {
                    assert!(got.is_none(), "seed {seed}: {id} expired but is shown");
                    continue;
                }
                let s = got.unwrap_or_else(|| panic!("seed {seed}: {id} is missing"));
                assert_eq!(s.version, *top, "seed {seed}: {id} does not show its newest version");
                assert!(s.outcome.as_ref().map_or(true, |o| !refused.contains(&(o.attempt, o.worker))), "seed {seed}: {id} shows a refused plan");
                assert_eq!(&s.acks, acks, "seed {seed}: {id}'s acknowledgements");
                assert_eq!(reference.stats().conflicts, 0, "seed {seed}");
            }
        }
    }
}
