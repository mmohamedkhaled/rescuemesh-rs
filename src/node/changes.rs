//! Where each incident last changed in the shared log, for the "changes since" read (design log D142).
//!
//! A client that was offline asks for the incidents that changed after the last log index it knows.
//! The node keeps, for each incident in its state machine, the index of the last applied command that
//! changed it. The replicated state machine is not changed: this index is derived from the log as each
//! node applies it, so a node that restarts rebuilds it while replaying. After a snapshot (installed,
//! or loaded at start), every incident in it counts as changed at the snapshot's index. That may report
//! an incident that did not change, never miss one that did.
//!
//! What counts as a change (design log D145): a command about the incident's request that the state
//! machine accepted (`Outcome::Ok`; a duplicate or stale copy changes nothing), and a `Gc` that
//! collected the incident's plan record while the incident stays. A collected incident leaves the index.
//!
//! The index is kept in log order as well, so an answer costs the incidents it returns (and those it
//! skips for their zone), not every incident held.
//!
//! No I/O; the node calls it from `on_apply` and answers `ClientOp::ChangesSince` from it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::sm::StateMachine;
use crate::types::{Index, IncidentChange, IncidentOutcome, RequestId, ZoneId};

#[derive(Default)]
pub struct ChangeIndex {
    at: BTreeMap<RequestId, Index>,
    /// The same, ordered by index.
    order: BTreeSet<(Index, RequestId)>,
    /// Incidents whose answer carries a taken plan, so that a `Gc` collecting it is seen as a change.
    planned: BTreeSet<RequestId>,
    applied: Index,
}

fn has_plan(sm: &StateMachine, id: &RequestId) -> bool {
    sm.requests.get(id).is_some_and(|r| r.done.is_some())
}

impl ChangeIndex {
    pub fn from_snapshot(index: Index, sm: &StateMachine) -> Self {
        let mut ix = ChangeIndex { applied: index, ..ChangeIndex::default() };
        for id in sm.incidents.keys() {
            ix.set(*id, index);
            if has_plan(sm, id) {
                ix.planned.insert(*id);
            }
        }
        ix
    }

    fn set(&mut self, id: RequestId, index: Index) {
        if let Some(old) = self.at.insert(id, index) {
            self.order.remove(&(old, id));
        }
        self.order.insert((index, id));
    }

    fn remove(&mut self, id: &RequestId) {
        if let Some(old) = self.at.remove(id) {
            self.order.remove(&(old, *id));
        }
        self.planned.remove(id);
    }

    /// The command at `index` has been applied. `request` is the request it is about, if any, and
    /// `changed` whether the state machine accepted it (`Outcome::Ok`); `gc` is true for a `Gc`.
    pub fn on_apply(&mut self, index: Index, request: Option<RequestId>, changed: bool, gc: bool, sm: &StateMachine) {
        self.applied = self.applied.max(index);
        if let Some(id) = request.filter(|_| changed) {
            if sm.incidents.contains_key(&id) {
                self.set(id, index);
                if has_plan(sm, &id) {
                    self.planned.insert(id);
                }
            }
        }
        if gc {
            let collected: Vec<RequestId> = self.at.keys().filter(|id| !sm.incidents.contains_key(id)).copied().collect();
            for id in &collected {
                self.remove(id);
            }
            // A plan record collected while its incident stays: the answer about it changes.
            let unplanned: Vec<RequestId> = self.planned.iter().filter(|id| !has_plan(sm, id)).copied().collect();
            for id in unplanned {
                self.planned.remove(&id);
                self.set(id, index);
            }
        }
    }

    pub fn applied(&self) -> Index {
        self.applied
    }

    /// Incidents the index holds.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.at.len()
    }

    /// The incidents in `zones` (all if empty) that changed after `since`, oldest change first, and
    /// where to continue. At least `limit` if there are that many, and more only to finish the index
    /// reached: incidents changed at the same index are never split between two answers, so that
    /// continuing from `upto` loses none. (After a snapshot every incident has the same index, so one
    /// answer then holds them all.)
    pub fn since(&self, since: Index, zones: &[ZoneId], limit: usize, sm: &StateMachine) -> (Vec<IncidentChange>, Index, bool) {
        let limit = limit.max(1);
        let after = (Bound::Excluded((since, RequestId { client: u64::MAX, seq: u64::MAX })), Bound::Unbounded);
        let mut changes: Vec<IncidentChange> = Vec::new();
        let mut more = false;
        for &(at, id) in self.order.range(after) {
            let Some(incident) = sm.incidents.get(&id) else { continue };
            if !zones.is_empty() && !zones.contains(&incident.spec.zone) {
                continue;
            }
            if changes.len() >= limit && changes.last().is_some_and(|c| c.changed_at < at) {
                more = true;
                break;
            }
            let outcome = sm.requests.get(&id).and_then(|r| r.done.as_ref().map(|d| IncidentOutcome { worker: r.worker, attempt: r.attempt, plan: d.plan.clone() }));
            changes.push(IncidentChange { incident: incident.clone(), changed_at: at, outcome });
        }
        let upto = if more { changes.last().map_or(since, |c| c.changed_at) } else { self.applied.max(since) };
        (changes, upto, more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::*;

    fn cmd(ts_ms: u64, kind: CmdKind) -> Command {
        Command { origin: 1, seq: 0, ts_ms, kind }
    }

    fn spec(zone: ZoneId) -> IncidentSpec {
        IncidentSpec { reporter: 9, category: Category::Flooding, zone, severity: 2, created_ms: 100, ttl_ms: 1_000 }
    }

    fn rid(seq: u64) -> RequestId {
        RequestId { client: 5, seq }
    }

    /// Apply `kind` at `index` to both the state machine and the index, as `Node::on_apply` does.
    fn apply(sm: &mut StateMachine, ix: &mut ChangeIndex, index: Index, kind: CmdKind) {
        let request = match &kind {
            CmdKind::Started { request, .. } | CmdKind::Taken { request, .. } => Some(*request),
            _ => None,
        };
        let gc = matches!(kind, CmdKind::Gc { .. });
        // Past the incidents' TTL (created at 100 ms, 1 s to live), so that a `Gc` may drop them.
        let outcome = sm.apply(index, &cmd(10_000 + index, kind));
        ix.on_apply(index, request, outcome == Outcome::Ok, gc, sm);
    }

    fn started(seq: u64, zone: ZoneId) -> CmdKind {
        CmdKind::Started { request: rid(seq), attempt: 1, worker: 2, incident: spec(zone) }
    }

    fn taken(seq: u64) -> CmdKind {
        CmdKind::Taken { request: rid(seq), attempt: 1, worker: 2, plan: Plan { priority: 7, ..Plan::default() }, claimed: Vec::new() }
    }

    #[test]
    fn changes_since_an_index_are_reported_oldest_first_with_their_outcome() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        apply(&mut sm, &mut ix, 1, started(1, 3));
        apply(&mut sm, &mut ix, 2, started(2, 4));
        apply(&mut sm, &mut ix, 3, CmdKind::Noop);
        apply(&mut sm, &mut ix, 4, taken(1));
        let (all, upto, more) = ix.since(0, &[], 100, &sm);
        assert_eq!(all.iter().map(|c| (c.incident.id.seq, c.changed_at)).collect::<Vec<_>>(), vec![(2, 2), (1, 4)]);
        assert_eq!(all[1].outcome.as_ref().map(|o| (o.worker, o.plan.priority)), Some((2, 7)));
        assert!(all[0].outcome.is_none(), "no plan taken yet");
        assert_eq!((upto, more), (4, false));
        // From where that answer ended, nothing new; then a new change.
        assert!(ix.since(upto, &[], 100, &sm).0.is_empty());
        apply(&mut sm, &mut ix, 5, taken(2));
        let (next, upto, _) = ix.since(4, &[], 100, &sm);
        assert_eq!((next.len(), next[0].incident.id.seq, upto), (1, 2, 5));
    }

    #[test]
    fn only_the_asked_zones_come_back() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        apply(&mut sm, &mut ix, 1, started(1, 3));
        apply(&mut sm, &mut ix, 2, started(2, 4));
        let (got, _, _) = ix.since(0, &[4], 100, &sm);
        assert_eq!(got.iter().map(|c| c.incident.id.seq).collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn a_long_answer_is_cut_and_continues_without_losing_one() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        for i in 1..=10 {
            apply(&mut sm, &mut ix, i, started(i, 1));
        }
        let mut since = 0;
        let mut seen = Vec::new();
        loop {
            let (got, upto, more) = ix.since(since, &[], 3, &sm);
            assert!(got.len() <= 3);
            seen.extend(got.iter().map(|c| c.incident.id.seq));
            since = upto;
            if !more {
                break;
            }
        }
        assert_eq!(seen, (1..=10).collect::<Vec<_>>());
    }

    #[test]
    fn after_a_snapshot_every_incident_counts_as_changed_and_none_is_split() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        for i in 1..=5 {
            apply(&mut sm, &mut ix, i, started(i, 1));
        }
        let restored = StateMachine::restore(&sm.snapshot());
        let ix = ChangeIndex::from_snapshot(5, &restored);
        // A client that knew index 2 gets every incident (some did not change: allowed, none missed).
        let (got, upto, more) = ix.since(2, &[], 2, &restored);
        assert_eq!((got.len(), upto, more), (5, 5, false), "five incidents at one index are not split");
    }

    /// Review of 2026-11-17, problem 12: a `Gc` that collects a plan's record while its incident stays
    /// changes what an answer says about that incident, so it is a change at the `Gc`'s index.
    #[test]
    fn a_plan_collected_while_its_incident_stays_is_a_change() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        let long = IncidentSpec { ttl_ms: 1_000_000, ..spec(1) };
        apply(&mut sm, &mut ix, 1, CmdKind::Started { request: rid(1), attempt: 1, worker: 2, incident: long });
        apply(&mut sm, &mut ix, 2, taken(1));
        apply(&mut sm, &mut ix, 3, CmdKind::Gc { before_ms: u64::MAX });
        assert!(sm.incidents.contains_key(&rid(1)) && !sm.requests.contains_key(&rid(1)), "the plan is collected, the incident stays");
        let (got, upto, _) = ix.since(2, &[], 10, &sm);
        assert_eq!(got.iter().map(|c| (c.incident.id.seq, c.changed_at, c.outcome.is_some())).collect::<Vec<_>>(), vec![(1, 3, false)]);
        assert_eq!(upto, 3);
    }

    /// A copy of a record already applied (each server records `Started` and `Taken` in the background)
    /// changes nothing, so it does not move the incident's index (design log D145).
    #[test]
    fn a_duplicate_record_is_not_a_change() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        apply(&mut sm, &mut ix, 1, started(1, 1));
        apply(&mut sm, &mut ix, 2, started(1, 1));
        assert_eq!(ix.since(0, &[], 10, &sm).0[0].changed_at, 1, "a second Started from the same worker");
        apply(&mut sm, &mut ix, 3, taken(1));
        apply(&mut sm, &mut ix, 4, taken(1));
        let (got, upto, _) = ix.since(0, &[], 10, &sm);
        assert_eq!(got.iter().map(|c| c.changed_at).collect::<Vec<_>>(), vec![3]);
        assert_eq!(upto, 4);
        assert!(ix.since(3, &[], 10, &sm).0.is_empty());
    }

    /// `Gc` prunes the index: a collected incident costs nothing afterwards (an untested rule in the
    /// review of 2026-11-17; only the memory showed it).
    #[test]
    fn a_collected_incident_leaves_the_index() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        apply(&mut sm, &mut ix, 1, started(1, 1));
        apply(&mut sm, &mut ix, 2, taken(1));
        assert_eq!(ix.len(), 1);
        apply(&mut sm, &mut ix, 3, CmdKind::Gc { before_ms: u64::MAX });
        assert_eq!(ix.len(), 0);
    }

    #[test]
    fn collected_incidents_are_dropped() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        let mut ix = ChangeIndex::default();
        apply(&mut sm, &mut ix, 1, started(1, 1));
        apply(&mut sm, &mut ix, 2, taken(1));
        apply(&mut sm, &mut ix, 3, CmdKind::Gc { before_ms: u64::MAX });
        assert!(ix.since(0, &[], 10, &sm).0.is_empty());
        assert_eq!(ix.applied(), 3);
    }
}
