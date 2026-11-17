//! Where each incident last changed in the shared log, for the "changes since" read (design log D142).
//!
//! A client that was offline asks for the incidents that changed after the last log index it knows.
//! The node keeps, for each incident in its state machine, the index of the last applied command about
//! it. The replicated state machine is not changed: this index is derived from the log as each node
//! applies it, so a node that restarts rebuilds it while replaying. After a snapshot (installed, or
//! loaded at start), every incident in it counts as changed at the snapshot's index. That may report an
//! incident that did not change, never miss one that did.
//!
//! No I/O; the node calls it from `on_apply` and answers `ClientOp::ChangesSince` from it.

use std::collections::BTreeMap;

use crate::sm::StateMachine;
use crate::types::{Index, IncidentChange, IncidentOutcome, RequestId, ZoneId};

#[derive(Default)]
pub struct ChangeIndex {
    at: BTreeMap<RequestId, Index>,
    applied: Index,
}

impl ChangeIndex {
    pub fn from_snapshot(index: Index, sm: &StateMachine) -> Self {
        ChangeIndex { at: sm.incidents.keys().map(|id| (*id, index)).collect(), applied: index }
    }

    /// The command at `index` has been applied. `request` is the request it is about, if any; `gc` is
    /// true for a `Gc`, after which incidents the state machine dropped are dropped here too.
    pub fn on_apply(&mut self, index: Index, request: Option<RequestId>, gc: bool, sm: &StateMachine) {
        self.applied = self.applied.max(index);
        if let Some(id) = request {
            if sm.incidents.contains_key(&id) {
                self.at.insert(id, index);
            }
        }
        if gc {
            self.at.retain(|id, _| sm.incidents.contains_key(id));
        }
    }

    pub fn applied(&self) -> Index {
        self.applied
    }

    /// The incidents in `zones` (all if empty) that changed after `since`, oldest change first, and
    /// where to continue. About `limit` at most: incidents changed at the same index are never split
    /// between two answers, so that continuing from `upto` loses none.
    pub fn since(&self, since: Index, zones: &[ZoneId], limit: usize, sm: &StateMachine) -> (Vec<IncidentChange>, Index, bool) {
        let mut hits: Vec<(Index, RequestId)> = self
            .at
            .iter()
            .filter(|(_, at)| **at > since)
            .filter(|(id, _)| zones.is_empty() || sm.incidents.get(id).is_some_and(|i| zones.contains(&i.spec.zone)))
            .map(|(id, at)| (*at, *id))
            .collect();
        hits.sort();
        let mut more = false;
        if hits.len() > limit.max(1) {
            let cut_at = hits[limit.max(1) - 1].0;
            let keep = hits.iter().take_while(|(at, _)| *at <= cut_at).count();
            more = keep < hits.len();
            hits.truncate(keep);
        }
        let upto = if more { hits.last().map_or(since, |h| h.0) } else { self.applied.max(since) };
        let changes = hits
            .into_iter()
            .filter_map(|(at, id)| {
                let incident = sm.incidents.get(&id)?.clone();
                let outcome = sm.requests.get(&id).and_then(|r| r.done.as_ref().map(|d| IncidentOutcome { worker: r.worker, attempt: r.attempt, plan: d.plan.clone() }));
                Some(IncidentChange { incident, changed_at: at, outcome })
            })
            .collect();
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
        sm.apply(index, &cmd(10_000 + index, kind));
        ix.on_apply(index, request, gc, sm);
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
