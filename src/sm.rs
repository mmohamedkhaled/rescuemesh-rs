//! The replicated state machine: incidents, resources, leases, request
//! assignments, and the shared configuration.
//!
//! Every replica applies the same committed commands in the same order, so the
//! rules here must be deterministic: no local clock, no randomness, no floats.
//! Time comes only from the timestamp carried by each command.
//!
//! Each command is conditional ("...IfUnassigned", "...IfCurrent",
//! "...IfVersion"), which makes a retried or duplicated command harmless.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::directory::msg::ResourceRef;
use crate::planner::{ResView, WorldView, ZONES};
use crate::select;
use crate::types::*;
use crate::util::fnv64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub plan: Plan,
    pub done_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestRecord {
    /// Incremented on every reassignment; only the current attempt may complete.
    pub attempt: u32,
    pub worker: NodeId,
    pub assigned_ms: u64,
    pub done: Option<Done>,
}

/// Directory mode, presumed abort (design log D150): the plans of a request that their workers gave up,
/// as `(attempt, worker)`, and when the first was accepted (for `Gc`). A plan is named by its worker as
/// well as its attempt, because two servers can plan one attempt (a late bid, D85).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Aborts {
    pub plans: BTreeSet<(u32, NodeId)>,
    pub at_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmStats {
    pub assigned: BTreeMap<NodeId, u64>,
    pub completed: BTreeMap<NodeId, u64>,
    pub reassignments: u64,
    pub conflicts: u64,
    pub stale_completions: u64,
    pub rejected: u64,
    pub leases_expired: u64,
    /// Contests opened and closed in the log, and task claims (design log D131-D134).
    pub contests_opened: u64,
    pub contests_closed: u64,
    pub task_claims: u64,
    pub task_conflicts: u64,
}

/// An open contest in the shared log (design log D133).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileRecord {
    pub id: ContestId,
    pub holder: Party,
    pub losers: BTreeSet<Party>,
    pub since_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StateMachine {
    pub nodes: Vec<NodeId>,
    pub config: SharedConfig,
    /// Peers that may take work. A node that went silent is removed until it has caught up.
    pub eligible: BTreeSet<NodeId>,
    /// The agreed fault that has not been cleared yet; at most one at a time.
    pub pending_fault: Option<(u64, NodeId)>,
    pub incidents: BTreeMap<RequestId, Incident>,
    pub resources: BTreeMap<ResourceId, Resource>,
    pub requests: BTreeMap<RequestId, RequestRecord>,
    /// Requests that are assigned but not yet completed.
    pub open: BTreeSet<RequestId>,
    /// Duplicate detection for resource offers: request -> (resource, time).
    pub offers: BTreeMap<RequestId, (ResourceId, u64)>,
    pub next_resource: ResourceId,
    pub zone_load: Vec<u16>,
    pub hazard: Vec<u16>,
    pub applied: Index,
    pub stats: SmStats,
    /// Items in `Reconciling`, and the highest contest closed on each item (design log D133).
    pub reconciling: BTreeMap<Contested, ReconcileRecord>,
    pub reconciled: BTreeMap<Contested, ContestId>,
    /// Who holds each response task, and the parties that lost a contest on one and withdrew, so that a
    /// late copy of their claim does not open it again (design log D134).
    pub tasks: BTreeMap<TaskRef, Party>,
    pub task_settled: BTreeSet<(TaskRef, Party)>,
    /// Plans given up by presumed abort (design log D150). Last, so that a snapshot written before it
    /// still restores (`restore`).
    pub aborted: BTreeMap<RequestId, Aborts>,
}

/// The counters as written before Phase 2 (without the contest and task counts of D131-D134).
#[derive(Serialize, Deserialize)]
struct SmStatsV1 {
    assigned: BTreeMap<NodeId, u64>,
    completed: BTreeMap<NodeId, u64>,
    reassignments: u64,
    conflicts: u64,
    stale_completions: u64,
    rejected: u64,
    leases_expired: u64,
}

/// The state machine as written before Phase 2's commands (the Reconciling state and task claims of
/// D131-D134, presumed abort of D150): a snapshot from an older build, the Phase 1 build on `main`
/// included, still restores. Bincode is not self-describing, so the older layout is tried when the
/// current one does not read. (A snapshot written by a build with the reconciliation tables but without
/// `aborted`, only ever on the `p2-claims` branch, does not.)
#[derive(Deserialize)]
struct StateMachineV1 {
    nodes: Vec<NodeId>,
    config: SharedConfig,
    eligible: BTreeSet<NodeId>,
    pending_fault: Option<(u64, NodeId)>,
    incidents: BTreeMap<RequestId, Incident>,
    resources: BTreeMap<ResourceId, Resource>,
    requests: BTreeMap<RequestId, RequestRecord>,
    open: BTreeSet<RequestId>,
    offers: BTreeMap<RequestId, (ResourceId, u64)>,
    next_resource: ResourceId,
    zone_load: Vec<u16>,
    hazard: Vec<u16>,
    applied: Index,
    stats: SmStatsV1,
}

impl From<StateMachineV1> for StateMachine {
    fn from(v: StateMachineV1) -> Self {
        let st = v.stats;
        StateMachine {
            nodes: v.nodes,
            config: v.config,
            eligible: v.eligible,
            pending_fault: v.pending_fault,
            incidents: v.incidents,
            resources: v.resources,
            requests: v.requests,
            open: v.open,
            offers: v.offers,
            next_resource: v.next_resource,
            zone_load: v.zone_load,
            hazard: v.hazard,
            applied: v.applied,
            stats: SmStats {
                assigned: st.assigned,
                completed: st.completed,
                reassignments: st.reassignments,
                conflicts: st.conflicts,
                stale_completions: st.stale_completions,
                rejected: st.rejected,
                leases_expired: st.leases_expired,
                ..SmStats::default()
            },
            reconciling: BTreeMap::new(),
            reconciled: BTreeMap::new(),
            tasks: BTreeMap::new(),
            task_settled: BTreeSet::new(),
            aborted: BTreeMap::new(),
        }
    }
}

/// The state machine as written by `p2-integration` with presumed abort (D150) and before the claim
/// commands merged: the older layout followed by `aborted`, without the contests and task claims.
type StateMachineV2 = (StateMachineV1, BTreeMap<RequestId, Aborts>);

fn is_hazard(c: Category) -> bool {
    matches!(c, Category::BlockedRoad | Category::Flooding)
}

impl StateMachine {
    pub fn new(nodes: &[NodeId]) -> Self {
        StateMachine {
            nodes: nodes.to_vec(),
            config: SharedConfig::default(),
            eligible: nodes.iter().copied().collect(),
            pending_fault: None,
            incidents: BTreeMap::new(),
            resources: BTreeMap::new(),
            requests: BTreeMap::new(),
            open: BTreeSet::new(),
            offers: BTreeMap::new(),
            next_resource: 1,
            zone_load: vec![0; ZONES as usize],
            hazard: vec![0; ZONES as usize],
            applied: 0,
            stats: SmStats::default(),
            reconciling: BTreeMap::new(),
            reconciled: BTreeMap::new(),
            tasks: BTreeMap::new(),
            task_settled: BTreeSet::new(),
            aborted: BTreeMap::new(),
        }
    }

    pub fn snapshot(&self) -> Vec<u8> {
        bincode::serialize(self).expect("state serializes")
    }

    pub fn restore(data: &[u8]) -> Self {
        match bincode::deserialize(data) {
            Ok(sm) => sm,
            Err(_) => match bincode::deserialize::<StateMachineV2>(data) {
                Ok((v1, aborted)) => StateMachine { aborted, ..v1.into() },
                Err(_) => bincode::deserialize::<StateMachineV1>(data).expect("snapshot deserializes").into(),
            },
        }
    }

    /// Whether `(attempt, worker)`'s plan for `request` was given up (presumed abort, design log D150).
    pub fn is_aborted(&self, request: RequestId, attempt: u32, worker: NodeId) -> bool {
        self.aborted.get(&request).is_some_and(|a| a.plans.contains(&(attempt, worker)))
    }

    /// The highest attempt of `request` whose plan was given up, if any.
    pub fn highest_aborted(&self, request: RequestId) -> Option<u32> {
        self.aborted.get(&request).and_then(|a| a.plans.iter().map(|(at, _)| *at).max())
    }

    /// A request is open while no plan of it is taken and its newest plan was not given up. After an
    /// accepted abort of its newest plan it waits, not open, for the client's retry (design log D150).
    fn reopen(&mut self, request: RequestId) {
        let live = self.requests.get(&request).is_some_and(|r| r.done.is_none() && !self.is_aborted(request, r.attempt, r.worker));
        if live {
            self.open.insert(request);
        } else {
            self.open.remove(&request);
        }
    }

    /// Fingerprint used to check that replicas hold identical state.
    pub fn hash(&self) -> u64 {
        fnv64(&self.snapshot())
    }

    pub fn is_eligible(&self, node: NodeId) -> bool {
        self.eligible.contains(&node)
    }

    // ----- applying commands -----

    pub fn apply(&mut self, index: Index, cmd: &Command) -> Outcome {
        self.applied = index;
        let ts = cmd.ts_ms;
        let outcome = match &cmd.kind {
            CmdKind::Noop => Outcome::Ok,
            CmdKind::Assign { request, incident, worker, selection } => self.assign(*request, incident, *worker, selection, ts),
            CmdKind::Reassign { request, old_attempt, worker, selection } => self.reassign(*request, *old_attempt, *worker, selection, ts),
            CmdKind::Complete { request, attempt, plan } => self.complete(*request, *attempt, plan, ts),
            CmdKind::CompleteClaimed { request, attempt, plan, claimed } => self.complete_claimed(*request, *attempt, plan, claimed, ts),
            CmdKind::ExpireLeases { items } => {
                for (id, version) in items {
                    if let Some(r) = self.resources.get_mut(id) {
                        // ExpireIfVersion: a lease that was renewed or replaced has a newer version.
                        if r.version == *version && r.lease.is_some() {
                            r.lease = None;
                            r.version += 1;
                            self.stats.leases_expired += 1;
                        }
                    }
                }
                Outcome::Ok
            }
            CmdKind::OfferResource { request, spec } => {
                if self.offers.contains_key(request) {
                    Outcome::Duplicate
                } else {
                    let id = self.next_resource;
                    self.next_resource += 1;
                    self.resources.insert(id, Resource { id, spec: spec.clone(), version: 1, lease: None, expires_ms: ts.saturating_add(spec.ttl_ms) });
                    self.offers.insert(*request, (id, ts));
                    Outcome::Ok
                }
            }
            CmdKind::MarkIneligible { node } => {
                if self.eligible.remove(node) {
                    Outcome::Ok
                } else {
                    Outcome::Duplicate
                }
            }
            CmdKind::MarkEligible { node } => {
                if matches!(self.pending_fault, Some((_, v)) if v == *node) {
                    self.pending_fault = None;
                }
                if self.nodes.contains(node) && self.eligible.insert(*node) {
                    Outcome::Ok
                } else {
                    Outcome::Duplicate
                }
            }
            CmdKind::FaultInject { fault_id, victim, .. } => {
                // One injected failure at a time, and only when every peer is healthy.
                if self.pending_fault.is_some() || self.eligible.len() != self.nodes.len() || !self.nodes.contains(victim) {
                    Outcome::Rejected
                } else {
                    self.pending_fault = Some((*fault_id, *victim));
                    Outcome::Ok
                }
            }
            CmdKind::SetConfig(c) => {
                if c.validate().is_err() {
                    // A configuration no peer could work under must never take effect.
                    Outcome::Rejected
                } else if c.version > self.config.version {
                    self.config = c.clone();
                    Outcome::Ok
                } else {
                    Outcome::Duplicate
                }
            }
            CmdKind::Gc { before_ms } => {
                self.gc(*before_ms, ts);
                Outcome::Ok
            }
            CmdKind::Started { request, attempt, worker, incident } => self.started(*request, *attempt, *worker, incident, ts),
            CmdKind::Taken { request, attempt, worker, plan, .. } => self.taken(*request, *attempt, *worker, plan, ts),
            CmdKind::MarkReconciling { item, id, holder, losers, .. } => self.mark_reconciling(*item, *id, *holder, losers, ts),
            CmdKind::ResolveReconciling { item, id, .. } => self.resolve_reconciling(*item, *id),
            CmdKind::ClaimTask { task, party, acted } => self.claim_task(*task, *party, *acted, ts),
            CmdKind::ReleaseTask { task, party, .. } => self.release_task(*task, *party),
            CmdKind::Aborted { request, attempt, worker } => self.abort(*request, *attempt, *worker, ts),
        };
        if outcome == Outcome::Rejected {
            self.stats.rejected += 1;
        }
        outcome
    }

    fn assign(&mut self, request: RequestId, incident: &IncidentSpec, worker: NodeId, selection: &Selection, ts: u64) -> Outcome {
        if self.requests.contains_key(&request) {
            return Outcome::Duplicate;
        }
        if !select::validate(selection, worker, &self.eligible, None, request, 1, &self.config) {
            return Outcome::Rejected;
        }
        let zone = (incident.zone % ZONES) as usize;
        self.zone_load[zone] = self.zone_load[zone].saturating_add(1);
        if is_hazard(incident.category) {
            self.hazard[zone] = self.hazard[zone].saturating_add(1);
        }
        self.incidents.insert(request, Incident { id: request, spec: incident.clone(), status: IncidentStatus::Open });
        self.requests.insert(request, RequestRecord { attempt: 1, worker, assigned_ms: ts, done: None });
        self.open.insert(request);
        *self.stats.assigned.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    fn reassign(&mut self, request: RequestId, old_attempt: u32, worker: NodeId, selection: &Selection, ts: u64) -> Outcome {
        let Some(rec) = self.requests.get(&request) else { return Outcome::Rejected };
        if rec.done.is_some() || rec.attempt != old_attempt {
            return Outcome::Stale;
        }
        if !select::validate(selection, worker, &self.eligible, Some(rec.worker), request, old_attempt + 1, &self.config) {
            return Outcome::Rejected;
        }
        let rec = self.requests.get_mut(&request).unwrap();
        rec.attempt += 1;
        rec.worker = worker;
        rec.assigned_ms = ts;
        self.stats.reassignments += 1;
        *self.stats.assigned.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    fn complete(&mut self, request: RequestId, attempt: u32, plan: &Plan, ts: u64) -> Outcome {
        let Some(rec) = self.requests.get(&request) else { return Outcome::Rejected };
        if rec.done.is_some() {
            // One accepted completion per request; a repeat returns the stored result.
            return Outcome::Duplicate;
        }
        if rec.attempt != attempt {
            self.stats.stale_completions += 1;
            return Outcome::Stale;
        }
        // The plan is valid only if every resource is still exactly as the planner saw it.
        for it in &plan.items {
            match self.resources.get(&it.resource) {
                Some(r) if r.version == it.version && r.lease.is_none() => {}
                _ => {
                    self.stats.conflicts += 1;
                    return Outcome::Conflict;
                }
            }
        }
        let expires_ms = ts.saturating_add(self.config.lease_ms);
        for it in &plan.items {
            let r = self.resources.get_mut(&it.resource).unwrap();
            r.lease = Some(Lease { request, expires_ms });
            r.version += 1;
        }
        let rec = self.requests.get_mut(&request).unwrap();
        rec.done = Some(Done { plan: plan.clone(), done_ms: ts });
        let worker = rec.worker;
        self.open.remove(&request);
        self.settle_status(request);
        *self.stats.completed.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    /// Directory mode (design log D82). The owners have already granted every resource, so only the
    /// request is checked: known, not completed, and this attempt current. No lease is kept here.
    fn complete_claimed(&mut self, request: RequestId, attempt: u32, plan: &Plan, claimed: &[ResourceRef], ts: u64) -> Outcome {
        let Some(rec) = self.requests.get(&request) else { return Outcome::Rejected };
        if rec.done.is_some() {
            return Outcome::Duplicate;
        }
        if rec.attempt != attempt {
            self.stats.stale_completions += 1;
            return Outcome::Stale;
        }
        // One owner and item per plan item, and no item twice.
        let distinct = claimed.iter().collect::<BTreeSet<_>>().len() == claimed.len();
        if claimed.len() != plan.items.len() || !distinct {
            return Outcome::Rejected;
        }
        let rec = self.requests.get_mut(&request).unwrap();
        rec.done = Some(Done { plan: plan.clone(), done_ms: ts });
        let worker = rec.worker;
        self.open.remove(&request);
        self.settle_status(request);
        *self.stats.completed.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    /// Directory mode (design log D84-): a record that `worker` started planning `attempt`. Records facts
    /// and never refuses one because of order. The first record of a request creates its incident and an
    /// open request; a higher attempt moves the request to its worker; a second worker on the same
    /// attempt (a late bid), an older attempt, or a start after the outcome is counted only. A copy of
    /// the open record already held is a duplicate.
    fn started(&mut self, request: RequestId, attempt: u32, worker: NodeId, incident: &IncidentSpec, ts: u64) -> Outcome {
        if let std::collections::btree_map::Entry::Vacant(slot) = self.incidents.entry(request) {
            let zone = (incident.zone % ZONES) as usize;
            self.zone_load[zone] = self.zone_load[zone].saturating_add(1);
            if is_hazard(incident.category) {
                self.hazard[zone] = self.hazard[zone].saturating_add(1);
            }
            slot.insert(Incident { id: request, spec: incident.clone(), status: IncidentStatus::Open });
            self.settle_status(request);
        }
        match self.requests.get_mut(&request) {
            None => {
                self.requests.insert(request, RequestRecord { attempt, worker, assigned_ms: ts, done: None });
            }
            Some(rec) if rec.done.is_none() && rec.attempt == attempt && rec.worker == worker => return Outcome::Duplicate,
            Some(rec) if rec.done.is_none() && attempt > rec.attempt => {
                rec.attempt = attempt;
                rec.worker = worker;
                rec.assigned_ms = ts;
                self.stats.reassignments += 1;
            }
            Some(_) => {}
        }
        // A plan given up before its `Started` reached the log (D150) does not make the request open.
        self.reopen(request);
        *self.stats.assigned.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    /// Directory mode: the client took this plan. The client is the only decider, so a second record
    /// is either a copy of the first (`Duplicate`) or a bug (`Conflict`, nothing changes; the node
    /// counts it). A `Taken` whose `Started` has not been applied yet is recorded all the same.
    fn taken(&mut self, request: RequestId, attempt: u32, worker: NodeId, plan: &Plan, ts: u64) -> Outcome {
        if self.is_aborted(request, attempt, worker) {
            // Its worker gave it up first, and has released (or is releasing) its claims (D150).
            return Outcome::Stale;
        }
        if let Some(rec) = self.requests.get(&request) {
            if let Some(done) = &rec.done {
                let same = rec.attempt == attempt && rec.worker == worker && done.plan == *plan;
                return if same { Outcome::Duplicate } else { Outcome::Conflict };
            }
        }
        self.requests.insert(request, RequestRecord { attempt, worker, assigned_ms: ts, done: Some(Done { plan: plan.clone(), done_ms: ts }) });
        self.open.remove(&request);
        self.settle_status(request);
        *self.stats.completed.entry(worker).or_default() += 1;
        Outcome::Ok
    }

    /// Directory mode, presumed abort (design log D150): AbortIfNotTaken. Accepted (`Ok`) if no plan of
    /// the request has been taken: the plan is recorded as given up, and if it was the request's newest
    /// the request waits for the client's retry. `Stale` if a plan was taken first (the `Take` won), and
    /// `Duplicate` for a copy. Kept also for a request whose `Started` has not been applied yet.
    fn abort(&mut self, request: RequestId, attempt: u32, worker: NodeId, ts: u64) -> Outcome {
        if self.requests.get(&request).is_some_and(|r| r.done.is_some()) {
            return Outcome::Stale;
        }
        let a = self.aborted.entry(request).or_insert_with(|| Aborts { plans: BTreeSet::new(), at_ms: ts });
        if !a.plans.insert((attempt, worker)) {
            return Outcome::Duplicate;
        }
        self.reopen(request);
        Outcome::Ok
    }

    fn gc(&mut self, before_ms: u64, now_ms: u64) {
        // A request left waiting by an abort (not taken, not open) goes once the abort is as old as a
        // completed record would be kept (D150); it has no done time of its own.
        let (open, aborted) = (&self.open, &self.aborted);
        self.requests.retain(|id, r| match &r.done {
            Some(d) => d.done_ms >= before_ms,
            None => open.contains(id) || aborted.get(id).map_or(true, |a| a.at_ms >= before_ms),
        });
        let requests = &self.requests;
        self.aborted.retain(|id, a| requests.contains_key(id) || a.at_ms >= before_ms);
        self.offers.retain(|_, (_, t)| *t >= before_ms);
        let (open, zone_load, hazard) = (&self.open, &mut self.zone_load, &mut self.hazard);
        self.incidents.retain(|id, inc| {
            let expired = inc.spec.created_ms.saturating_add(inc.spec.ttl_ms) < now_ms;
            if expired && !open.contains(id) {
                let zone = (inc.spec.zone % ZONES) as usize;
                zone_load[zone] = zone_load[zone].saturating_sub(1);
                if is_hazard(inc.spec.category) {
                    hazard[zone] = hazard[zone].saturating_sub(1);
                }
                false
            } else {
                true
            }
        });
        self.resources.retain(|_, r| r.lease.is_some() || r.expires_ms >= now_ms);
        // A task goes with its plan record; so does a contest on it, and what was settled about it.
        let planned: BTreeSet<RequestId> = self.requests.iter().filter(|(_, r)| r.done.is_some()).map(|(id, _)| *id).collect();
        let gone = |t: &TaskRef| !planned.contains(&t.incident);
        self.tasks.retain(|t, _| !gone(t));
        // A claim refused because its plan was not recorded yet is remembered for as long as its
        // incident is known (`Started` comes before the plan): a copy applied after the plan must agree
        // with the first answer (design log D139). A claim on an incident nobody knows goes.
        let (requests, incidents) = (&self.requests, &self.incidents);
        self.task_settled.retain(|(t, _)| !gone(t) || requests.contains_key(&t.incident) || incidents.contains_key(&t.incident));
        let collected: Vec<(Contested, ContestId)> =
            self.reconciling.iter().filter_map(|(item, r)| matches!(item, Contested::Task(t) if gone(t)).then_some((*item, r.id))).collect();
        for (item, id) in collected {
            self.close_contest(item, id);
        }
        self.reconciled.retain(|item, _| !matches!(item, Contested::Task(t) if gone(t)));
    }

    // ----- claims, conflicts and the Reconciling state (design log D131-D134) -----

    /// What an incident's status is now: `Reconciling` while any open contest names its request,
    /// otherwise `Planned` once a plan is recorded, else `Open`.
    fn status_of(&self, request: RequestId) -> IncidentStatus {
        // A party's request, or the incident a contested task belongs to.
        let contested = self.reconciling.iter().any(|(item, r)| {
            r.holder.request == request || r.losers.iter().any(|l| l.request == request) || matches!(item, Contested::Task(t) if t.incident == request)
        });
        if contested {
            IncidentStatus::Reconciling
        } else if self.requests.get(&request).is_some_and(|r| r.done.is_some()) {
            IncidentStatus::Planned
        } else {
            IncidentStatus::Open
        }
    }

    fn settle_status(&mut self, request: RequestId) {
        let status = self.status_of(request);
        if let Some(inc) = self.incidents.get_mut(&request) {
            inc.status = status;
        }
    }

    /// Settle every incident a contest names: its parties' requests, and the incident of a task.
    fn settle_contest(&mut self, item: Contested, holder: Party, losers: &BTreeSet<Party>) {
        self.settle_status(holder.request);
        for l in losers {
            self.settle_status(l.request);
        }
        if let Contested::Task(t) = item {
            self.settle_status(t.incident);
        }
    }

    /// Remove the open contest on `item`, remember `id` as closed, and settle the incidents it named.
    fn close_contest(&mut self, item: Contested, id: ContestId) {
        if let Some(r) = self.reconciling.remove(&item) {
            self.stats.contests_closed += 1;
            self.settle_contest(item, r.holder, &r.losers);
        }
        let closed = self.reconciled.entry(item).or_insert(id);
        *closed = (*closed).max(id);
    }

    /// MarkIfNotClosed: open the contest `id`, or add losers to it. A contest already closed (its close
    /// may reach the log first) or replaced by a newer one is stale. Opening a newer contest closes an
    /// older one still open on the item.
    fn mark_reconciling(&mut self, item: Contested, id: ContestId, holder: Party, losers: &[Party], ts: u64) -> Outcome {
        if self.reconciled.get(&item).is_some_and(|c| *c >= id) {
            return Outcome::Stale;
        }
        let losers: BTreeSet<Party> = losers.iter().copied().filter(|l| *l != holder).collect();
        if losers.is_empty() {
            return Outcome::Rejected;
        }
        match self.reconciling.get_mut(&item) {
            Some(r) if r.id == id => {
                let before = r.losers.len();
                r.losers.extend(losers.iter().copied());
                if r.losers.len() == before {
                    return Outcome::Duplicate;
                }
            }
            Some(r) if r.id > id => return Outcome::Stale,
            other => {
                if let Some(old) = other.map(|r| r.id) {
                    self.close_contest(item, old);
                }
                self.reconciling.insert(item, ReconcileRecord { id, holder, losers: losers.clone(), since_ms: ts });
                self.stats.contests_opened += 1;
            }
        }
        self.settle_contest(item, holder, &losers);
        Outcome::Ok
    }

    /// CloseIfOpen: close the contest `id` (and any older one) on `item`. A close for a contest the log
    /// has not seen opened is remembered, so that the late open is stale.
    fn resolve_reconciling(&mut self, item: Contested, id: ContestId) -> Outcome {
        match self.reconciling.get(&item).map(|r| r.id) {
            Some(open) if open <= id => {
                self.close_contest(item, id);
                Outcome::Ok
            }
            _ if self.reconciled.get(&item).is_some_and(|c| *c >= id) => Outcome::Duplicate,
            // A close for an older contest than the one open: the newer one stays.
            Some(_) => Outcome::Stale,
            None => {
                self.reconciled.insert(item, id);
                Outcome::Ok
            }
        }
    }

    /// A response task exists once the plan for its incident is recorded: one per action of the plan.
    fn task_exists(&self, task: TaskRef) -> bool {
        self.requests.get(&task.incident).and_then(|r| r.done.as_ref()).is_some_and(|d| (task.index as usize) < d.plan.actions.len())
    }

    /// ClaimIfFree for a task. The log decides tasks, in log order. A claim made offline and acted on,
    /// for a task someone else holds, opens a contest (`Conflict`); one not acted on is refused.
    fn claim_task(&mut self, task: TaskRef, party: Party, acted: bool, ts: u64) -> Outcome {
        if !self.task_exists(task) {
            // Its claimer is told there is no such task. Remembered, so that another copy of the same
            // claim, applied once the plan is recorded, is refused too instead of granting a task its
            // claimer believes does not exist (design log D139).
            self.task_settled.insert((task, party));
            return Outcome::Rejected;
        }
        if self.task_settled.contains(&(task, party)) {
            return Outcome::Stale;
        }
        let item = Contested::Task(task);
        if let Some(r) = self.reconciling.get(&item) {
            if r.holder == party || r.losers.contains(&party) {
                return Outcome::Duplicate;
            }
        }
        let holder = self.tasks.get(&task).copied().or_else(|| self.reconciling.get(&item).map(|r| r.holder));
        match holder {
            None => {
                self.tasks.insert(task, party);
                self.stats.task_claims += 1;
                Outcome::Ok
            }
            Some(h) if h == party => Outcome::Duplicate,
            Some(_) if !acted => Outcome::Rejected,
            Some(h) => {
                self.stats.task_conflicts += 1;
                // Numbered from the state, not from the log position, so that a copy of the command
                // elsewhere in the log names the same contest: one more than the last closed on the task.
                let next = ContestId { epoch: 0, n: self.reconciled.get(&item).map_or(1, |c| c.n + 1) };
                let id = self.reconciling.get(&item).map_or(next, |r| r.id);
                self.mark_reconciling(item, id, h, &[party], ts);
                Outcome::Conflict
            }
        }
    }

    /// The holder gives a task up, or a loser withdraws from the contest on it. When the last loser
    /// withdraws, the contest closes.
    fn release_task(&mut self, task: TaskRef, party: Party) -> Outcome {
        let item = Contested::Task(task);
        let lost = self.reconciling.get_mut(&item).is_some_and(|r| r.losers.remove(&party));
        if lost {
            self.task_settled.insert((task, party));
            let r = &self.reconciling[&item];
            let (id, empty) = (r.id, r.losers.is_empty());
            if empty {
                self.close_contest(item, id);
            } else {
                let (holder, losers) = (r.holder, r.losers.clone());
                self.settle_status(party.request);
                self.settle_contest(item, holder, &losers);
            }
            return Outcome::Ok;
        }
        if self.tasks.get(&task) == Some(&party) {
            self.tasks.remove(&task);
            return Outcome::Ok;
        }
        Outcome::Duplicate
    }

    /// The open contests and the incidents in `Reconciling`, for `rm-ctl` (design log D133).
    pub fn reconcile_view(&self) -> ReconcileView {
        ReconcileView {
            applied: self.applied,
            open: self.reconciling.iter().map(|(item, r)| ReconcileRow { item: *item, id: r.id, holder: r.holder, losers: r.losers.iter().copied().collect(), since_ms: r.since_ms }).collect(),
            opened: self.stats.contests_opened,
            closed: self.stats.contests_closed,
            incidents: self.incidents.values().filter(|i| i.status == IncidentStatus::Reconciling).map(|i| i.id).collect(),
            tasks_held: self.tasks.len() as u64,
        }
    }

    // ----- queries used by the node -----

    /// Leases that have run out, as `(resource, version)` pairs for `ExpireLeases`.
    pub fn expired_leases(&self, now_ms: u64) -> Vec<(ResourceId, u64)> {
        self.resources.values().filter(|r| r.lease.as_ref().map_or(false, |l| l.expires_ms <= now_ms)).map(|r| (r.id, r.version)).collect()
    }

    /// Open requests whose worker is `node`.
    pub fn assigned_to(&self, node: NodeId) -> Vec<(RequestId, u32)> {
        self.open.iter().filter_map(|id| self.requests.get(id).map(|r| (*id, r))).filter(|(_, r)| r.worker == node).map(|(id, r)| (id, r.attempt)).collect()
    }

    /// Open requests assigned longer ago than `timeout_ms`.
    pub fn overdue(&self, now_ms: u64, timeout_ms: u64) -> Vec<(RequestId, u32)> {
        self.open
            .iter()
            .filter_map(|id| self.requests.get(id).map(|r| (*id, r)))
            .filter(|(_, r)| r.assigned_ms.saturating_add(timeout_ms) <= now_ms)
            .map(|(id, r)| (id, r.attempt))
            .collect()
    }

    /// The planner's input: free resources (minus any the caller has tentatively taken).
    pub fn view(&self, now_ms: u64, skip: &dyn Fn(ResourceId) -> bool) -> WorldView {
        WorldView {
            now_ms,
            resources: self
                .resources
                .values()
                .filter(|r| r.lease.is_none() && r.expires_ms >= now_ms && !skip(r.id))
                .map(|r| ResView { id: r.id, kind: r.spec.kind, zone: r.spec.zone, quantity: r.spec.quantity, version: r.version })
                .collect(),
            hazard: self.hazard.clone(),
            zone_load: self.zone_load.clone(),
        }
    }

    pub fn request_state(&self, id: RequestId) -> RequestState {
        match self.requests.get(&id) {
            None => RequestState::Unknown,
            Some(r) if r.done.is_some() => RequestState::Completed { worker: r.worker, attempt: r.attempt },
            Some(r) if self.is_aborted(id, r.attempt, r.worker) => RequestState::Aborted { worker: r.worker, attempt: r.attempt },
            Some(r) => RequestState::Assigned { worker: r.worker, attempt: r.attempt },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::Claimer;

    const R1: RequestId = RequestId { client: 1, seq: 1 };
    const R2: RequestId = RequestId { client: 2, seq: 1 };

    fn cmd(ts_ms: u64, kind: CmdKind) -> Command {
        Command { origin: 1, seq: 0, ts_ms, kind }
    }
    /// A state machine under the static policy, which the assignments in these tests are made for.
    fn machine() -> StateMachine {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        sm.config.policy = Policy::StaticId;
        sm
    }
    fn incident() -> IncidentSpec {
        IncidentSpec { reporter: 9, category: Category::Flooding, zone: 3, severity: 2, created_ms: 100, ttl_ms: 1_000 }
    }
    fn offer(sm: &mut StateMachine, seq: u64, kind: ResourceKind) -> ResourceId {
        let rid = RequestId { client: 99, seq };
        let spec = ResourceSpec { owner: 1, kind, quantity: 1, zone: 3, ttl_ms: 1_000_000 };
        assert_eq!(sm.apply(1, &cmd(100, CmdKind::OfferResource { request: rid, spec })), Outcome::Ok);
        sm.offers[&rid].0
    }
    fn assign(worker: NodeId, r: RequestId) -> CmdKind {
        CmdKind::Assign { request: r, incident: incident(), worker, selection: Selection::StaticId }
    }
    fn plan_for(sm: &StateMachine, ids: &[ResourceId]) -> Plan {
        Plan { items: ids.iter().map(|id| PlanItem { resource: *id, version: sm.resources[id].version, kind: ResourceKind::Pump, zone: 3, eta: 1 }).collect(), ..Plan::default() }
    }

    #[test]
    fn assign_if_unassigned_is_idempotent() {
        let mut sm = machine();
        assert_eq!(sm.apply(1, &cmd(100, assign(3, R1))), Outcome::Ok);
        let before = sm.hash();
        assert_eq!(sm.apply(2, &cmd(200, assign(3, R1))), Outcome::Duplicate);
        // Only the applied index differs after a duplicate.
        sm.applied = 1;
        assert_eq!(sm.hash(), before);
        assert_eq!(sm.requests[&R1].attempt, 1);
        assert_eq!(sm.hazard[3], 1);
    }

    #[test]
    fn assign_rejects_a_worker_that_is_not_the_winner() {
        let mut sm = machine();
        assert_eq!(sm.apply(1, &cmd(100, assign(2, R1))), Outcome::Rejected, "static policy must pick node 3");
        sm.apply(2, &cmd(100, CmdKind::MarkIneligible { node: 3 }));
        assert_eq!(sm.apply(3, &cmd(100, assign(2, R1))), Outcome::Ok, "node 3 is out, so node 2 wins");
    }

    #[test]
    fn an_assignment_decided_under_another_policy_is_rejected() {
        let mut sm = StateMachine::new(&[1, 2, 3]);
        assert_eq!(sm.config.policy, Policy::Metric);
        assert_eq!(sm.apply(1, &cmd(100, assign(3, R1))), Outcome::Rejected, "a static choice while the cluster bids");
        let c = SharedConfig { version: 2, policy: Policy::StaticId, ..SharedConfig::default() };
        assert_eq!(sm.apply(2, &cmd(100, CmdKind::SetConfig(c))), Outcome::Ok);
        assert_eq!(sm.apply(3, &cmd(100, assign(3, R1))), Outcome::Ok, "the same command after the switch");
    }

    #[test]
    fn only_the_current_attempt_can_complete() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, assign(3, R1)));
        // Node 3 goes silent; the request moves to node 2 as attempt 2.
        sm.apply(2, &cmd(110, CmdKind::MarkIneligible { node: 3 }));
        let re = CmdKind::Reassign { request: R1, old_attempt: 1, worker: 2, selection: Selection::StaticId };
        assert_eq!(sm.apply(3, &cmd(120, re.clone())), Outcome::Ok);
        assert_eq!(sm.apply(4, &cmd(121, re)), Outcome::Stale, "a repeated reassignment does nothing");
        assert_eq!(sm.requests[&R1].attempt, 2);

        // The old worker returns and tries to publish its result.
        let old = CmdKind::Complete { request: R1, attempt: 1, plan: Plan::default() };
        assert_eq!(sm.apply(5, &cmd(130, old)), Outcome::Stale);
        let new = CmdKind::Complete { request: R1, attempt: 2, plan: Plan::default() };
        assert_eq!(sm.apply(6, &cmd(140, new.clone())), Outcome::Ok);
        assert_eq!(sm.apply(7, &cmd(150, new)), Outcome::Duplicate, "one accepted completion");
        assert_eq!(sm.stats.completed[&2], 1);
        assert!(sm.open.is_empty());
    }

    #[test]
    fn reassign_cannot_pick_the_same_worker() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, assign(3, R1)));
        let re = CmdKind::Reassign { request: R1, old_attempt: 1, worker: 3, selection: Selection::StaticId };
        assert_eq!(sm.apply(2, &cmd(120, re)), Outcome::Rejected);
    }

    /// Directory mode: the owners have granted the resources, so the log checks only the attempt. Two
    /// different plans for one request are not both accepted, and the log keeps no lease.
    #[test]
    fn a_claimed_plan_is_accepted_for_the_current_attempt_only() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, assign(3, R1)));
        let pump = ResourceRef { owner: 40, item: 0 };
        let item = PlanItem { resource: 40, version: 7, kind: ResourceKind::Pump, zone: 3, eta: 1 };
        let plan = Plan { items: vec![item], ..Plan::default() };
        let claimed = |attempt, claimed: Vec<ResourceRef>| CmdKind::CompleteClaimed { request: R1, attempt, plan: plan.clone(), claimed };
        // Input checks: one owner and item per plan item, none twice.
        assert_eq!(sm.apply(2, &cmd(110, claimed(1, vec![]))), Outcome::Rejected);
        assert_eq!(sm.apply(3, &cmd(110, claimed(1, vec![pump, pump]))), Outcome::Rejected);
        // The request moves to node 2; the old attempt's plan is stale, the new one is accepted once.
        sm.apply(4, &cmd(120, CmdKind::MarkIneligible { node: 3 }));
        sm.apply(5, &cmd(121, CmdKind::Reassign { request: R1, old_attempt: 1, worker: 2, selection: Selection::StaticId }));
        assert_eq!(sm.apply(6, &cmd(130, claimed(1, vec![pump]))), Outcome::Stale);
        assert_eq!(sm.apply(7, &cmd(140, claimed(2, vec![pump]))), Outcome::Ok);
        assert_eq!(sm.apply(8, &cmd(150, claimed(2, vec![pump]))), Outcome::Duplicate);
        // A finished request cannot be reassigned, so its attempt names the plan that was accepted.
        let again = CmdKind::Reassign { request: R1, old_attempt: 2, worker: 1, selection: Selection::StaticId };
        assert_eq!(sm.apply(9, &cmd(160, again)), Outcome::Stale);
        assert_eq!(sm.requests[&R1].attempt, 2);
        assert_eq!(sm.requests[&R1].done.as_ref().map(|d| d.plan.items.len()), Some(1));
        assert!(sm.open.is_empty() && sm.resources.is_empty(), "nothing is leased in the log");
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned);
    }

    fn started(attempt: u32, worker: NodeId) -> CmdKind {
        CmdKind::Started { request: R1, attempt, worker, incident: incident() }
    }
    fn taken(attempt: u32, worker: NodeId, plan: &Plan, claimed: Vec<ResourceRef>) -> CmdKind {
        CmdKind::Taken { request: R1, attempt, worker, plan: plan.clone(), claimed }
    }

    /// Directory mode records facts (design log D84-): nothing is refused because of the order in which
    /// the records reach the log, and a late bid can leave two `Started` for one attempt.
    #[test]
    fn started_records_every_fact_and_never_refuses_one() {
        let mut sm = machine();
        assert_eq!(sm.apply(1, &cmd(100, started(1, 2))), Outcome::Ok);
        assert_eq!(sm.apply(2, &cmd(101, started(1, 3))), Outcome::Ok, "a late bid: both started attempt 1");
        assert_eq!((sm.stats.assigned[&2], sm.stats.assigned[&3]), (1, 1));
        assert_eq!((sm.requests[&R1].attempt, sm.requests[&R1].worker), (1, 2), "the record keeps the first");
        assert_eq!(sm.apply(3, &cmd(102, started(1, 2))), Outcome::Duplicate, "a retried copy");
        assert_eq!(sm.apply(4, &cmd(110, started(2, 1))), Outcome::Ok);
        assert_eq!((sm.requests[&R1].attempt, sm.requests[&R1].worker, sm.stats.reassignments), (2, 1, 1));
        assert_eq!(sm.apply(5, &cmd(111, started(1, 3))), Outcome::Ok, "an older attempt is still recorded");
        assert_eq!(sm.requests[&R1].attempt, 2, "and does not lower the attempt");
        assert!(sm.incidents.contains_key(&R1) && sm.open.contains(&R1));
        assert_eq!((sm.zone_load[3], sm.hazard[3]), (1, 1), "the incident counts once");
    }

    #[test]
    fn a_repeated_taken_is_a_duplicate_and_a_different_one_a_conflict() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        let plan = Plan { priority: 7, ..Plan::default() };
        let pump = ResourceRef { owner: 40, item: 0 };
        assert_eq!(sm.apply(2, &cmd(120, taken(1, 2, &plan, vec![pump]))), Outcome::Ok);
        assert!(sm.requests[&R1].done.is_some() && !sm.open.contains(&R1));
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned);
        assert_eq!(sm.stats.completed[&2], 1);
        let before = sm.requests[&R1].clone();
        assert_eq!(sm.apply(3, &cmd(130, taken(1, 2, &plan, vec![]))), Outcome::Duplicate, "another server's copy, without `claimed`");
        assert_eq!(sm.apply(4, &cmd(140, taken(1, 3, &plan, vec![]))), Outcome::Conflict, "a second decider would be a bug");
        assert_eq!(sm.apply(5, &cmd(150, taken(2, 2, &Plan::default(), vec![]))), Outcome::Conflict);
        assert_eq!(sm.requests[&R1], before, "the first record stands");
        assert_eq!(sm.apply(6, &cmd(160, started(3, 1))), Outcome::Ok, "a start after the outcome is recorded too");
        assert_eq!(sm.requests[&R1], before, "and changes nothing");
        assert_eq!(sm.stats.completed[&2], 1);
    }

    #[test]
    fn a_taken_before_its_started_is_recorded() {
        let mut sm = machine();
        let plan = Plan { priority: 3, ..Plan::default() };
        assert_eq!(sm.apply(1, &cmd(100, taken(2, 3, &plan, vec![]))), Outcome::Ok);
        assert_eq!((sm.requests[&R1].attempt, sm.requests[&R1].worker), (2, 3));
        assert!(sm.requests[&R1].done.is_some() && sm.open.is_empty());
        assert_eq!(sm.apply(2, &cmd(90, started(2, 3))), Outcome::Ok);
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned, "the incident arrives after its outcome");
        assert!(sm.open.is_empty(), "a request with an outcome is not open again");
        // Garbage collection drops it like any finished request.
        sm.apply(3, &cmd(100_000, CmdKind::Gc { before_ms: 50_000 }));
        assert!(!sm.requests.contains_key(&R1));
    }

    fn aborted(attempt: u32, worker: NodeId) -> CmdKind {
        CmdKind::Aborted { request: R1, attempt, worker }
    }

    /// Presumed abort (design log D150): of a `Taken` and an `Aborted` for one plan, whichever reaches
    /// the log first wins, and the other changes nothing.
    #[test]
    fn of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins() {
        let plan = Plan { priority: 4, ..Plan::default() };
        // The abort first: the request waits, and the late `Take`'s record is refused.
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        assert_eq!(sm.apply(2, &cmd(2_100, aborted(1, 2))), Outcome::Ok);
        assert!(!sm.open.contains(&R1) && sm.requests[&R1].done.is_none(), "not open, not taken: waiting for the retry");
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Open);
        assert!(matches!(sm.request_state(R1), RequestState::Aborted { worker: 2, attempt: 1 }));
        assert_eq!(sm.apply(3, &cmd(2_200, taken(1, 2, &plan, vec![]))), Outcome::Stale);
        assert!(sm.requests[&R1].done.is_none(), "a plan given up is never recorded as taken");
        assert_eq!(sm.apply(4, &cmd(2_300, aborted(1, 2))), Outcome::Duplicate, "another copy");
        // The `Take` first: the abort is refused and the plan stands.
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        assert_eq!(sm.apply(2, &cmd(2_050, taken(1, 2, &plan, vec![]))), Outcome::Ok);
        assert_eq!(sm.apply(3, &cmd(2_100, aborted(1, 2))), Outcome::Stale);
        assert!(sm.requests[&R1].done.is_some() && sm.aborted.is_empty());
    }

    /// An abort names one plan, `(attempt, worker)`: the client may still take another plan of the same
    /// request (a re-bid's, or an older attempt's after a wrong suspicion, D89).
    #[test]
    fn an_abort_refuses_only_the_plan_it_names() {
        let plan = Plan { priority: 4, ..Plan::default() };
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 1)));
        sm.apply(2, &cmd(110, started(2, 3)));
        assert_eq!(sm.apply(3, &cmd(2_110, aborted(2, 3))), Outcome::Ok);
        assert!(!sm.open.contains(&R1), "the newest plan was given up");
        assert_eq!(sm.apply(4, &cmd(2_120, taken(1, 1, &plan, vec![]))), Outcome::Ok, "attempt 1's plan can still be taken");
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 1)));
        sm.apply(2, &cmd(110, started(2, 3)));
        assert_eq!(sm.apply(3, &cmd(2_100, aborted(1, 1))), Outcome::Ok);
        assert!(sm.open.contains(&R1), "an older plan given up leaves the newest one open");
        assert_eq!(sm.apply(4, &cmd(2_120, taken(1, 3, &plan, vec![]))), Outcome::Ok, "attempt 1 by another worker (a late bid) is not that plan");
    }

    /// After an accepted abort the request waits; the client's retry starts the next attempt, which opens
    /// it again; and a `Gc` collects a request left waiting once the abort is old enough.
    #[test]
    fn a_retry_after_an_abort_reopens_the_request_and_gc_collects_one_left_waiting() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        sm.apply(2, &cmd(2_100, aborted(1, 2)));
        assert_eq!(sm.highest_aborted(R1), Some(1));
        assert_eq!(sm.apply(3, &cmd(5_000, started(2, 3))), Outcome::Ok);
        assert!(sm.open.contains(&R1) && sm.requests[&R1].attempt == 2);
        assert_eq!(sm.apply(4, &cmd(5_100, taken(2, 3, &Plan::default(), vec![]))), Outcome::Ok);
        // Left waiting: collected with the records older than `before_ms`, not before.
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        sm.apply(2, &cmd(2_100, aborted(1, 2)));
        sm.apply(3, &cmd(3_000, CmdKind::Gc { before_ms: 2_000 }));
        assert!(sm.requests.contains_key(&R1) && sm.aborted.contains_key(&R1), "the abort is newer than before_ms");
        sm.apply(4, &cmd(70_000, CmdKind::Gc { before_ms: 10_000 }));
        assert!(!sm.requests.contains_key(&R1) && sm.aborted.is_empty(), "collected");
        // An abort that reaches the log before its `Started` keeps the request from opening.
        let mut sm = machine();
        assert_eq!(sm.apply(1, &cmd(2_100, aborted(1, 2))), Outcome::Ok);
        sm.apply(2, &cmd(100, started(1, 2)));
        assert!(sm.incidents.contains_key(&R1) && !sm.open.contains(&R1));
    }

    /// A snapshot written by the Phase 1 build (no reconciliation tables, no `aborted`, the old counters)
    /// still restores.
    #[test]
    fn a_snapshot_from_before_presumed_abort_restores() {
        #[derive(Serialize)]
        struct Old<'a> {
            nodes: &'a Vec<NodeId>,
            config: &'a SharedConfig,
            eligible: &'a BTreeSet<NodeId>,
            pending_fault: &'a Option<(u64, NodeId)>,
            incidents: &'a BTreeMap<RequestId, Incident>,
            resources: &'a BTreeMap<ResourceId, Resource>,
            requests: &'a BTreeMap<RequestId, RequestRecord>,
            open: &'a BTreeSet<RequestId>,
            offers: &'a BTreeMap<RequestId, (ResourceId, u64)>,
            next_resource: ResourceId,
            zone_load: &'a Vec<u16>,
            hazard: &'a Vec<u16>,
            applied: Index,
            stats: SmStatsV1,
        }
        let mut sm = machine();
        offer(&mut sm, 1, ResourceKind::Pump);
        sm.apply(2, &cmd(100, started(1, 2)));
        let old = Old {
            nodes: &sm.nodes,
            config: &sm.config,
            eligible: &sm.eligible,
            pending_fault: &sm.pending_fault,
            incidents: &sm.incidents,
            resources: &sm.resources,
            requests: &sm.requests,
            open: &sm.open,
            offers: &sm.offers,
            next_resource: sm.next_resource,
            zone_load: &sm.zone_load,
            hazard: &sm.hazard,
            applied: sm.applied,
            stats: SmStatsV1 {
                assigned: sm.stats.assigned.clone(),
                completed: sm.stats.completed.clone(),
                reassignments: sm.stats.reassignments,
                conflicts: sm.stats.conflicts,
                stale_completions: sm.stats.stale_completions,
                rejected: sm.stats.rejected,
                leases_expired: sm.stats.leases_expired,
            },
        };
        let back = StateMachine::restore(&bincode::serialize(&old).unwrap());
        assert_eq!(back.hash(), sm.hash());
    }

    #[test]
    fn conflicting_claims_on_one_resource() {
        let mut sm = machine();
        let pump = offer(&mut sm, 1, ResourceKind::Pump);
        sm.apply(2, &cmd(100, assign(3, R1)));
        sm.apply(3, &cmd(100, assign(3, R2)));
        // Both workers planned against the same snapshot and chose the same pump.
        let p1 = plan_for(&sm, &[pump]);
        let p2 = p1.clone();
        assert_eq!(sm.apply(4, &cmd(200, CmdKind::Complete { request: R1, attempt: 1, plan: p1 })), Outcome::Ok);
        assert_eq!(sm.apply(5, &cmd(201, CmdKind::Complete { request: R2, attempt: 1, plan: p2 })), Outcome::Conflict);
        assert_eq!(sm.resources[&pump].lease.as_ref().unwrap().request, R1);
        assert!(sm.open.contains(&R2), "the losing request stays open for a new plan");
        assert_eq!(sm.stats.conflicts, 1);
    }

    #[test]
    fn expire_if_version_releases_only_the_matching_lease() {
        let mut sm = machine();
        let pump = offer(&mut sm, 1, ResourceKind::Pump);
        sm.apply(2, &cmd(100, assign(3, R1)));
        let p = plan_for(&sm, &[pump]);
        sm.apply(3, &cmd(200, CmdKind::Complete { request: R1, attempt: 1, plan: p }));
        let leased_version = sm.resources[&pump].version;
        assert!(sm.expired_leases(200 + sm.config.lease_ms - 1).is_empty());
        assert_eq!(sm.expired_leases(200 + sm.config.lease_ms), vec![(pump, leased_version)]);

        // A stale expiry (old version) must not release the lease.
        sm.apply(4, &cmd(5_000, CmdKind::ExpireLeases { items: vec![(pump, leased_version - 1)] }));
        assert!(sm.resources[&pump].lease.is_some());
        sm.apply(5, &cmd(5_000, CmdKind::ExpireLeases { items: vec![(pump, leased_version)] }));
        assert!(sm.resources[&pump].lease.is_none());
        // Applying the same expiry again is harmless.
        let v = sm.resources[&pump].version;
        sm.apply(6, &cmd(5_001, CmdKind::ExpireLeases { items: vec![(pump, leased_version)] }));
        assert_eq!(sm.resources[&pump].version, v);
    }

    #[test]
    fn fault_injection_is_one_at_a_time() {
        let mut sm = machine();
        let f = |id, victim| CmdKind::FaultInject { fault_id: id, victim, duration_ms: 1_000 };
        assert_eq!(sm.apply(1, &cmd(1, f(1, 2))), Outcome::Ok);
        assert_eq!(sm.apply(2, &cmd(2, f(2, 3))), Outcome::Rejected);
        sm.apply(3, &cmd(3, CmdKind::MarkIneligible { node: 2 }));
        sm.apply(4, &cmd(4, CmdKind::MarkEligible { node: 2 }));
        assert!(sm.pending_fault.is_none());
        assert_eq!(sm.apply(5, &cmd(5, f(3, 3))), Outcome::Ok);
    }

    #[test]
    fn gc_drops_old_records_and_keeps_open_work() {
        let mut sm = machine();
        sm.apply(1, &cmd(100, assign(3, R1)));
        sm.apply(2, &cmd(100, assign(3, R2)));
        sm.apply(3, &cmd(150, CmdKind::Complete { request: R1, attempt: 1, plan: Plan::default() }));
        sm.apply(4, &cmd(10_000, CmdKind::Gc { before_ms: 5_000 }));
        assert!(!sm.requests.contains_key(&R1), "completed and past the retry horizon");
        assert!(sm.requests.contains_key(&R2), "still in progress");
        assert!(sm.incidents.contains_key(&R2));
        assert_eq!(sm.zone_load[3], 1);
    }

    #[test]
    fn snapshot_round_trip_preserves_state() {
        let mut sm = machine();
        offer(&mut sm, 1, ResourceKind::Pump);
        sm.apply(2, &cmd(100, assign(3, R1)));
        let copy = StateMachine::restore(&sm.snapshot());
        assert_eq!(copy.hash(), sm.hash());
    }

    /// A snapshot written with presumed abort (D150) and before the claim commands restores with its
    /// aborted plans: today's layout without the four empty collections that sit before `aborted`.
    #[test]
    fn a_snapshot_from_before_contests_keeps_its_aborted_plans() {
        let mut sm = machine();
        offer(&mut sm, 1, ResourceKind::Pump);
        sm.apply(2, &cmd(100, assign(3, R1)));
        sm.stats = SmStats { assigned: sm.stats.assigned.clone(), completed: sm.stats.completed.clone(), ..SmStats::default() };
        sm.aborted.insert(R1, Aborts { plans: [(1, 2), (2, 3)].into_iter().collect(), at_ms: 77 });
        let now = sm.snapshot();
        let aborted = bincode::serialize(&sm.aborted).unwrap();
        let stats_now = bincode::serialize(&sm.stats).unwrap();
        let stats_old = bincode::serialize(&SmStatsV1 {
            assigned: sm.stats.assigned.clone(),
            completed: sm.stats.completed.clone(),
            reassignments: 0,
            conflicts: 0,
            stale_completions: 0,
            rejected: 0,
            leases_expired: 0,
        })
        .unwrap();
        // today: [...head, stats, 4 empty collections, aborted]; then: [...head, old stats, aborted]
        let head = now.len() - aborted.len() - 32 - stats_now.len();
        assert_eq!(&now[head + stats_now.len()..now.len() - aborted.len()], &[0u8; 32][..], "four empty collections");
        let old = [&now[..head], &stats_old[..], &aborted[..]].concat();
        let copy = StateMachine::restore(&old);
        assert_eq!(copy.aborted, sm.aborted);
        assert_eq!(copy.hash(), sm.hash());
    }

    #[test]
    fn an_unusable_configuration_is_rejected() {
        let mut sm = machine();
        let c = SharedConfig { version: 2, bucket_micros: 0, ..SharedConfig::default() };
        assert_eq!(sm.apply(1, &cmd(0, CmdKind::SetConfig(c))), Outcome::Rejected);
        assert_eq!(sm.config.version, 1, "the old configuration stays");
    }

    #[test]
    fn a_huge_lifetime_from_a_client_does_not_overflow() {
        let mut sm = machine();
        let spec = ResourceSpec { owner: 1, kind: ResourceKind::Medic, quantity: 1, zone: 0, ttl_ms: u64::MAX };
        assert_eq!(sm.apply(1, &cmd(5, CmdKind::OfferResource { request: R1, spec })), Outcome::Ok);
        assert_eq!(sm.resources[&1].expires_ms, u64::MAX);
    }

    // ----- claims, conflicts and the Reconciling state (design log D131-D134) -----

    fn party(client: u64, seq: u64) -> Party {
        Party { request: RequestId { client, seq }, claimer: Claimer::Client(client) }
    }
    const PUMP: Contested = Contested::Resource(ResourceRef { owner: 40, item: 0 });
    fn cid(n: u64) -> ContestId {
        ContestId { epoch: 1, n }
    }
    fn mark(id: u64, holder: Party, losers: &[Party]) -> CmdKind {
        CmdKind::MarkReconciling { item: PUMP, id: cid(id), holder, losers: losers.to_vec(), by: R2 }
    }
    fn resolve(id: u64) -> CmdKind {
        CmdKind::ResolveReconciling { item: PUMP, id: cid(id), how: Resolution::Withdrawn, by: R2 }
    }
    /// R1 reported and planned, with a plan of two actions (so two tasks).
    fn planned() -> StateMachine {
        let mut sm = machine();
        sm.apply(1, &cmd(100, started(1, 2)));
        let plan = Plan { actions: vec![Action::Dispatch, Action::PumpWater], ..Plan::default() };
        assert_eq!(sm.apply(2, &cmd(110, taken(1, 2, &plan, vec![]))), Outcome::Ok);
        sm
    }

    /// A volunteer claims a task as soon as it sees the plan, before the log has recorded it: the claim is
    /// refused ("no such task"). Another server's copy of the same claim, applied after the plan, must not
    /// grant it, or the volunteer would hold a task it was told does not exist (found by the demo, D139).
    #[test]
    fn a_claim_before_its_plan_is_never_granted_by_a_later_copy() {
        let mut sm = machine();
        let t0 = TaskRef { incident: R1, index: 0 };
        let a = party(1, 10);
        let claim = CmdKind::ClaimTask { task: t0, party: a, acted: false };
        assert_eq!(sm.apply(1, &cmd(90, claim.clone())), Outcome::Rejected, "no plan yet");
        sm.apply(2, &cmd(100, started(1, 2)));
        let plan = Plan { actions: vec![Action::Dispatch, Action::PumpWater], ..Plan::default() };
        assert_eq!(sm.apply(3, &cmd(110, taken(1, 2, &plan, vec![]))), Outcome::Ok);
        assert_eq!(sm.apply(4, &cmd(120, claim)), Outcome::Stale, "the second copy agrees with the first");
        assert!(sm.tasks.is_empty(), "nobody holds the task");
        assert_eq!(sm.apply(5, &cmd(130, CmdKind::ClaimTask { task: t0, party: party(1, 11), acted: false })), Outcome::Ok, "a new claim gets it");
    }

    /// The memory of a claim refused before its plan survives a `Gc` that runs before the plan is
    /// recorded (found by reviewing D139): otherwise the later copy would grant the task after all.
    #[test]
    fn a_claim_refused_before_its_plan_is_remembered_across_a_gc() {
        let mut sm = machine();
        let t0 = TaskRef { incident: R1, index: 0 };
        let a = party(1, 10);
        let claim = CmdKind::ClaimTask { task: t0, party: a, acted: false };
        sm.apply(1, &cmd(100, started(1, 2)));
        assert_eq!(sm.apply(2, &cmd(105, claim.clone())), Outcome::Rejected, "no plan yet");
        sm.apply(3, &cmd(1_000_000, CmdKind::Gc { before_ms: 999_999 }));
        assert!(sm.task_settled.contains(&(t0, a)), "the incident is known: remembered");
        let plan = Plan { actions: vec![Action::Dispatch, Action::PumpWater], ..Plan::default() };
        assert_eq!(sm.apply(4, &cmd(1_000_010, taken(1, 2, &plan, vec![]))), Outcome::Ok);
        assert_eq!(sm.apply(5, &cmd(1_000_020, claim)), Outcome::Stale, "the later copy agrees with the first answer");
        assert!(sm.tasks.is_empty());
        // A claim on an incident nobody knows is not kept.
        let ghost = TaskRef { incident: RequestId { client: 99, seq: 9 }, index: 0 };
        assert_eq!(sm.apply(6, &cmd(1_000_030, CmdKind::ClaimTask { task: ghost, party: a, acted: false })), Outcome::Rejected);
        sm.apply(7, &cmd(2_000_000, CmdKind::Gc { before_ms: 1_999_999 }));
        assert!(!sm.task_settled.contains(&(ghost, a)), "collected");
    }

    /// A contest names the incidents of its parties: they show `Reconciling` on every replica until it is
    /// closed, then go back to what they were.
    #[test]
    fn a_contest_marks_its_incidents_reconciling_until_it_is_closed() {
        let mut sm = planned();
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned);
        let holder = Party { request: R1, claimer: Claimer::Server(2) };
        assert_eq!(sm.apply(3, &cmd(120, mark(1, holder, &[party(9, 1)]))), Outcome::Ok);
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Reconciling);
        assert_eq!(sm.reconcile_view().open.len(), 1);
        assert_eq!(sm.reconcile_view().incidents, vec![R1]);
        // A copy is a duplicate; another loser joins.
        assert_eq!(sm.apply(4, &cmd(121, mark(1, holder, &[party(9, 1)]))), Outcome::Duplicate);
        assert_eq!(sm.apply(5, &cmd(122, mark(1, holder, &[party(8, 1)]))), Outcome::Ok);
        assert_eq!(sm.reconciling[&PUMP].losers.len(), 2);
        // A record about the request while it is contested does not hide the contest.
        sm.apply(6, &cmd(123, started(1, 2)));
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Reconciling);
        assert_eq!(sm.apply(7, &cmd(130, resolve(1))), Outcome::Ok);
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned);
        assert_eq!(sm.apply(8, &cmd(131, resolve(1))), Outcome::Duplicate);
        assert_eq!((sm.stats.contests_opened, sm.stats.contests_closed), (1, 1));
        // A late copy of the open cannot bring it back.
        assert_eq!(sm.apply(9, &cmd(132, mark(1, holder, &[party(9, 1)]))), Outcome::Stale);
        assert!(sm.reconciling.is_empty());
    }

    /// The owner's reports may reach the log in any order: a close before its open makes the open stale; a
    /// newer contest replaces an older one, and a close for the older one leaves the newer open.
    #[test]
    fn contest_reports_in_any_order() {
        let mut sm = machine();
        assert_eq!(sm.apply(1, &cmd(100, resolve(2))), Outcome::Ok, "a close first is remembered");
        assert_eq!(sm.apply(2, &cmd(101, mark(2, party(1, 1), &[party(2, 1)]))), Outcome::Stale);
        assert_eq!(sm.apply(3, &cmd(102, mark(1, party(1, 1), &[party(2, 1)]))), Outcome::Stale, "older than the close");
        assert!(sm.reconciling.is_empty());
        assert_eq!(sm.apply(4, &cmd(103, mark(3, party(1, 1), &[party(2, 1)]))), Outcome::Ok);
        assert_eq!(sm.apply(5, &cmd(104, mark(4, party(1, 1), &[party(3, 1)]))), Outcome::Ok, "a newer contest replaces the older");
        assert_eq!(sm.reconciling[&PUMP].id, cid(4));
        assert_eq!(sm.reconciled[&PUMP], cid(3));
        assert_eq!(sm.apply(6, &cmd(105, resolve(3))), Outcome::Duplicate, "the older one is closed already");
        assert_eq!(sm.apply(7, &cmd(106, mark(3, party(1, 1), &[party(5, 1)]))), Outcome::Stale);
        assert_eq!(sm.reconciling[&PUMP].id, cid(4));
        assert_eq!(sm.apply(8, &cmd(107, mark(5, party(1, 1), &[party(1, 1)]))), Outcome::Rejected, "the holder cannot also lose");
    }

    /// Tasks are decided by the log in its order. A claim acted on offline for a task someone holds opens a
    /// contest; the loser's withdrawal closes it, and a late copy of its claim cannot open it again.
    #[test]
    fn task_claims_and_their_contests() {
        let mut sm = planned();
        let t0 = TaskRef { incident: R1, index: 0 };
        let (a, b, c) = (party(1, 10), party(2, 10), party(3, 10));
        let claim = |p, acted| CmdKind::ClaimTask { task: t0, party: p, acted };
        let release = |p| CmdKind::ReleaseTask { task: t0, party: p, by: R2 };
        assert_eq!(sm.apply(3, &cmd(200, CmdKind::ClaimTask { task: TaskRef { incident: R1, index: 2 }, party: a, acted: false })), Outcome::Rejected, "the plan has two actions");
        assert_eq!(sm.apply(4, &cmd(200, CmdKind::ClaimTask { task: TaskRef { incident: R2, index: 0 }, party: a, acted: false })), Outcome::Rejected, "no plan yet");
        assert_eq!(sm.apply(5, &cmd(200, claim(a, false))), Outcome::Ok);
        assert_eq!(sm.apply(6, &cmd(201, claim(a, false))), Outcome::Duplicate);
        assert_eq!(sm.apply(7, &cmd(202, claim(b, false))), Outcome::Rejected, "not acted on: simply refused");
        assert_eq!(sm.apply(8, &cmd(203, claim(b, true))), Outcome::Conflict);
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Reconciling);
        assert_eq!(sm.reconciling[&Contested::Task(t0)].id, ContestId { epoch: 0, n: 1 }, "the first contest on this task");
        assert_eq!(sm.apply(9, &cmd(204, claim(b, true))), Outcome::Duplicate);
        assert_eq!(sm.apply(10, &cmd(205, claim(c, false))), Outcome::Rejected);
        assert_eq!(sm.apply(11, &cmd(206, claim(c, true))), Outcome::Conflict, "a second loser joins the same contest");
        assert_eq!(sm.reconciling[&Contested::Task(t0)].losers.len(), 2);
        // The holder lets go during the contest: nobody new gets the task until the contest ends.
        assert_eq!(sm.apply(12, &cmd(207, release(a))), Outcome::Ok);
        assert_eq!(sm.apply(13, &cmd(208, claim(party(4, 10), false))), Outcome::Rejected);
        assert_eq!(sm.apply(14, &cmd(209, release(b))), Outcome::Ok);
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Reconciling, "c still counts on it");
        assert_eq!(sm.apply(15, &cmd(210, release(c))), Outcome::Ok);
        assert!(sm.reconciling.is_empty());
        assert_eq!(sm.incidents[&R1].status, IncidentStatus::Planned);
        assert_eq!(sm.apply(16, &cmd(211, claim(b, true))), Outcome::Stale, "a late copy of a withdrawn claim");
        assert_eq!(sm.apply(17, &cmd(212, release(b))), Outcome::Duplicate);
        assert_eq!(sm.apply(18, &cmd(213, claim(party(4, 11), false))), Outcome::Ok, "free again");
        // Collected with its plan.
        sm.apply(19, &cmd(1_000_000, CmdKind::Gc { before_ms: 999_999 }));
        assert!(sm.tasks.is_empty() && sm.task_settled.is_empty() && sm.reconciled.is_empty());
    }

    /// A snapshot carries open contests and tasks.
    #[test]
    fn a_snapshot_keeps_contests_and_tasks() {
        let mut sm = planned();
        sm.apply(3, &cmd(120, mark(1, party(1, 1), &[party(2, 1)])));
        sm.apply(4, &cmd(121, CmdKind::ClaimTask { task: TaskRef { incident: R1, index: 1 }, party: party(5, 5), acted: false }));
        let copy = StateMachine::restore(&sm.snapshot());
        assert_eq!(copy.hash(), sm.hash());
        assert_eq!(copy.reconcile_view(), sm.reconcile_view());
    }

    /// Evidence for an assignment: usually of the kind the policy in force asks for, sometimes not.
    fn evidence(sm: &StateMachine, rng: &mut crate::util::SplitMix64) -> Selection {
        let bids = || Selection::Metric { bids: vec![], missing: vec![], bucket_micros: sm.config.bucket_micros, config_version: sm.config.version };
        match (rng.below(8), sm.config.policy) {
            (0, _) => Selection::Random,
            (1, _) => bids(),
            (_, Policy::Random) => Selection::Random,
            (_, Policy::Metric) => bids(),
            (_, Policy::StaticId) => Selection::StaticId,
        }
    }

    /// A random but reproducible stream of commands of every kind, valid and invalid, built
    /// against the current state so that many of them take effect.
    fn random_command(sm: &StateMachine, rng: &mut crate::util::SplitMix64, ts: u64) -> Command {
        let request = RequestId { client: 1 + rng.below(3), seq: rng.below(40) };
        let node = 1 + rng.below(4) as NodeId; // 4 is not a member
        let kind = match rng.below(125) {
            0..=24 => CmdKind::Assign {
                request,
                incident: IncidentSpec { zone: rng.below(300) as ZoneId, severity: rng.below(7) as u8, ..incident() },
                worker: node,
                selection: evidence(sm, rng),
            },
            25..=34 => {
                let old_attempt = sm.requests.get(&request).map_or(1, |r| r.attempt) - rng.below(2) as u32;
                CmdKind::Reassign { request, old_attempt, worker: node, selection: evidence(sm, rng) }
            }
            35..=59 => {
                // Claim up to two resources, usually at the version the state holds, sometimes stale.
                let ids: Vec<ResourceId> = sm.resources.keys().copied().collect();
                let mut items = Vec::new();
                for _ in 0..rng.below(3) {
                    if ids.is_empty() {
                        break;
                    }
                    let id = ids[rng.below(ids.len() as u64) as usize];
                    let version = sm.resources[&id].version - rng.below(5) / 4;
                    if !items.iter().any(|it: &PlanItem| it.resource == id) {
                        items.push(PlanItem { resource: id, version, kind: ResourceKind::Pump, zone: 3, eta: 1 });
                    }
                }
                let attempt = sm.requests.get(&request).map_or(1, |r| r.attempt) - rng.below(4) as u32 / 3;
                CmdKind::Complete { request, attempt, plan: Plan { items, ..Plan::default() } }
            }
            60..=69 => {
                let items = sm.resources.values().filter_map(|r| (rng.below(2) == 0).then(|| (r.id, r.version - rng.below(4) / 3))).collect();
                CmdKind::ExpireLeases { items }
            }
            70..=84 => {
                let spec = ResourceSpec { owner: 1, kind: ResourceKind::ALL[rng.below(10) as usize], quantity: 1, zone: 3, ttl_ms: 500 + rng.below(5_000) };
                CmdKind::OfferResource { request: RequestId { client: 50, seq: rng.below(60) }, spec }
            }
            85..=86 => CmdKind::MarkIneligible { node },
            87..=88 => CmdKind::MarkEligible { node },
            // Directory-mode records: attempts up, down or repeated, plans equal or not.
            89..=91 => {
                let attempt = sm.requests.get(&request).map_or(1, |r| r.attempt) + rng.below(3) as u32;
                CmdKind::Started { request, attempt: attempt.saturating_sub(1).max(1), worker: node, incident: incident() }
            }
            92..=93 => {
                let attempt = sm.requests.get(&request).map_or(1, |r| r.attempt);
                let actions = vec![Action::Dispatch; rng.below(3) as usize];
                CmdKind::Taken { request, attempt, worker: node, plan: Plan { priority: rng.below(2) as u32, actions, ..Plan::default() }, claimed: vec![] }
            }
            // Presumed abort (D150): of the current plan mostly, sometimes of another.
            94 => {
                let (attempt, worker) = sm.requests.get(&request).map_or((1, node), |r| (r.attempt, r.worker));
                CmdKind::Aborted { request, attempt: attempt + rng.below(3) as u32 / 2, worker: if rng.below(4) == 0 { node } else { worker } }
            }
            95 => CmdKind::FaultInject { fault_id: ts, victim: node, duration_ms: 1_000 },
            96..=97 => CmdKind::SetConfig(SharedConfig {
                version: sm.config.version + rng.below(2) as u32,
                lease_ms: 100 + rng.below(3) * 400,
                bucket_micros: rng.below(3) as u32 * 25_000,
                // Mostly the static policy, so that most assignments in the stream stay valid.
                policy: [Policy::StaticId, Policy::StaticId, Policy::StaticId, Policy::Random, Policy::Metric][rng.below(5) as usize],
                ..SharedConfig::default()
            }),
            98..=99 => CmdKind::Gc { before_ms: ts.saturating_sub(rng.below(2_000)) },
            // Claims, conflicts and the Reconciling state (design log D131-D134): contests on a few items with
            // ids that go up, down or repeat, closes that come before their opens, and task claims.
            100..=105 => {
                let losers = (0..1 + rng.below(2)).map(|_| random_party(rng)).collect();
                CmdKind::MarkReconciling { item: random_item(sm, rng), id: ContestId { epoch: 1, n: rng.below(6) }, holder: random_party(rng), losers, by: request }
            }
            106..=109 => CmdKind::ResolveReconciling { item: random_item(sm, rng), id: ContestId { epoch: 1, n: rng.below(6) }, how: Resolution::Withdrawn, by: request },
            110..=118 => CmdKind::ClaimTask { task: random_task(sm, rng), party: random_party(rng), acted: rng.below(2) == 0 },
            _ => CmdKind::ReleaseTask { task: random_task(sm, rng), party: random_party(rng), by: request },
        };
        Command { origin: 1 + rng.below(3) as NodeId, seq: ts, ts_ms: ts, kind }
    }

    fn random_party(rng: &mut crate::util::SplitMix64) -> Party {
        Party { request: RequestId { client: 1 + rng.below(3), seq: rng.below(40) }, claimer: Claimer::Client(rng.below(3)) }
    }

    /// Usually a task of an incident whose plan is recorded, sometimes one that does not exist.
    fn random_task(sm: &StateMachine, rng: &mut crate::util::SplitMix64) -> TaskRef {
        let planned: Vec<RequestId> = sm.requests.iter().filter(|(_, r)| r.done.is_some()).map(|(id, _)| *id).collect();
        let incident = if planned.is_empty() || rng.below(8) == 0 { RequestId { client: 1 + rng.below(3), seq: rng.below(40) } } else { planned[rng.below(planned.len() as u64) as usize] };
        TaskRef { incident, index: rng.below(3) as u32 }
    }

    fn random_item(sm: &StateMachine, rng: &mut crate::util::SplitMix64) -> Contested {
        if rng.below(3) == 0 {
            Contested::Task(random_task(sm, rng))
        } else {
            Contested::Resource(ResourceRef { owner: 40 + rng.below(2), item: rng.below(2) as u32 })
        }
    }

    /// Everything that makes up the replicated state, except counters of how often something was refused.
    fn core(sm: &StateMachine) -> impl PartialEq + std::fmt::Debug {
        (
            sm.config.clone(),
            sm.eligible.clone(),
            sm.pending_fault,
            sm.incidents.clone(),
            sm.resources.clone(),
            sm.requests.clone(),
            sm.open.clone(),
            (sm.offers.clone(), sm.next_resource, sm.zone_load.clone(), sm.hazard.clone()),
            (sm.reconciling.clone(), sm.reconciled.clone(), sm.tasks.clone(), sm.task_settled.clone()),
            sm.aborted.clone(),
        )
    }

    #[test]
    fn replicas_that_apply_the_same_log_hold_the_same_state() {
        for seed in 0..20 {
            let mut rng = crate::util::SplitMix64::new(seed);
            let (mut a, mut b) = (machine(), machine());
            let mut restored: Option<StateMachine> = None;
            let mut effective = 0;
            for index in 1..=1_500u64 {
                let c = random_command(&a, &mut rng, 1_000 + index * 37);
                let (ra, rb) = (a.apply(index, &c), b.apply(index, &c));
                assert_eq!(ra, rb, "seed {seed} index {index}: {c:?}");
                effective += (ra == Outcome::Ok) as u32;
                if let Some(r) = restored.as_mut() {
                    assert_eq!(r.apply(index, &c), ra);
                }
                if index == 700 {
                    // A third replica starts from a snapshot taken here and applies only the rest.
                    restored = Some(StateMachine::restore(&a.snapshot()));
                }
            }
            assert!(effective > 400, "seed {seed}: the stream must exercise the state, only {effective} commands took effect");
            assert_eq!(a.hash(), b.hash(), "seed {seed}");
            assert_eq!(a.hash(), restored.unwrap().hash(), "seed {seed}: snapshot plus the rest of the log");
        }
    }

    #[test]
    fn applying_any_command_twice_changes_nothing_more() {
        for seed in 100..120 {
            let mut rng = crate::util::SplitMix64::new(seed);
            let (mut once, mut twice) = (machine(), machine());
            let mut index = 0;
            for step in 1..=1_500u64 {
                let c = random_command(&once, &mut rng, 1_000 + step * 37);
                once.apply(step, &c);
                // A retried command reaches the log a second time, right away or a little later.
                index += 1;
                twice.apply(index, &c);
                index += 1;
                let again = twice.apply(index, &c);
                assert_eq!(core(&once), core(&twice), "seed {seed} step {step}: {c:?} repeated gave {again:?}");
            }
        }
    }
}
