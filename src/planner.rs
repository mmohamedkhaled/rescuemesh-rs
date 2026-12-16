//! The incident response planner: the computation a worker performs for each request.
//!
//! Given an incident and a snapshot of free resources, it produces a priority,
//! a resource assignment, a route and a list of actions. It is deterministic
//! (the same inputs always give the same plan) and its cost is tunable through
//! `effort`, which is what lets the experiments create a controlled CPU load.
//!
//! Method:
//!   1. Dijkstra over the campus zone graph from the incident, with edges near
//!      active hazards (flooding, blocked roads) made more expensive.
//!   2. Required resource kinds are derived from the incident category and severity.
//!   3. Minimum-cost matching (Hungarian algorithm) of required slots to nearby
//!      free resources.
//!   4. Steps 1 and 3 are repeated under `effort` perturbed travel-time
//!      scenarios; each slot takes the resource chosen most often, so the plan
//!      is robust to travel-time uncertainty rather than optimal for one guess.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::types::{Action, Category, IncidentSpec, Plan, PlanItem, RequestId, ResourceId, ResourceKind, ZoneId};
use crate::util::mix;

pub const GRID_W: u16 = 16;
pub const GRID_H: u16 = 16;
pub const ZONES: u16 = GRID_W * GRID_H;
const WORLD_SEED: u64 = 0x5E5C_0E4D_E5A1;
/// Candidates considered per required kind (nearest first).
const NEAREST_K: usize = 12;
const UNMET_COST: i64 = 1_000_000_000;

/// The synthetic campus: a grid of zones with weighted links between neighbours.
pub struct World {
    /// `adj[zone]` lists `(neighbour, base weight, edge id)`.
    adj: Vec<Vec<(ZoneId, u32, u32)>>,
}

impl World {
    pub fn new() -> Self {
        let mut adj = vec![Vec::new(); ZONES as usize];
        let mut edge = 0u32;
        for y in 0..GRID_H {
            for x in 0..GRID_W {
                let a = y * GRID_W + x;
                let mut link = |b: ZoneId, adj: &mut Vec<Vec<(ZoneId, u32, u32)>>| {
                    let w = 5 + (mix(WORLD_SEED ^ edge as u64) % 16) as u32;
                    adj[a as usize].push((b, w, edge));
                    adj[b as usize].push((a, w, edge));
                    edge += 1;
                };
                if x + 1 < GRID_W {
                    link(a + 1, &mut adj);
                }
                if y + 1 < GRID_H {
                    link(a + GRID_W, &mut adj);
                }
            }
        }
        World { adj }
    }

    /// Travel cost from `src` to every zone on the nominal map, with no hazards. Empty for a zone that
    /// is not on the map. Used to find the nearest free item for a peer that lost one (design log D176).
    pub fn travel_costs(&self, src: ZoneId) -> Vec<u32> {
        if src as usize >= self.adj.len() {
            return Vec::new();
        }
        self.dijkstra(src, &[], 0, None)
    }

    /// Shortest travel cost from `src` to every zone. `scenario` 0 is the nominal
    /// graph; any other value scales each link by a factor in [0.7, 1.3].
    fn dijkstra(&self, src: ZoneId, hazard: &[u16], scenario: u64, parent: Option<&mut Vec<ZoneId>>) -> Vec<u32> {
        let n = self.adj.len();
        let mut dist = vec![u32::MAX; n];
        let mut par = vec![src; n];
        let mut heap = BinaryHeap::new();
        dist[src as usize] = 0;
        heap.push(Reverse((0u32, src)));
        while let Some(Reverse((d, u))) = heap.pop() {
            if d > dist[u as usize] {
                continue;
            }
            for &(v, w, edge) in &self.adj[u as usize] {
                let mut w = w * 100;
                if scenario != 0 {
                    w = w / 100 * (70 + (mix(scenario ^ ((edge as u64) << 20)) % 61) as u32);
                }
                // A link that touches a hazard zone is slower in proportion to the hazard count.
                let hz = hazard.get(u as usize).copied().unwrap_or(0).max(hazard.get(v as usize).copied().unwrap_or(0));
                w *= 1 + hz.min(3) as u32;
                let nd = d + w;
                if nd < dist[v as usize] {
                    dist[v as usize] = nd;
                    par[v as usize] = u;
                    heap.push(Reverse((nd, v)));
                }
            }
        }
        if let Some(p) = parent {
            *p = par;
        }
        dist
    }
}

impl Default for World {
    fn default() -> Self {
        Self::new()
    }
}

/// A free resource as the planner sees it.
#[derive(Clone, Debug)]
pub struct ResView {
    pub id: ResourceId,
    pub kind: ResourceKind,
    pub zone: ZoneId,
    pub quantity: u32,
    pub version: u64,
}

/// The snapshot of replicated state a plan is computed against.
#[derive(Clone, Debug, Default)]
pub struct WorldView {
    pub now_ms: u64,
    pub resources: Vec<ResView>,
    /// Active hazard incidents per zone.
    pub hazard: Vec<u16>,
    /// Open incidents per zone.
    pub zone_load: Vec<u16>,
}

/// Resource kinds an incident needs; more severe incidents need more.
pub fn requirements(category: Category, severity: u8) -> Vec<ResourceKind> {
    use ResourceKind::*;
    let mut r = match category {
        Category::Medical => vec![Medic, FirstAidKit],
        Category::PowerOutage => vec![Electrician, Generator],
        Category::LabIncident => vec![HazmatKit, Technician],
        Category::Flooding => vec![Pump, Technician],
        Category::NetworkOutage => vec![NetworkKit, Technician],
        Category::BlockedRoad => vec![Security, Vehicle],
        Category::Technical => vec![Technician],
    };
    if severity >= 3 {
        r.push(match category {
            Category::Medical | Category::Flooding => Vehicle,
            Category::LabIncident => Medic,
            Category::PowerOutage | Category::NetworkOutage | Category::Technical => Technician,
            Category::BlockedRoad => Technician,
        });
    }
    if severity >= 5 {
        r.push(match category {
            Category::Medical => Medic,
            _ => Security,
        });
    }
    r
}

fn actions(category: Category, severity: u8, unmet: bool) -> Vec<Action> {
    let mut a = vec![Action::Dispatch];
    a.extend(match category {
        Category::Medical => vec![Action::Treat],
        Category::PowerOutage => vec![Action::RestorePower],
        Category::LabIncident => vec![Action::SecureArea, Action::Contain],
        Category::Flooding => vec![Action::SecureArea, Action::PumpWater],
        Category::NetworkOutage => vec![Action::RestoreNetwork],
        Category::BlockedRoad => vec![Action::SecureArea, Action::ClearRoad],
        Category::Technical => vec![Action::Repair],
    });
    if severity >= 4 {
        a.push(Action::Evacuate);
    }
    if unmet {
        a.push(Action::Escalate);
    }
    a
}

/// Priority score: severity dominates, then waiting time, local congestion and category.
pub fn priority(incident: &IncidentSpec, view: &WorldView) -> u32 {
    let age_s = view.now_ms.saturating_sub(incident.created_ms) / 1000;
    let congestion = view.zone_load.get((incident.zone % ZONES) as usize).copied().unwrap_or(0) as u32;
    let cat = match incident.category {
        Category::Medical => 9,
        Category::LabIncident => 8,
        Category::Flooding => 6,
        Category::PowerOutage => 5,
        Category::BlockedRoad => 4,
        Category::NetworkOutage => 3,
        Category::Technical => 2,
    };
    incident.severity.min(5) as u32 * 10_000 + age_s.min(600) as u32 * 10 + congestion.min(50) * 200 + cat * 100
}

/// Minimum-cost assignment of `n` rows to `m >= n` columns (Hungarian algorithm
/// with potentials, O(n^2 m)). Returns the column chosen for each row.
fn hungarian(cost: &[Vec<i64>]) -> Vec<usize> {
    let n = cost.len();
    if n == 0 {
        return Vec::new();
    }
    let m = cost[0].len();
    debug_assert!(m >= n);
    let inf = i64::MAX / 4;
    let (mut u, mut v) = (vec![0i64; n + 1], vec![0i64; m + 1]);
    let (mut p, mut way) = (vec![0usize; m + 1], vec![0usize; m + 1]);
    for i in 1..=n {
        p[0] = i;
        let mut j0 = 0;
        let mut minv = vec![inf; m + 1];
        let mut used = vec![false; m + 1];
        loop {
            used[j0] = true;
            let i0 = p[j0];
            let (mut delta, mut j1) = (inf, 0);
            for j in 1..=m {
                if !used[j] {
                    let cur = cost[i0 - 1][j - 1] - u[i0] - v[j];
                    if cur < minv[j] {
                        minv[j] = cur;
                        way[j] = j0;
                    }
                    if minv[j] < delta {
                        delta = minv[j];
                        j1 = j;
                    }
                }
            }
            for j in 0..=m {
                if used[j] {
                    u[p[j]] += delta;
                    v[j] -= delta;
                } else {
                    minv[j] -= delta;
                }
            }
            j0 = j1;
            if p[j0] == 0 {
                break;
            }
        }
        loop {
            let j1 = way[j0];
            p[j0] = p[j1];
            j0 = j1;
            if j0 == 0 {
                break;
            }
        }
    }
    let mut row_to_col = vec![0usize; n];
    for j in 1..=m {
        if p[j] != 0 {
            row_to_col[p[j] - 1] = j - 1;
        }
    }
    row_to_col
}

/// Compute the response plan for one incident.
pub fn plan(world: &World, view: &WorldView, request: RequestId, incident: &IncidentSpec, effort: u32) -> Plan {
    plan_until(world, view, request, incident, effort, &AtomicBool::new(false)).expect("not cancelled")
}

/// `plan`, but stopped early when `cancel` is set (design log D84-): `None` then. The flag is read once
/// per travel-time scenario, so a stop takes effect within one Dijkstra and one matching.
pub fn plan_until(world: &World, view: &WorldView, request: RequestId, incident: &IncidentSpec, effort: u32, cancel: &AtomicBool) -> Option<Plan> {
    let zone = incident.zone % ZONES;
    let slots = requirements(incident.category, incident.severity);
    crate::trace::event(request, "planner.priority", || {
        let severity = incident.severity.min(5) as u32 * 10_000;
        let age = (view.now_ms.saturating_sub(incident.created_ms)/1000).min(600) as u32 * 10;
        let congestion = (view.zone_load.get(zone as usize).copied().unwrap_or(0) as u32).min(50)*200;
        let total = priority(incident, view);
        serde_json::json!({"severity_term":severity,"age_term":age,"congestion_term":congestion,
            "category_term":total-severity-age-congestion,"priority":total,
            "formula":"priority = severity_term + age_term + congestion_term + category_term",
            "required_slots":slots.len(),"resources_in_snapshot":view.resources.len(),"effort":effort})
    });
    let mut parent = Vec::new();
    let base = world.dijkstra(zone, &view.hazard, 0, Some(&mut parent));

    // Candidate set: for each required kind, the nearest free resources.
    let mut cands: Vec<&ResView> = Vec::new();
    let mut kinds: Vec<ResourceKind> = slots.clone();
    kinds.sort();
    kinds.dedup();
    for kind in kinds {
        let mut of_kind: Vec<&ResView> = view.resources.iter().filter(|r| r.kind == kind).collect();
        of_kind.sort_by_key(|r| (base[(r.zone % ZONES) as usize], r.id));
        cands.extend(of_kind.into_iter().take(NEAREST_K));
    }

    let (n, m) = (slots.len(), cands.len());
    // One dummy column per slot guarantees a feasible matching; choosing it means "unmet".
    let cols = m + n;
    let mut votes = vec![vec![0u32; cols]; n];
    let mut eta_sum = vec![0u64; m];
    let seed = mix(request.client ^ mix(request.seq));
    let rounds = effort.max(1);
    for r in 0..rounds {
        if cancel.load(Ordering::Relaxed) {
            return None;
        }
        let dist = if r == 0 { base.clone() } else { world.dijkstra(zone, &view.hazard, mix(seed ^ r as u64) | 1, None) };
        let mut cost = vec![vec![UNMET_COST; cols]; n];
        for (j, c) in cands.iter().enumerate() {
            let d = dist[(c.zone % ZONES) as usize] as i64;
            eta_sum[j] += d as u64;
            // Prefer closer resources, and slightly prefer larger offers.
            let c_cost = d * 16 + 4_000 / c.quantity.max(1) as i64;
            for (i, s) in slots.iter().enumerate() {
                if *s == c.kind {
                    cost[i][j] = c_cost;
                }
            }
        }
        for (i, col) in hungarian(&cost).into_iter().enumerate() {
            votes[i][col] += 1;
        }
    }

    // Each slot takes its most frequently chosen resource that is still free.
    let mut taken = vec![false; m];
    let mut items = Vec::new();
    let mut unmet = Vec::new();
    for i in 0..n {
        let best = (0..m).filter(|&j| !taken[j] && votes[i][j] > 0).max_by_key(|&j| (votes[i][j], Reverse(eta_sum[j]), Reverse(cands[j].id)));
        match best {
            Some(j) => {
                taken[j] = true;
                let c = cands[j];
                items.push(PlanItem { resource: c.id, version: c.version, kind: c.kind, zone: c.zone, eta: (eta_sum[j] / rounds as u64 / 100) as u32 });
            }
            None => unmet.push(slots[i]),
        }
    }
    items.sort_by_key(|it| (it.eta, it.resource));

    // Route of the primary (nearest) responder, read from the nominal shortest-path tree.
    let mut route = Vec::new();
    if let Some(first) = items.first() {
        let mut z = first.zone % ZONES;
        route.push(z);
        while z != zone && route.len() < ZONES as usize {
            z = parent[z as usize];
            route.push(z);
        }
    }

    crate::trace::event(request, "planner.output", || serde_json::json!({"candidate_resources":cands.len(),
        "matched_items":items.len(),"route_zones":route.len(),"unmet_slots":unmet.len(),"rounds":rounds}));
    Some(Plan { priority: priority(incident, view), actions: actions(incident.category, incident.severity, !unmet.is_empty()), items, route, unmet, rounds })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(resources: Vec<ResView>) -> WorldView {
        WorldView { now_ms: 10_000, resources, hazard: vec![0; ZONES as usize], zone_load: vec![0; ZONES as usize] }
    }
    fn res(id: u64, kind: ResourceKind, zone: ZoneId) -> ResView {
        ResView { id, kind, zone, quantity: 1, version: 1 }
    }
    fn incident(category: Category, zone: ZoneId, severity: u8) -> IncidentSpec {
        IncidentSpec { reporter: 1, category, zone, severity, created_ms: 9_000, ttl_ms: 60_000 }
    }
    const RID: RequestId = RequestId { client: 7, seq: 1 };

    #[test]
    fn hungarian_finds_the_minimum() {
        let cost = vec![vec![4, 1, 3], vec![2, 0, 5], vec![3, 2, 2]];
        let a = hungarian(&cost);
        let total: i64 = a.iter().enumerate().map(|(i, j)| cost[i][*j]).sum();
        assert_eq!(total, 5);
        // Rectangular: two rows, three columns.
        let a = hungarian(&[vec![9, 2, 7], vec![6, 4, 3]]);
        assert_eq!(a, vec![1, 2]);
    }

    #[test]
    fn plan_is_deterministic() {
        let w = World::new();
        let v = view((0..200).map(|i| res(i, ResourceKind::ALL[(i % 10) as usize], (i * 37 % 256) as ZoneId)).collect());
        let inc = incident(Category::Medical, 100, 5);
        assert_eq!(plan(&w, &v, RID, &inc, 50), plan(&w, &v, RID, &inc, 50));
    }

    #[test]
    fn nearest_matching_resource_is_chosen() {
        let w = World::new();
        let v = view(vec![res(1, ResourceKind::Technician, 0), res(2, ResourceKind::Technician, 255), res(3, ResourceKind::Medic, 0)]);
        let p = plan(&w, &v, RID, &incident(Category::Technical, 1, 1), 20);
        assert_eq!(p.items.len(), 1);
        assert_eq!(p.items[0].resource, 1);
        assert!(p.unmet.is_empty());
        assert_eq!(p.route.first(), Some(&0));
        assert_eq!(p.route.last(), Some(&1));
    }

    #[test]
    fn missing_kinds_are_reported_and_escalated() {
        let w = World::new();
        let v = view(vec![res(1, ResourceKind::Medic, 5)]);
        let p = plan(&w, &v, RID, &incident(Category::Medical, 5, 2), 10);
        assert_eq!(p.items.len(), 1);
        assert_eq!(p.unmet, vec![ResourceKind::FirstAidKit]);
        assert!(p.actions.contains(&Action::Escalate));
    }

    #[test]
    fn one_resource_is_never_assigned_twice() {
        let w = World::new();
        // Severity 5 medical needs two medics; only one exists.
        let v = view(vec![res(1, ResourceKind::Medic, 5), res(2, ResourceKind::FirstAidKit, 5), res(3, ResourceKind::Vehicle, 6)]);
        let p = plan(&w, &v, RID, &incident(Category::Medical, 5, 5), 30);
        let mut ids: Vec<u64> = p.items.iter().map(|i| i.resource).collect();
        ids.dedup();
        assert_eq!(ids.len(), p.items.len());
        assert_eq!(p.unmet, vec![ResourceKind::Medic]);
    }

    /// Design log D84-: a plan another server has won is stopped while it runs.
    #[test]
    fn the_planner_returns_early_when_cancelled() {
        use std::sync::atomic::AtomicBool;
        let w = World::new();
        let v = view((0..200).map(|i| res(i, ResourceKind::ALL[(i % 10) as usize], (i * 37 % 256) as ZoneId)).collect());
        let inc = incident(Category::Medical, 100, 5);
        let started = std::time::Instant::now();
        assert!(plan_until(&w, &v, RID, &inc, 100_000, &AtomicBool::new(true)).is_none());
        assert!(started.elapsed() < std::time::Duration::from_millis(50), "stopped after {:?}", started.elapsed());
        // Not cancelled: the same plan as without the flag.
        assert_eq!(plan_until(&w, &v, RID, &inc, 20, &AtomicBool::new(false)), Some(plan(&w, &v, RID, &inc, 20)));
    }

    #[test]
    fn severity_dominates_priority() {
        let v = view(vec![]);
        assert!(priority(&incident(Category::Technical, 0, 5), &v) > priority(&incident(Category::Medical, 0, 4), &v));
    }

    #[test]
    fn hazards_change_travel_cost() {
        let w = World::new();
        let clear = w.dijkstra(0, &vec![0; ZONES as usize], 0, None);
        let mut hz = vec![0u16; ZONES as usize];
        hz[1] = 2;
        hz[GRID_W as usize] = 2;
        let blocked = w.dijkstra(0, &hz, 0, None);
        assert!(blocked[255] > clear[255]);
    }
}
