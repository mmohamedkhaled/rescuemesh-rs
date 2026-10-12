//! The replicated state machine on its own: two workers plan against the same snapshot and claim
//! the same resource; a replaced worker reports late; a command is applied twice. No network and
//! no clock: the state machine only sees commands, in log order.
//!
//!   cargo run --release --example conflicting_claims

use rescuemesh::planner::{self, World};
use rescuemesh::sm::StateMachine;
use rescuemesh::types::*;

fn main() {
    // Two replicas apply the same commands; at the end they must hold the same state.
    let mut sm = StateMachine::new(&[1, 2, 3]);
    let mut replica = StateMachine::new(&[1, 2, 3]);
    // The assignments below carry static-policy evidence, so both replicas run that policy.
    sm.config.policy = Policy::StaticId;
    replica.config.policy = Policy::StaticId;
    let mut index = 0;
    let mut apply = |sm: &mut StateMachine, replica: &mut StateMachine, ts_ms: u64, kind: CmdKind| -> Outcome {
        index += 1;
        let cmd = Command { origin: 1, seq: index, ts_ms, kind };
        replica.apply(index, &cmd);
        sm.apply(index, &cmd)
    };

    // One pump and two technicians near zone 20.
    for (seq, kind, zone) in [(1, ResourceKind::Pump, 21), (2, ResourceKind::Technician, 20), (3, ResourceKind::Technician, 36)] {
        let spec = ResourceSpec { owner: 7, kind, quantity: 1, zone, ttl_ms: 600_000 };
        apply(&mut sm, &mut replica, 1_000, CmdKind::OfferResource { request: RequestId { client: 7, seq }, spec });
    }

    // Two flooding incidents in the same zone, both assigned to node 3 (static policy evidence).
    let flood = IncidentSpec { reporter: 1, category: Category::Flooding, zone: 20, severity: 2, created_ms: 1_000, ttl_ms: 60_000 };
    let (a, b) = (RequestId { client: 1, seq: 1 }, RequestId { client: 2, seq: 1 });
    for r in [a, b] {
        let out = apply(&mut sm, &mut replica, 1_100, CmdKind::Assign { request: r, incident: flood.clone(), worker: 3, selection: Selection::StaticId });
        println!("Assign {r} to node 3: {out:?}");
    }

    // Both plans are computed against the same snapshot, so both want the only pump.
    let world = World::new();
    let view = sm.view(1_200, &|_| false);
    let plan_a = planner::plan(&world, &view, a, &flood, 50);
    let plan_b = planner::plan(&world, &view, b, &flood, 50);
    let names = |p: &Plan| p.items.iter().map(|it| format!("{:?}#{}@v{}", it.kind, it.resource, it.version)).collect::<Vec<_>>();
    println!("\nPlan for {a} claims {:?}", names(&plan_a));
    println!("Plan for {b} claims {:?}", names(&plan_b));

    // The log orders them. The first is accepted and leases its resources; the second is refused
    // because a resource it read has changed since.
    println!("\nComplete {a}: {:?}", apply(&mut sm, &mut replica, 1_300, CmdKind::Complete { request: a, attempt: 1, plan: plan_a.clone() }));
    println!("Complete {b}: {:?}   <- the deliberate conflict", apply(&mut sm, &mut replica, 1_301, CmdKind::Complete { request: b, attempt: 1, plan: plan_b }));

    // The losing worker plans again on fresh state: the pump is leased now, so that need is unmet.
    let fresh = planner::plan(&world, &sm.view(1_400, &|_| false), b, &flood, 50);
    println!("\nNew plan for {b} claims {:?}, unmet {:?}, actions {:?}", names(&fresh), fresh.unmet, fresh.actions);
    println!("Complete {b}: {:?}", apply(&mut sm, &mut replica, 1_400, CmdKind::Complete { request: b, attempt: 1, plan: fresh }));

    // A command that reaches the log twice (a retry) changes nothing the second time.
    println!("\nComplete {a} again: {:?}", apply(&mut sm, &mut replica, 1_500, CmdKind::Complete { request: a, attempt: 1, plan: plan_a }));

    // A lease is released only by an expiry that names the version it was granted at.
    let pump = sm.resources.values().find(|r| r.spec.kind == ResourceKind::Pump).unwrap();
    let (pump_id, leased_version) = (pump.id, pump.version);
    apply(&mut sm, &mut replica, 2_500, CmdKind::ExpireLeases { items: vec![(pump_id, leased_version - 1)] });
    println!("\nExpire pump at an old version: lease still held = {}", sm.resources[&pump_id].lease.is_some());
    apply(&mut sm, &mut replica, 2_500, CmdKind::ExpireLeases { items: vec![(pump_id, leased_version)] });
    println!("Expire pump at the leased version: lease still held = {}", sm.resources[&pump_id].lease.is_some());

    // A worker that was replaced reports late: its attempt number is no longer current.
    let c = RequestId { client: 3, seq: 1 };
    apply(&mut sm, &mut replica, 3_000, CmdKind::Assign { request: c, incident: flood.clone(), worker: 3, selection: Selection::StaticId });
    apply(&mut sm, &mut replica, 3_500, CmdKind::MarkIneligible { node: 3 });
    println!(
        "\nNode 3 goes silent. Reassign {c} to node 2: {:?}",
        apply(&mut sm, &mut replica, 3_600, CmdKind::Reassign { request: c, old_attempt: 1, worker: 2, selection: Selection::StaticId })
    );
    println!("Late result from node 3 (attempt 1): {:?}", apply(&mut sm, &mut replica, 3_700, CmdKind::Complete { request: c, attempt: 1, plan: Plan::default() }));
    println!("Result from node 2 (attempt 2):      {:?}", apply(&mut sm, &mut replica, 3_800, CmdKind::Complete { request: c, attempt: 2, plan: Plan::default() }));

    println!("\nCounters: {} conflict(s), {} stale completion(s), {} reassignment(s)", sm.stats.conflicts, sm.stats.stale_completions, sm.stats.reassignments);
    println!("Both replicas hold the same state: {}", sm.hash() == replica.hash());
}
