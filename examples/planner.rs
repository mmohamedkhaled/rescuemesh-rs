//! The response planner on its own: what a worker computes for one incident, how hazards on the
//! way change the answer, and how the `effort` setting turns into CPU time (the load knob the
//! experiments use).
//!
//!   cargo run --release --example planner

use std::time::Instant;

use rescuemesh::planner::{plan, requirements, ResView, World, WorldView, GRID_W, ZONES};
use rescuemesh::types::*;

fn main() {
    let world = World::new();
    // 300 free resources spread over the 16 x 16 campus grid.
    let resources: Vec<ResView> = (0..300u64)
        .map(|i| ResView { id: i + 1, kind: ResourceKind::ALL[(i % 10) as usize], zone: (i * 37 % ZONES as u64) as ZoneId, quantity: 1 + (i % 3) as u32, version: 1 })
        .collect();
    let mut view = WorldView { now_ms: 10_000, resources, hazard: vec![0; ZONES as usize], zone_load: vec![0; ZONES as usize] };

    let zone: ZoneId = 5 * GRID_W + 9;
    let incident = IncidentSpec { reporter: 1, category: Category::Flooding, zone, severity: 5, created_ms: 9_000, ttl_ms: 60_000 };
    let id = RequestId { client: 1, seq: 1 };
    println!("Flooding, severity 5, zone {zone} (row 5, column 9). It needs: {:?}", requirements(incident.category, incident.severity));

    let show = |title: &str, p: &Plan| {
        println!("\n{title}");
        println!("  priority {}, actions {:?}, unmet {:?}", p.priority, p.actions, p.unmet);
        for it in &p.items {
            println!("  {:?} #{} from zone {}, travel cost {}", it.kind, it.resource, it.zone, it.eta);
        }
        println!("  route of the nearest responder: {:?}", p.route);
    };
    let clear = plan(&world, &view, id, &incident, 300);
    show("Plan on a clear campus:", &clear);

    // Flooding and blocked roads around the incident make the links near them slower.
    for z in [zone - 1, zone + 1, zone - GRID_W, zone + GRID_W] {
        view.hazard[z as usize] = 3;
    }
    let blocked = plan(&world, &view, id, &incident, 300);
    show("The same incident with hazards in the four neighbouring zones:", &blocked);
    let total = |p: &Plan| p.items.iter().map(|it| it.eta).sum::<u32>();
    println!("\n  total travel cost of the responders: {} -> {}", total(&clear), total(&blocked));

    // The same inputs always give the same plan, on any peer.
    println!("  planned twice, identical: {}", plan(&world, &view, id, &incident, 300) == blocked);

    // Effort is the number of travel-time scenarios evaluated; the cost grows with it.
    println!("\nEffort (scenarios) and time per plan on this machine:");
    for effort in [10, 100, 300, 1_000, 3_000] {
        let t = Instant::now();
        let p = plan(&world, &view, id, &incident, effort);
        println!("  effort {effort:>5}: {:>8.2} ms  ({} scenarios)", t.elapsed().as_secs_f64() * 1e3, p.rounds);
    }

    // With nothing free, every need is unmet and the plan escalates.
    view.resources.clear();
    let empty = plan(&world, &view, id, &incident, 50);
    println!("\nWith no free resources: unmet {:?}, actions {:?}", empty.unmet, empty.actions);
}
