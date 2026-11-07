//! The request path, end to end: start a three-peer cloud, offer resources, report an incident,
//! and read the response plan that one elected peer computed and all three agreed on.
//!
//!   cargo run --release --example quickstart

mod common;

use std::collections::BTreeMap;

use common::{incident, role_line, LocalCloud};
use rescuemesh::types::*;

#[tokio::main]
async fn main() {
    let cloud = LocalCloud::start("quickstart").await;
    println!("Three peers are up. There is no coordinator: any peer proposes to the shared log, and every slot is agreed by a majority:");
    for s in cloud.statuses().await {
        println!("  {}", role_line(&s));
    }

    // The client is connected to all three peers. It never names one of them.
    let client = cloud.client();
    cloud.offer_resources(&client, 60).await;
    println!("\n60 resources offered.");

    // Report one incident. The request ID is chosen before the first send and never changes.
    let id = RequestId { client: 42, seq: 1 };
    let spec = IncidentSpec { reporter: 42, category: Category::Flooding, zone: 100, severity: 4, created_ms: rescuemesh::util::now_ms(), ttl_ms: 60_000 };
    let reply = client.request(id, ClientOp::SubmitIncident(spec.clone())).await.expect("the cloud answers");
    let OpResult::Plan { plan, worker, attempt } = &reply.result else { panic!("an incident is answered with a plan") };
    println!("\nIncident {id}: flooding in zone 100, severity 4");
    println!("  elected worker: node {worker} (attempt {attempt}); first answer came from node {} after {:.1} ms", reply.replied_by, reply.latency_us as f64 / 1e3);
    println!("  priority {}; actions {:?}", plan.priority, plan.actions);
    for it in &plan.items {
        println!("  assigned {:?} #{} from zone {} (travel cost {}), read at version {}", it.kind, it.resource, it.zone, it.eta, it.version);
    }
    println!("  route of the nearest responder: {:?}", plan.route);
    println!("  unmet needs: {:?}", plan.unmet);

    // Sending the same request again (as a client does after a timeout) returns the stored result.
    let again = client.request(id, ClientOp::SubmitIncident(spec)).await.unwrap();
    let OpResult::Plan { plan: plan2, .. } = &again.result else { panic!() };
    println!("\nThe same request sent again returns the stored plan: {}", if plan2 == plan { "identical" } else { "DIFFERENT" });

    // A status query is answered after a no-op passes through the shared log: everything chosen
    // before the query arrived is applied by then, whichever peer answers.
    let state = client.request(RequestId { client: 42, seq: 2 }, ClientOp::GetStatus(id)).await.unwrap();
    println!("Authoritative status of {id}: {:?}", state.result);

    // More incidents: each one is a separate worker election, so the work spreads.
    let mut by_worker: BTreeMap<NodeId, u32> = BTreeMap::new();
    for n in 0..45 {
        let r = client.request(RequestId { client: 43, seq: n }, ClientOp::SubmitIncident(incident(n))).await.unwrap();
        if let OpResult::Plan { worker, .. } = r.result {
            *by_worker.entry(worker).or_default() += 1;
        }
    }
    println!("\n45 more incidents, one at a time. Plans computed per peer: {by_worker:?}");

    println!("\nAll replicas hold identical state: {}", cloud.replicas_agree().await);
    cloud.stop().await;
}
