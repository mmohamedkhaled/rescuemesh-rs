//! Server failure and recovery: a peer goes silent under load. There is no coordinator to
//! replace: the other two keep choosing slots of the shared log between them, mark the silent
//! peer ineligible, give its open work to someone else, and every request is still answered
//! exactly once. Then the peer returns, catches up, and is let back in.
//!
//!   cargo run --release --example failover

mod common;

use std::time::{Duration, Instant};

use common::{incident, role_line, LocalCloud};
use rescuemesh::client::admin;
use rescuemesh::types::*;

#[tokio::main]
async fn main() {
    let cloud = LocalCloud::start("failover").await;
    let client = cloud.client();
    cloud.offer_resources(&client, 100).await;
    // Any peer will do; silence the one with the most work, as `rm-load --silence-node worker` does.
    let victim = cloud.statuses().await.iter().max_by_key(|s| s.queue_len).map_or(1, |s| s.id);

    // Eight users in a closed loop, 50 requests each.
    let started = Instant::now();
    let mut users = Vec::new();
    for u in 0..8u64 {
        let client = client.clone();
        users.push(tokio::spawn(async move {
            let mut log = Vec::new();
            for seq in 0..50 {
                let r = client.request(RequestId { client: 100 + u, seq }, ClientOp::SubmitIncident(incident(seq + u))).await.expect("answered despite the failure");
                let OpResult::Plan { worker, attempt, .. } = r.result else { panic!() };
                log.push((r.latency_us, r.retries, worker, attempt));
            }
            log
        }));
    }

    // While they run, the peer stops answering peers and clients for 2.5 s.
    tokio::time::sleep(Duration::from_millis(100)).await;
    admin(&cloud.addrs[victim as usize - 1], AdminReq::Silence { duration_ms: 2_500 }).await.unwrap();
    println!("\n+{:>5} ms  node {victim} goes silent for 2500 ms (no coordinator: nothing has to be elected)", started.elapsed().as_millis());

    cloud.wait_until("the silent peer to be marked ineligible", |st| st.iter().any(|s| !s.silent && !s.eligible.contains(&victim))).await;
    println!("+{:>5} ms  node {victim} is marked ineligible; its open requests are offered again", started.elapsed().as_millis());
    for s in cloud.statuses().await {
        println!("            {}", role_line(&s));
    }

    let mut all = Vec::new();
    for u in users {
        all.extend(u.await.unwrap());
    }
    let worst = all.iter().map(|r| r.0).max().unwrap() as f64 / 1e3;
    println!("+{:>5} ms  all {} requests answered; slowest {worst:.0} ms", started.elapsed().as_millis(), all.len());
    println!(
        "            re-sent by the client: {}; finished as a later attempt on another peer: {}",
        all.iter().filter(|r| r.1 > 0).count(),
        all.iter().filter(|r| r.3 > 1).count()
    );

    let st = cloud.wait_until("the silent peer to return", |st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.eligible.len() == 3)).await;
    let back = st.iter().find(|s| s.id == victim).unwrap();
    println!(
        "+{:>5} ms  node {victim} is back: caught up {} slots in {} ms and is eligible again",
        started.elapsed().as_millis(),
        back.last_recovery_entries,
        back.last_recovery_ms
    );

    let agree = cloud.replicas_agree().await;
    let st = cloud.statuses().await;
    let completed: u64 = st[0].completed_by_node.iter().map(|x| x.1).sum();
    println!("\nCompletions recorded: {completed} for {} requests (one each). Replicas identical: {agree}", all.len());
    cloud.stop().await;
}
