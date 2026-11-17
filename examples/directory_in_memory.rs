//! The directory on three servers and claims at a resource, in one process with a made-up clock and
//! a network that loses or reorders the messages we say. No cluster and no Paxos: each server applies
//! what reaches it, and a resource decides on its own who may use it.
//!
//!   cargo run --release --example directory_in_memory

use rescuemesh::directory::claim::{ClaimRound, ClaimTable, RoundConfig};
use rescuemesh::directory::msg::*;
use rescuemesh::directory::owner::Owner;
use rescuemesh::directory::{Applied, DirConfig, Directory};
use rescuemesh::types::{RequestId, ResourceKind};

struct Cloud {
    now: u64,
    servers: Vec<Directory>,
}

impl Cloud {
    /// Deliver one update to the servers listed (1 to 3); the others do not receive it now.
    fn send(&mut self, what: &str, u: &Update, to: &[usize]) {
        self.deliver(what, u, to, "(lost)");
    }

    fn deliver(&mut self, what: &str, u: &Update, to: &[usize], others: &str) {
        let results: Vec<String> = (1..=3).map(|s| if to.contains(&s) { format!("S{s} {:?}", self.servers[s - 1].apply(u, self.now)) } else { format!("S{s} {others}") }).collect();
        let (inc, version) = u.key();
        println!("  t={:>6} ms  {what} (incarnation {inc}, version {version}): {}", self.now, results.join(", "));
    }

    fn send_all(&mut self, what: &str, u: &Update) {
        self.send(what, u, &[1, 2, 3]);
    }

    fn expire(&mut self) {
        for s in self.servers.iter_mut() {
            s.expire(self.now);
        }
    }

    fn show(&self) {
        for (i, s) in self.servers.iter().enumerate() {
            let rows: Vec<String> = s
                .query(&Query::Online)
                .iter()
                .map(|r| {
                    let free = r.resources.iter().map(|it| if it.available { " free" } else { " taken" }).collect::<String>();
                    format!("{} zone {} v{}{free}", name(r.id), r.zone, r.version)
                })
                .collect();
            println!("                S{}: [{}]   hash {:016x}", i + 1, rows.join("; "), s.hash());
        }
    }
}

fn name(id: ClientId) -> String {
    if id < 7 {
        format!("U{id}")
    } else {
        format!("R{id}")
    }
}

fn row(id: ClientId, role: Role, zone: u16, kinds: &[ResourceKind]) -> Row {
    let resources: Vec<ResourceItem> = kinds.iter().enumerate().map(|(i, k)| ResourceItem { item: i as u32 + 1, kind: *k, quantity: 1, available: true }).collect();
    let caps = kinds.iter().fold(Caps::NONE, |c, k| c.with(Caps::kind(*k)));
    Row { id, incarnation: 1, version: 1, role, zone, caps, addr: format!("10.0.1.{id}:7100"), resources, subscribed: vec![] }
}

fn main() {
    let cfg = DirConfig::default();
    let hb = cfg.heartbeat_ms;
    let mut cloud = Cloud { now: 1_000, servers: (0..3).map(|_| Directory::new(cfg.clone(), 0)).collect() };
    println!("Heartbeat every {} ms, a row expires after {} ms of silence.\n", cfg.heartbeat_ms, cfg.expiry_ms);

    println!("1. Registration. Each client sends its own row to all three servers.");
    let mut u1 = Owner::new(row(1, Role::User, 3, &[]), 1_000, hb);
    let mut r7 = Owner::new(row(7, Role::Resource, 3, &[ResourceKind::Pump]), 1_000, hb);
    let mut r8 = Owner::new(row(8, Role::Resource, 5, &[ResourceKind::Medic]), 1_000, hb);
    for (n, o) in [("U1 registers", &mut u1), ("R7 registers", &mut r7), ("R8 registers", &mut r8)] {
        let u = o.poll(cloud.now).unwrap();
        cloud.send_all(n, &u);
    }
    cloud.show();

    println!("\n2. A lost update is repaired by the next heartbeat. R7 moves to zone 4; S2 does not receive it.");
    cloud.now = 1_500;
    r7.move_to(4);
    let v2 = r7.poll(cloud.now).unwrap();
    cloud.send("R7 moves to zone 4", &v2, &[1, 3]);
    cloud.show();
    cloud.now = 1_500 + hb;
    let heartbeat = r7.poll(cloud.now).unwrap();
    cloud.send_all("R7 heartbeat, the full row again", &heartbeat);
    println!("                All three tables match again: {}", cloud.servers.iter().all(|s| s.hash() == cloud.servers[0].hash()));

    println!("\n3. Reordering. U1 moves twice; S3 receives the second update before the first.");
    cloud.now = 4_000;
    u1.move_to(5);
    let first = u1.poll(cloud.now).unwrap();
    cloud.now += 1;
    u1.move_to(6);
    let second = u1.poll(cloud.now).unwrap();
    cloud.deliver("U1 moves to zone 6", &second, &[3], "(not yet)");
    cloud.deliver("U1 moves to zone 5", &first, &[1, 2, 3], "");
    cloud.deliver("U1 moves to zone 6", &second, &[1, 2], "(had it)");
    println!("                S3 kept version 3: the late version 2 is older, so it was ignored (rule 4).");

    println!("\n4. Queries are answered by any server from its own copy.");
    let pumps = Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: None };
    for (label, q) in [("is in zone 4", Query::InZone(4)), ("is in zone 6", Query::InZone(6)), ("has a pump", pumps)] {
        let answers: Vec<Vec<String>> = cloud.servers.iter().map(|s| s.query(&q).iter().map(|r| name(r.id)).collect()).collect();
        println!("                who {label}: S1 {:?}, S2 {:?}, S3 {:?}", answers[0], answers[1], answers[2]);
    }

    println!("\n5. Two claimers for one resource. U1 claims R7's pump directly; server S1 claims it for an incident.");
    let pump = ResourceRef { owner: 7, item: 1 };
    let mut table = ClaimTable::new(1_000, 60_000);
    let (incident, direct) = (RequestId { client: 1, seq: 9 }, RequestId { client: 1, seq: 10 });
    let (mut by_server, claim_s1) = ClaimRound::start(incident, 1, 1, Claimer::Server(1), &[pump], RoundConfig::default(), cloud.now);
    let (mut by_user, claim_u1) = ClaimRound::start(direct, 1, 1, Claimer::Client(1), &[pump], RoundConfig::default(), cloud.now);
    for (who, round, claims) in [("S1", &mut by_server, claim_s1), ("U1", &mut by_user, claim_u1)] {
        for c in claims {
            let answer = table.handle(&mut r7, &c, cloud.now).unwrap();
            match &answer {
                ClaimMsg::Granted { lease_ms, version, .. } => {
                    println!("  t={:>6} ms  {who} claims the pump: granted for {lease_ms} ms (R7's row is now version {version})", cloud.now)
                }
                ClaimMsg::Refused { reason, held_for_ms, .. } => println!("  t={:>6} ms  {who} claims the pump: refused, {reason:?} (held for {held_for_ms} ms)", cloud.now),
                _ => {}
            }
            round.on_answer(&answer);
        }
    }
    println!("                S1's round: {:?}; U1's round: {:?}. The resource is held by one request only.", by_server.state(), by_user.state());
    let shows_taken = r7.poll(cloud.now).unwrap();
    cloud.send_all("R7 publishes the pump as taken", &shows_taken);
    cloud.now += 300;
    for r in by_server.release_all() {
        table.handle(&mut r7, &r, cloud.now);
    }
    let shows_free = r7.poll(cloud.now).unwrap();
    cloud.send_all("S1 is done and releases; R7 publishes the pump as free", &shows_free);

    println!("\n6. Expiry. R8 sends a heartbeat, then stops without a word. Each server deletes its row 6 s after it last heard from it.");
    let last_heard = cloud.now;
    let last = r8.poll(cloud.now).unwrap();
    cloud.send_all("R8 heartbeat, its last", &last);
    while cloud.servers.iter().any(|s| s.get(8).is_some()) {
        cloud.now += 500;
        for o in [&mut u1, &mut r7] {
            if let Some(u) = o.poll(cloud.now) {
                for s in cloud.servers.iter_mut() {
                    s.apply(&u, cloud.now);
                }
            }
        }
        cloud.expire();
    }
    println!("  t={:>6} ms  R8's row is gone from all three servers, {} ms after they last heard from it", cloud.now, cloud.now - last_heard);

    println!("\n7. A returning server. S2 is silent for 10 s: it hears nothing, so its rows expire.");
    let silent_from = cloud.now;
    while cloud.now < silent_from + 10_000 {
        cloud.now += 500;
        for o in [&mut u1, &mut r7] {
            if let Some(u) = o.poll(cloud.now) {
                cloud.servers[0].apply(&u, cloud.now);
                cloud.servers[2].apply(&u, cloud.now);
            }
        }
        cloud.expire();
    }
    println!("  t={:>6} ms  S2 returns with {} rows; it asks S1 for its table", cloud.now, cloud.servers[1].len());
    let snapshot = cloud.servers[0].snapshot(cloud.now);
    let taken = cloud.servers[1].restore(&snapshot, cloud.now);
    println!(
        "                S2 took {taken} rows; same hash as S1: {}; counts as current: {} (it waits one heartbeat period, until t={} ms)",
        cloud.servers[1].hash() == cloud.servers[0].hash(),
        cloud.servers[1].is_settled(cloud.now),
        cloud.now + hb
    );

    println!("\n8. A delayed update from before a leave. U1 leaves; its last heartbeat arrives at S3 afterwards.");
    let before_leaving = u1.poll(cloud.now + hb).unwrap();
    cloud.now += hb;
    let leave = u1.leave();
    cloud.send_all("U1 leaves", &leave);
    let late = cloud.servers[2].apply(&before_leaving, cloud.now + 5);
    println!("                S3 gets the older heartbeat: {late:?}; U1 is back: {}", late != Applied::Old);
    cloud.show();
}
