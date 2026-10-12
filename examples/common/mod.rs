//! Shared by the examples that need a running cloud: three peers in this process, talking to
//! each other over TCP on loopback, exactly as `rm-node` processes would on three machines.

#![allow(dead_code)]

use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{status, Client, ClientConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle};
use rescuemesh::types::*;

pub struct LocalCloud {
    pub addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl LocalCloud {
    /// Start three peers on free loopback ports with empty data directories, and wait until they
    /// have elected a coordinator and are ready to take work.
    pub async fn start(name: &str) -> LocalCloud {
        let dir = std::env::temp_dir().join(format!("rescuemesh-example-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port"));
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let mut handles = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
            let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
            // An example does not need to survive a power cut, and fsync dominates the run time.
            cfg.fsync = false;
            handles.push(node::start(cfg, listener).expect("node starts"));
        }
        let cloud = LocalCloud { addrs, handles, dir };
        cloud.wait_until("all three peers to be ready", |st| st.len() == 3 && st.iter().all(|s| s.ready && s.leader.is_some())).await;
        cloud
    }

    /// The status of every peer that answers (the control channel works even while a peer is silent).
    pub async fn statuses(&self) -> Vec<NodeStatus> {
        let mut all = Vec::new();
        for a in &self.addrs {
            if let Some(s) = status(a).await {
                all.push(s);
            }
        }
        all
    }

    /// Poll the peers' status until `cond` holds, for at most 20 seconds.
    pub async fn wait_until(&self, what: &str, cond: impl Fn(&[NodeStatus]) -> bool) -> Vec<NodeStatus> {
        for _ in 0..400 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("gave up waiting for {what}");
    }

    /// Wait until no work is open and every peer has applied the same log position, then say
    /// whether their state fingerprints agree.
    pub async fn replicas_agree(&self) -> bool {
        let st =
            self.wait_until("the replicas to settle", |st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.requests_open == 0 && s.applied == st[0].applied)).await;
        st.iter().all(|s| s.state_hash == st[0].state_hash)
    }

    /// The client middleware: one handle, connected to all three peers.
    pub fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 20_000 })
    }

    /// Offer `n` synthetic resources of every kind, spread over the campus.
    pub async fn offer_resources(&self, client: &Client, n: u64) {
        for i in 0..n {
            let spec = ResourceSpec { owner: 1, kind: ResourceKind::ALL[(i % 10) as usize], quantity: 1 + (i % 3) as u32, zone: (i * 37 % 256) as ZoneId, ttl_ms: 600_000 };
            client.request(RequestId { client: 9_000, seq: i }, ClientOp::OfferResource(spec)).await.expect("offer accepted");
        }
    }

    pub async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A synthetic incident; `n` varies category, place and severity.
pub fn incident(n: u64) -> IncidentSpec {
    IncidentSpec {
        reporter: 1,
        category: Category::ALL[(n % 7) as usize],
        zone: (n * 13 % 256) as ZoneId,
        severity: 1 + (n % 5) as u8,
        created_ms: rescuemesh::util::now_ms(),
        ttl_ms: 60_000,
    }
}

pub fn role_line(s: &NodeStatus) -> String {
    let state = if s.silent {
        "SILENT"
    } else if s.ready {
        "ready"
    } else {
        "catching up"
    };
    format!("node {}  {:<9} term {}  coordinator {:?}  applied {:>4}  eligible {:?}  {state}", s.id, s.role, s.term, s.leader, s.applied, s.eligible)
}
