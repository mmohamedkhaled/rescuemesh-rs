//! One RescueMesh cloud peer.
//!
//!   rm-node --id 1 --cluster 1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001 --data data/n1

use std::path::PathBuf;

use rescuemesh::node::{self, NodeConfig};
use rescuemesh::types::NodeId;
use rescuemesh::util::Args;

const USAGE: &str = "\
rm-node --id N --cluster 1=host:port,2=host:port,3=host:port [options]

  --data DIR             where the log and snapshots live (default data/node<N>)
  --listen ADDR          bind address (default: 0.0.0.0 on this node's cluster port)
  --workers N            planner threads (default 2)
  --no-fsync             do not fsync the log (faster, loses the durability guarantee)
  --election-min MS      election timeout range (default 150..300)
  --election-max MS
  --heartbeat MS         coordinator heartbeat period (default 50)
  --no-pre-vote          disable the pre-vote phase
  --no-check-quorum      disable coordinator step-down and vote stickiness
  --snapshot-every N     entries between snapshots (default 20000)
  --bid-window MS        wait for peers' bids (default 20)
  --assign-timeout MS    wait for an assignment to commit before re-bidding (default 250)
  --suspect-ms MS        silence before a peer is suspected (default 400)
  --system-cpu           measure machine-wide CPU instead of this process
  --events FILE          JSON-lines event log (default <data>/events.jsonl)
";

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    if args.has("help") || !args.has("id") || !args.has("cluster") {
        eprint!("{USAGE}");
        std::process::exit(2);
    }
    let id: NodeId = args.num("id", 0);
    let mut peers = Vec::new();
    let mut own = None;
    for item in args.list("cluster") {
        let Some((n, addr)) = item.split_once('=') else {
            eprintln!("bad --cluster entry: {item}");
            std::process::exit(2);
        };
        let n: NodeId = n.parse().expect("node id");
        if n == id {
            own = Some(addr.to_string());
        } else {
            peers.push((n, addr.to_string()));
        }
    }
    let own = own.unwrap_or_else(|| {
        eprintln!("--cluster does not contain node {id}");
        std::process::exit(2)
    });
    let port = own.rsplit(':').next().unwrap_or("7001");
    let listen = args.string("listen", &format!("0.0.0.0:{port}"));

    let data = PathBuf::from(args.string("data", &format!("data/node{id}")));
    let mut cfg = NodeConfig::new(id, peers, data.clone());
    cfg.fsync = !args.flag("no-fsync");
    cfg.workers = args.num("workers", cfg.workers);
    cfg.election_min_ms = args.num("election-min", cfg.election_min_ms);
    cfg.election_max_ms = args.num("election-max", cfg.election_max_ms);
    cfg.heartbeat_ms = args.num("heartbeat", cfg.heartbeat_ms);
    cfg.pre_vote = !args.flag("no-pre-vote");
    cfg.check_quorum = !args.flag("no-check-quorum");
    cfg.snapshot_every = args.num("snapshot-every", cfg.snapshot_every);
    cfg.bid_window_ms = args.num("bid-window", cfg.bid_window_ms);
    cfg.assign_timeout_ms = args.num("assign-timeout", cfg.assign_timeout_ms);
    cfg.suspect_ms = args.num("suspect-ms", cfg.suspect_ms);
    cfg.system_cpu = args.flag("system-cpu");
    cfg.event_log = Some(PathBuf::from(args.string("events", data.join("events.jsonl").to_str().unwrap())));

    let listener = match tokio::net::TcpListener::bind(&listen).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {listen}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("node {id} listening on {listen}, data in {}", data.display());
    let handle = node::start(cfg, listener).expect("node starts");
    handle.wait().await;
}
