//! One RescueMesh cloud peer.
//!
//!   rm-node --id 1 --cluster 1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001 --data data/n1

use std::path::PathBuf;

use rescuemesh::node::{self, NodeConfig, OverloadMode, RecordMode, ResourceSource};
use rescuemesh::types::NodeId;
use rescuemesh::util::Args;

const USAGE: &str = "\
rm-node --id N --cluster 1=host:port,2=host:port,3=host:port [options]

  --data DIR             where the log and snapshots live (default data/node<N>)
  --listen ADDR          bind address (default: 0.0.0.0 on this node's cluster port)
  --workers N            planner threads (default 2)
  --no-fsync             do not fsync the log (faster, loses the durability guarantee)
  --snapshot-every N     slots between snapshots (default 20000)
  --bid-window MS        wait for peers' bids (default 20)
  --assign-timeout MS    wait for an assignment to commit before re-bidding (default 250; cloud
                         mode only: in directory mode the winner starts at once)
  --suspect-ms MS        silence before a peer is suspected (default 400)
  --system-cpu           measure machine-wide CPU instead of this process
  --events FILE          JSON-lines event log (default <data>/events.jsonl)
  --resources SOURCE     where workers find resources: cloud (offered through the log, the
                         default) or directory (published by resource clients, claimed from them)
  --trace-every N        keep a trace of every N-th request for the live view (default 0: none)
  --dir-heartbeat-ms MS  how often clients re-send their directory row (default 2000)
  --dir-expiry-ms MS     a row is deleted after this long without a word (default 6000)
  --claim-margin-ms MS   directory mode: propose a plan only with this much of its leases left
                         (default 500; at most half the lease)
  --take-timeout-ms MS   directory mode: give up a plan the client has not taken this long after it
                         was sent (presumed abort, design log D150; default 2000, 0: never)
  --overload MODE        directory mode, a full planner queue (design log D162): reject (the default) says
                         so to the other servers, and to a client whose request nobody bids for; decline
                         tells the servers only; silent tells nobody (the build before D162)
  --record MODE          directory mode: background (the default) records Started and Taken in the
                         shared log, which nobody waits for; off records neither (for measurement)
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
    std::env::set_var("RM_TRACE_NODE", id.to_string());
    let mut cfg = NodeConfig::new(id, peers, data.clone());
    cfg.fsync = !args.flag("no-fsync");
    cfg.workers = args.num("workers", cfg.workers);
    for gone in ["election-min", "election-max", "heartbeat", "no-pre-vote", "no-check-quorum"] {
        if args.has(gone) {
            eprintln!("--{gone} belongs to the Raft build (tag raft-final); this build has no coordinator");
            std::process::exit(2);
        }
    }
    cfg.snapshot_every = args.num("snapshot-every", cfg.snapshot_every);
    cfg.bid_window_ms = args.num("bid-window", cfg.bid_window_ms);
    cfg.assign_timeout_ms = args.num("assign-timeout", cfg.assign_timeout_ms);
    cfg.suspect_ms = args.num("suspect-ms", cfg.suspect_ms);
    cfg.system_cpu = args.flag("system-cpu");
    cfg.resources = args.string("resources", "cloud").parse::<ResourceSource>().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    });
    cfg.trace_every = args.num("trace-every", cfg.trace_every);
    cfg.dir_heartbeat_ms = args.num("dir-heartbeat-ms", cfg.dir_heartbeat_ms);
    cfg.dir_expiry_ms = args.num("dir-expiry-ms", cfg.dir_expiry_ms);
    cfg.claim_margin_ms = args.num("claim-margin-ms", cfg.claim_margin_ms);
    cfg.take_timeout_ms = args.num("take-timeout-ms", cfg.take_timeout_ms);
    cfg.record = args.string("record", "background").parse::<RecordMode>().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    });
    cfg.overload = args.string("overload", cfg.overload.as_str()).parse::<OverloadMode>().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    });
    if cfg.dir_heartbeat_ms == 0 || cfg.dir_expiry_ms <= cfg.dir_heartbeat_ms {
        eprintln!("--dir-expiry-ms must be longer than --dir-heartbeat-ms, and both above 0");
        std::process::exit(2);
    }
    cfg.event_log = Some(PathBuf::from(args.string("events", data.join("events.jsonl").to_str().unwrap())));

    let listener = match tokio::net::TcpListener::bind(&listen).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {listen}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("node {id} listening on {listen}, data in {}, resources from the {}, record {}", data.display(), cfg.resources.as_str(), cfg.record.as_str());
    let handle = node::start(cfg, listener).expect("node starts");
    handle.wait().await;
}
