//! Actual TCP/IPC/planner observations, with an exact-ID sampling filter.
use rescuemesh::{
    client::{status, Client, ClientConfig},
    node::{self, NodeConfig},
    types::*,
};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_native_request_is_correlated_across_transport_ipc_planning_and_reply() {
    let dir = std::env::temp_dir().join(format!("rescuemesh-trace-it-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::env::set_var("RM_TRACE_DIR", dir.join("trace"));
    std::env::set_var("RM_TRACE_REQUEST", "501:1");
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    let mut nodes = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = i as u8 + 1;
        let peers = (1..=3).filter(|n| *n != id).map(|n| (n, addrs[n as usize - 1].clone())).collect();
        let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
        cfg.fsync = false;
        nodes.push(node::start(cfg, listener).unwrap());
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut ready = 0;
        for a in &addrs {
            if status(a).await.is_some_and(|s| s.ready && s.eligible.len() == 3) {
                ready += 1;
            }
        }
        if ready == 3 {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "cluster readiness");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let client = Client::connect(&addrs, ClientConfig::default());
    let id = RequestId { client: 501, seq: 1 };
    let op = ClientOp::SubmitIncident(IncidentSpec { reporter: 501, category: Category::Flooding, zone: 1, severity: 3, created_ms: rescuemesh::util::now_ms(), ttl_ms: 60000 });
    let reply = client.request(id, op).await.unwrap();
    assert!(matches!(reply.result, OpResult::Plan { .. }));
    let other = RequestId { client: 501, seq: 2 };
    client.request(other, ClientOp::GetStatus(id)).await.unwrap();
    assert!(rescuemesh::trace::flush(Duration::from_secs(2)));
    let mut events = Vec::new();
    for file in std::fs::read_dir(dir.join("trace")).unwrap().flatten() {
        if file.path().extension().is_some_and(|e| e == "jsonl") {
            events.extend(std::fs::read_to_string(file.path()).unwrap().lines().map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()));
        }
    }
    assert!(!events.is_empty());
    assert!(events.iter().all(|e| e["request"] == "501:1"));
    for stage in [
        "middleware.request",
        "middleware.complete",
        "tcp.client_buffered",
        "tcp.server_decoded",
        "ipc.node_queued",
        "ipc.node_dequeued",
        "ipc.planner_queued",
        "planner.start",
        "planner.finish",
        "agreement.applied",
        "ipc.reply_queued",
        "tcp.reply_dequeued",
        "tcp.response_decoded",
    ] {
        assert!(events.iter().any(|e| e["stage"] == stage), "missing observed stage {stage}");
    }
    let seqs: std::collections::HashSet<_> = events.iter().map(|e| e["seq"].as_u64().unwrap()).collect();
    assert_eq!(seqs.len(), events.len(), "unique event identities under concurrent writers");
    let stamp = |stage| events.iter().find(|e| e["stage"] == stage).unwrap()["mono_ns"].as_u64().unwrap();
    assert!(stamp("middleware.complete") >= stamp("middleware.request"));
    for node in nodes {
        node.shutdown().await;
    }
    std::fs::remove_dir_all(dir).unwrap();
}
