//! JSON-on-stdin adapter for the local dashboard. All operations use the existing Rust client,
//! transport, and replicated commands; the dashboard never bypasses consensus.
use std::io::{self, Read};

use rescuemesh::client::{admin, Client, ClientConfig};
use rescuemesh::types::*;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
struct Input {
    action: String,
    nodes: Vec<String>,
    node: Option<usize>,
    admin: Option<AdminReq>,
    id: Option<RequestId>,
    op: Option<ClientOp>,
    /// For `trace`: the position to read from on each node.
    after: Option<Vec<u64>>,
}

async fn statuses(nodes: &[String], full: bool) -> Vec<Option<Box<NodeStatus>>> {
    let mut tasks = Vec::new();
    for addr in nodes {
        let addr = addr.clone();
        tasks.push(tokio::spawn(async move {
            match admin(&addr, if full { AdminReq::Status } else { AdminReq::Sample }).await {
                Ok(AdminResp::Status(s)) => Some(s),
                _ => None,
            }
        }));
    }
    let mut out = Vec::new();
    for task in tasks {
        out.push(task.await.ok().flatten());
    }
    out
}

/// Trace events from each node. Request IDs go out as text: a client ID does not fit a JavaScript number.
async fn traces(nodes: &[String], after: Vec<u64>) -> Vec<Value> {
    let mut out = Vec::new();
    for (i, addr) in nodes.iter().enumerate() {
        let from = after.get(i).copied().unwrap_or(0);
        out.push(match admin(addr, AdminReq::Trace { after: from }).await {
            Ok(AdminResp::Trace { enabled, next, events }) => {
                let events: Vec<Value> = events.iter().map(|e| json!({"t": e.t_ms, "node": i + 1, "request": e.request.to_string(), "kind": e.kind})).collect();
                json!({"enabled": enabled, "next": next, "events": events})
            }
            _ => json!({"enabled": false, "next": from, "events": [], "unreachable": true}),
        });
    }
    out
}

async fn execute(input: Input) -> Result<Value, String> {
    if input.nodes.len() != 3 {
        return Err("exactly three cloud endpoints are required".into());
    }
    match input.action.as_str() {
        "sample" => Ok(json!({"nodes": statuses(&input.nodes, false).await})),
        "check" => {
            for _ in 0..40 {
                let nodes = statuses(&input.nodes, true).await;
                let valid: Vec<_> = nodes.iter().flatten().filter(|s| !s.silent && s.ready).collect();
                if valid.len() >= 2 && valid.iter().all(|s| s.applied == valid[0].applied) {
                    return Ok(json!({"consistent": valid.iter().all(|s| s.state_hash == valid[0].state_hash),
                        "compared": valid.len(), "all_three": valid.len() == 3, "nodes": nodes}));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err("replicas did not reach a common applied index; try after the workload settles".into())
        }
        "request" => {
            let id = input.id.ok_or("request ID required")?;
            let op = input.op.ok_or("operation required")?;
            let client = Client::connect(&input.nodes, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 15_000 });
            let reply = client.request(id, op).await.map_err(|e| format!("{e:?}"))?;
            Ok(json!({"id": id, "result": reply.result, "replied_by": reply.replied_by,
                "latency_ms": reply.latency_us as f64 / 1_000.0, "retries": reply.retries}))
        }
        "admin" => {
            let request = input.admin.ok_or("admin operation required")?;
            if let Some(node) = input.node {
                if !(1..=3).contains(&node) {
                    return Err("node must be 1, 2 or 3".into());
                }
                return match admin(&input.nodes[node - 1], request).await {
                    Ok(AdminResp::Ok) => Ok(json!({"ok": true})),
                    Ok(AdminResp::Err(e)) => Err(e),
                    other => Err(format!("control request failed: {other:?}")),
                };
            }
            let nodes = statuses(&input.nodes, false).await;
            let mut order: Vec<usize> = (0..3).collect();
            // Any caught-up peer can propose; ask those first.
            order.sort_by_key(|i| nodes[*i].as_ref().map_or(2, |s| if s.ready && !s.silent { 0 } else { 1 }));
            let mut last = "no available peer".to_string();
            for i in order {
                match admin(&input.nodes[i], request.clone()).await {
                    Ok(AdminResp::Ok) => return Ok(json!({"ok": true})),
                    Ok(AdminResp::Err(e)) => last = e,
                    e => last = format!("{e:?}"),
                }
            }
            Err(last)
        }
        // One call for the live view: every server's numbers and its new trace events.
        "live" => {
            let nodes = statuses(&input.nodes, false).await;
            let traces = traces(&input.nodes, input.after.unwrap_or_else(|| vec![0; 3])).await;
            Ok(json!({"nodes": nodes, "trace": traces}))
        }
        _ => Err("unknown bridge action".into()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut data = String::new();
    let result = io::stdin().read_to_string(&mut data).map_err(|e| e.to_string()).and_then(|_| serde_json::from_str::<Input>(&data).map_err(|e| e.to_string()));
    let result = match result {
        Ok(input) => execute(input).await,
        Err(e) => Err(e),
    };
    rescuemesh::trace::flush(std::time::Duration::from_secs(2));
    match result {
        Ok(value) => println!("{value}"),
        Err(error) => {
            println!("{}", json!({"error": error}));
            std::process::exit(1);
        }
    }
}
