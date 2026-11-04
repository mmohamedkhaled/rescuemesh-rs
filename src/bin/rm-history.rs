//! Small, fully journaled client histories for independent semantic checks.
//! All invocations and observations use one recorder's monotonic clock.
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, Client, ClientConfig};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args};
use serde_json::{json, Value};

struct Recorder {
    start: Instant,
    clock_id: String,
    next: u64,
    file: BufWriter<File>,
}
impl Recorder {
    fn event(&mut self, mut value: Value) {
        value["clock_id"] = json!(self.clock_id);
        value["time_ns"] = json!(self.start.elapsed().as_nanos() as u64);
        writeln!(self.file, "{value}").expect("history journal write failed");
        self.file.flush().expect("history journal flush failed");
    }
    fn invoke(&mut self, key: RequestId, request_id: RequestId, kind: &str, input: &ClientOp) -> u64 {
        let id = self.next;
        self.next += 1;
        // The complete serialized payload is retained, so duplicate-input
        // comparisons do not depend on a truncated hash.
        self.event(json!({"type":"invoke","op_id":id,"key":format!("{}:{}",key.client,key.seq),"request_id":request_id,
                          "kind":kind,"input_hash":serde_json::to_string(input).unwrap(),"input":input}));
        id
    }
}

async fn observe(recorder: Arc<Mutex<Recorder>>, client: Client, key: RequestId, id: RequestId, op: ClientOp) -> bool {
    let kind = if matches!(op, ClientOp::GetStatus(_)) { "read" } else { "submit" };
    let ident = recorder.lock().unwrap().invoke(key, id, kind, &op);
    match client.request(id, op).await {
        Ok(reply) => {
            let mut value = match &reply.result {
                OpResult::Plan { worker, attempt, .. } => json!({"completed":true,"worker":worker,"attempt":attempt}),
                OpResult::Status(RequestState::Completed { worker, attempt }) => json!({"completed":true,"worker":worker,"attempt":attempt}),
                OpResult::Status(_) => json!({"completed":false}),
                _ => panic!("history driver only models incident submissions and status reads"),
            };
            value["result"] = serde_json::to_value(&reply.result).unwrap();
            recorder.lock().unwrap().event(json!({"type":"ok","op_id":ident,"value":value,"replied_by":reply.replied_by,"retries":reply.retries}));
            true
        }
        Err(error) => {
            recorder.lock().unwrap().event(json!({"type":"info","op_id":ident,"error":format!("{error:?}")}));
            false
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args = Args::from_env();
    if args.flag("help") {
        println!("rm-history --nodes a:p,b:p,c:p --out DIR [--keys 12] [--seed 1] [--fault none|silence|chaos] [--pause-for-restart]");
        return;
    }
    let nodes = args.list("nodes");
    assert_eq!(nodes.len(), 3, "three node addresses are required");
    let out = PathBuf::from(args.get("out").expect("--out required"));
    fs::create_dir_all(&out).unwrap();
    let file = File::options().write(true).create_new(true).open(out.join("history.jsonl")).expect("refusing to overwrite a history");
    let seed = args.num::<u64>("seed", 1);
    let keys = args.num::<u64>("keys", 12);
    assert!((1..=128).contains(&keys), "keys must be between 1 and 128");
    let fault = args.get("fault").unwrap_or("none").to_string();
    assert!(["none", "silence", "chaos"].contains(&fault.as_str()), "unknown fault");
    let deadline_ms = args.num::<u64>("deadline-ms", 10_000);
    assert!((100..=60_000).contains(&deadline_ms), "deadline must be between 100 and 60000ms");
    let cfg = ClientConfig { timeout_ms: 150, max_timeout_ms: 500, deadline_ms };
    let all = Client::connect(&nodes, cfg.clone());
    let multicast_reads = args.flag("multicast-reads");
    let readers: Vec<Client> = nodes.iter().map(|addr| if multicast_reads { all.clone() } else { Client::connect(&[addr.clone()], cfg.clone()) }).collect();
    let recorder = Arc::new(Mutex::new(Recorder { start: Instant::now(), clock_id: format!("{}-{}", now_ms(), std::process::id()), next: 0, file: BufWriter::new(file) }));
    fs::write(
        out.join("params.json"),
        serde_json::to_vec_pretty(&json!({"nodes":nodes,"seed":seed,"keys":keys,"fault":fault,"deadline_ms":deadline_ms,
        "read_routing":if multicast_reads {"multicast"} else {"single-peer"},
        "scope":"Incident completion register and duplicate full results, one monotonic recorder. Histories stay within the retention horizon."}))
        .unwrap(),
    )
    .unwrap();
    let mut failures = 0;
    let mut read_seq = 0;
    let mut requests = Vec::new();
    for i in 0..keys {
        let key = RequestId { client: 81_000 + seed, seq: i };
        let op = ClientOp::SubmitIncident(IncidentSpec {
            reporter: key.client,
            category: Category::ALL[(i % 7) as usize],
            zone: (i * 13 % 256) as ZoneId,
            severity: 1 + (i % 5) as u8,
            created_ms: now_ms(),
            ttl_ms: 600_000,
        });
        let before = RequestId { client: 82_000 + seed, seq: read_seq };
        read_seq += 1;
        failures += u64::from(!observe(recorder.clone(), readers[i as usize % 3].clone(), key, before, ClientOp::GetStatus(key)).await);
        let mut jobs = Vec::new();
        for _ in 0..2 {
            jobs.push(tokio::spawn(observe(recorder.clone(), all.clone(), key, key, op.clone())));
        }
        let read = RequestId { client: 82_000 + seed, seq: read_seq };
        read_seq += 1;
        jobs.push(tokio::spawn(observe(recorder.clone(), readers[(i as usize + 1) % 3].clone(), key, read, ClientOp::GetStatus(key))));
        if fault != "none" {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let request = if fault == "silence" { AdminReq::Silence { duration_ms: 300 } } else { AdminReq::Chaos { drop_permille: 200, dup_permille: 100, duration_ms: 300 } };
            let response = admin(&nodes[i as usize % 3], request).await;
            fs::write(out.join(format!("fault-{i:03}.json")), serde_json::to_vec(&json!({"node":i % 3 + 1,"response":format!("{response:?}")})).unwrap()).unwrap();
            assert!(matches!(response, Ok(AdminResp::Ok)), "fault was not acknowledged");
        }
        for job in jobs {
            failures += u64::from(!job.await.unwrap());
        }
        for reader in &readers {
            let id = RequestId { client: 82_000 + seed, seq: read_seq };
            read_seq += 1;
            failures += u64::from(!observe(recorder.clone(), reader.clone(), key, id, ClientOp::GetStatus(key)).await);
        }
        requests.push((key, op));
    }
    if args.flag("pause-for-restart") {
        fs::write(out.join("ready-for-restart.json"), serde_json::to_vec(&json!({"requests":requests.len(),"acknowledged_errors":failures})).unwrap()).unwrap();
        let until = Instant::now() + Duration::from_secs(120);
        while !out.join("resume-after-restart").exists() {
            assert!(Instant::now() < until, "external restart gate timed out");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for (key, op) in requests {
            // Fresh middleware has no in-memory duplicate/taken cache.
            failures += u64::from(!observe(recorder.clone(), Client::connect(&nodes, cfg.clone()), key, key, op).await);
            for addr in &nodes {
                let id = RequestId { client: 82_000 + seed, seq: read_seq };
                read_seq += 1;
                let destinations = if multicast_reads { nodes.clone() } else { vec![addr.clone()] };
                failures += u64::from(!observe(recorder.clone(), Client::connect(&destinations, cfg.clone()), key, id, ClientOp::GetStatus(key)).await);
            }
        }
    }
    fs::write(
        out.join("summary.json"),
        serde_json::to_vec_pretty(&json!({"operations":recorder.lock().unwrap().next,"request_errors":failures,
        "complete":true,"checker_required":true}))
        .unwrap(),
    )
    .unwrap();
}
