//! Process-crash characterization of the persistent resource-owner API.
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rescuemesh::client::{Client, ClientConfig};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::types::{RequestId, ResourceKind};
use rescuemesh::util::Args;
use serde_json::{json, Value};

fn save(path: &Path, value: Value) {
    fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
}

async fn child(out: &Path, lease_ms: u64) {
    let host =
        ClientHost::start_persistent("127.0.0.1:0", None, Client::connect(&[], ClientConfig::default()), HostConfig { lease_ms, ..HostConfig::default() }, &out.join("state"))
            .await
            .unwrap();
    if host.is_empty() {
        host.add(Row {
            id: 40,
            incarnation: 1,
            version: 1,
            role: Role::Resource,
            zone: 0,
            caps: Caps::kind(ResourceKind::Pump),
            addr: String::new(),
            resources: vec![ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true }],
            subscribed: Vec::new(),
        });
    }
    save(&out.join("ready.json"), json!({"address":host.addr(),"incarnation":host.row(40).unwrap().incarnation}));
    std::future::pending::<()>().await;
}

struct OwnerProcess(Child);
impl Drop for OwnerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start(out: &Path, lease_ms: u64) -> (OwnerProcess, Value) {
    let ready = out.join("ready.json");
    let _ = fs::remove_file(&ready);
    let log = File::options().create(true).append(true).open(out.join("owner.log")).unwrap();
    let p = Command::new(std::env::current_exe().unwrap())
        .args(["--child", "--out"])
        .arg(out)
        .args(["--lease-ms", &lease_ms.to_string()])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut p = OwnerProcess(p);
    let until = Instant::now() + Duration::from_secs(10);
    while !ready.exists() {
        assert!(p.0.try_wait().unwrap().is_none(), "owner exited before readiness; inspect owner.log");
        assert!(Instant::now() < until, "owner readiness timed out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The child writes the complete small JSON before the process is used.
    let record = loop {
        match serde_json::from_slice::<Value>(&fs::read(&ready).unwrap()) {
            Ok(value) => break value,
            Err(_) if Instant::now() < until => tokio::time::sleep(Duration::from_millis(5)).await,
            Err(e) => panic!("invalid readiness record: {e}"),
        }
    };
    (p, record)
}

async fn claim(address: &str, seq: u64) -> DirectClaim {
    DirectClaim::run(seq, RequestId { client: seq, seq: 1 }, 1, &[(ResourceRef { owner: 40, item: 0 }, address.to_string())], RoundConfig { retry_ms: 20, tries: 3 }).await
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args = Args::from_env();
    if args.flag("help") {
        println!("rm-owner-check --out DIR");
        return;
    }
    let out = PathBuf::from(args.get("out").expect("--out required"));
    if args.flag("child") {
        child(&out, args.num("lease-ms", 5_000u64)).await;
        return;
    }
    fs::create_dir(&out).expect("refusing to overwrite owner-crash evidence");
    let (owner, first) = start(&out, 5_000).await;
    let held = claim(first["address"].as_str().unwrap(), 1).await;
    assert!(held.holds_all(), "initial grant was not received");
    save(&out.join("before-crash.json"), first.clone());
    // Child::kill is an abrupt process kill; no Rust cleanup or leave occurs.
    drop(owner);
    let (owner, recovered) = start(&out, 10).await;
    assert!(recovered["incarnation"].as_u64() > first["incarnation"].as_u64());
    let refused = claim(recovered["address"].as_str().unwrap(), 2).await;
    assert_eq!(refused.round.state(), RoundState::Failed);
    assert!(!refused.round.refusals().is_empty(), "recovered owner must actively refuse an overlapping grant");
    assert!(held.holds_all(), "the first consumer still has a valid lease at the overlapping claim");
    save(&out.join("after-crash.json"), recovered.clone());
    tokio::time::sleep(Duration::from_millis(5_100)).await;
    let next = claim(recovered["address"].as_str().unwrap(), 2).await;
    assert_eq!(next.round.state(), RoundState::Held, "owner should recover availability after conservative expiry");
    if args.flag("inject-io-failure") {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let gate = PathBuf::from(std::env::var("RM_IO_FAULT_GATE").expect("scoped fault gate required"));
        fs::write(&gate, "enabled").unwrap();
        let failed = claim(recovered["address"].as_str().unwrap(), 3).await;
        assert_eq!(failed.round.state(), RoundState::Failed);
        assert!(failed.round.refusals().is_empty(), "storage failure must return no grant or synthetic successful response");
        let log = fs::read_to_string(std::env::var("RM_IO_FAULT_LOG").expect("fault log required")).expect("no actual fault delivery evidence");
        assert!(!log.trim().is_empty(), "fault injector did not intercept a matching storage operation");
        fs::remove_file(gate).unwrap();
        save(
            &out.join("io-fault-verification.json"),
            json!({"status":"passed","no_grant_after_storage_error":true,
            "injected_events":log.lines().count(),"operation":std::env::var("RM_IO_FAULT_OP").unwrap(),"errno":std::env::var("RM_IO_FAULT_ERRNO").unwrap()}),
        );
    }
    drop(owner);
    save(
        &out.join("verification.json"),
        json!({"status":"passed","abrupt_process_restart":true,
        "old_valid_lease_prevented_overlapping_grant":true,"smaller_new_lease_did_not_shorten_old_hold":true,
        "availability_after_conservative_expiry":true,"scope":"Real child-process kill and persistent owner recovery. Not a physical power cut or external actuator fencing."}),
    );
    println!("persistent resource-owner process-crash check passed");
}
