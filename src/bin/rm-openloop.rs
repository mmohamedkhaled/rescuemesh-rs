//! Independently paced arrivals. A slow reply never delays the next arrival.
//! Build with --cfg legacy_raft against the frozen historical Raft crate.
#![allow(unexpected_cfgs)]
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use rescuemesh::client::{Client, ClientConfig, ClientError};
use rescuemesh::planner::ZONES;
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args, SplitMix64};
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

#[derive(Clone, Serialize)]
struct Stage {
    name: String,
    rate_rps: u64,
    duration_ms: u64,
}
impl Stage {
    fn count(&self) -> u64 {
        self.rate_rps * self.duration_ms / 1000
    }
}

#[derive(Clone, Serialize)]
struct Params {
    journal_version: u8,
    nodes: Vec<String>,
    out: PathBuf,
    client_index: u64,
    clients: u64,
    stages: Vec<Stage>,
    max_inflight: usize,
    max_lag_us: u64,
    transports: usize,
    seed: u64,
    directory: bool,
    resource_clients: usize,
    claims_listen: String,
    claims_advertise: Option<String>,
    go_file: Option<PathBuf>,
    calibrate: bool,
    synthetic_latency_ms: u64,
    drain_ms: u64,
    /// "retry" (the middleware's default) or "fail": what a refused request does (design log D162).
    on_busy: String,
}

#[derive(Default)]
struct Counts {
    dispatched: AtomicU64,
    finished: AtomicU64,
    timed_out: AtomicU64,
    dropped: AtomicU64,
    active: AtomicU64,
    peak: AtomicU64,
}

struct Row {
    seq: u64,
    stage: usize,
    scheduled_us: u64,
    dispatch_us: i64,
    finished_us: u64,
    outcome: &'static str,
    retries: u32,
    worker: u8,
    attempt: u32,
    replied_by: u8,
    unmet: usize,
    severity: u8,
}

enum Trace {
    Started { seq: u64, stage: usize, scheduled_us: u64, dispatch_us: u64 },
    Finished(Row),
}

fn atomic_json(path: &Path, value: &impl Serialize) {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(value).unwrap()).unwrap();
    fs::rename(tmp, path).unwrap();
}

fn incident(rng: &mut SplitMix64, reporter: u64) -> IncidentSpec {
    let severity = match rng.below(100) {
        0..=39 => 1,
        40..=69 => 2,
        70..=86 => 3,
        87..=95 => 4,
        _ => 5,
    };
    IncidentSpec {
        reporter,
        category: Category::ALL[rng.below(Category::ALL.len() as u64) as usize],
        zone: rng.below(ZONES as u64) as ZoneId,
        severity,
        created_ms: now_ms(),
        ttl_ms: 30_000,
    }
}

#[cfg(not(legacy_raft))]
async fn directory(p: &Params, nonce: u64) -> Option<rescuemesh::directory::net::ClientHost> {
    use rescuemesh::directory::msg::{Caps, ResourceItem, Role, Row};
    use rescuemesh::directory::net::{ClientHost, HostConfig};
    if !p.directory || p.calibrate {
        return None;
    }
    let mut cfg = None;
    for address in &p.nodes {
        if let Some(s) = rescuemesh::client::status(address).await {
            cfg = s.config;
            if cfg.is_some() {
                break;
            }
        }
    }
    let cfg = cfg.expect("cluster configuration unavailable");
    let host = ClientHost::start(
        &p.claims_listen,
        p.claims_advertise.as_deref(),
        Client::connect(&p.nodes, ClientConfig::default()),
        HostConfig { heartbeat_ms: 2000, lease_ms: cfg.lease_ms, retain_ms: cfg.retain_ms, record_grants: false },
    )
    .await
    .expect("resource listener");
    let mut rng = SplitMix64::new(p.seed ^ 0xD1EC);
    // Match rm-load's resource-kind weights across cloud and directory modes.
    let kinds = [
        ResourceKind::Technician,
        ResourceKind::Technician,
        ResourceKind::Technician,
        ResourceKind::Technician,
        ResourceKind::Technician,
        ResourceKind::Technician,
        ResourceKind::Medic,
        ResourceKind::Medic,
        ResourceKind::Vehicle,
        ResourceKind::Vehicle,
        ResourceKind::Security,
        ResourceKind::Security,
        ResourceKind::FirstAidKit,
        ResourceKind::Electrician,
        ResourceKind::Generator,
        ResourceKind::Pump,
        ResourceKind::NetworkKit,
        ResourceKind::HazmatKit,
    ];
    let mut rows = Vec::new();
    for i in 0..p.resource_clients {
        let id = nonce | 0x8000_0000 | i as u64;
        let kind = kinds[rng.below(kinds.len() as u64) as usize];
        let _quantity = 1 + rng.below(4) as u32;
        let zone = rng.below(ZONES as u64) as ZoneId;
        rows.push(Row {
            id,
            incarnation: 1,
            version: 1,
            role: Role::Resource,
            zone,
            caps: Caps::kind(kind),
            addr: String::new(),
            subscribed: Vec::new(),
            resources: vec![ResourceItem { item: 0, kind, quantity: 1 + rng.below(4) as u32, available: true }],
        });
    }
    for i in 0..256 {
        rows.push(Row {
            id: nonce | i,
            incarnation: 1,
            version: 1,
            role: Role::User,
            zone: rng.below(ZONES as u64) as ZoneId,
            caps: Caps::NONE,
            addr: String::new(),
            subscribed: Vec::new(),
            resources: Vec::new(),
        });
    }
    let batch = (rows.len() + 19) / 20;
    for chunk in rows.chunks(batch.max(1)) {
        for row in chunk {
            host.add(row.clone());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Some(host)
}
#[cfg(legacy_raft)]
async fn directory(p: &Params, _nonce: u64) -> Option<()> {
    assert!(!p.directory, "historical Raft has no directory mode");
    None
}

fn parse() -> Params {
    let a = Args::from_env();
    if a.flag("help") {
        println!("rm-openloop --nodes IP:PORT,... --target-rps N --client-index 0 --clients 3 --out DIR [--go-file FILE] [--directory --resource-clients 1000 --claims-listen IP:PORT --claims-advertise IP:PORT] [--calibrate --synthetic-latency-ms 5] [--on-busy retry|fail]\nArrival rates are aggregate across all --clients; a strided schedule allocates exact slots. Defaults: baseline 100 rps/15s, target 20s, recovery 100 rps/120s, native deadline 60s, final drain 70s, max arrival lag 20ms.");
        std::process::exit(0);
    }
    let clients = a.num("clients", 3u64);
    let client_index = a.num("client-index", 0u64);
    let target = a.num("target-rps", 1000u64);
    let stages = vec![
        Stage { name: "baseline".into(), rate_rps: a.num("baseline-rps", 100u64), duration_ms: a.num("baseline-ms", 15_000u64) },
        Stage { name: "target".into(), rate_rps: target, duration_ms: a.num("load-ms", 20_000u64) },
        Stage { name: "recovery".into(), rate_rps: a.num("recovery-rps", 100u64), duration_ms: a.num("recovery-ms", 120_000u64) },
    ];
    let calibrate = a.flag("calibrate");
    let p = Params {
        journal_version: 1,
        nodes: a.get("nodes").unwrap_or("127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003").split(',').map(str::to_owned).collect(),
        out: PathBuf::from(a.get("out").unwrap_or("results/openloop")),
        client_index,
        clients,
        stages,
        max_inflight: a.num("max-inflight", 150_000usize),
        max_lag_us: a.num("max-lag-us", 20_000u64),
        transports: a.num("transports", 16usize),
        seed: a.num("seed", 1u64),
        directory: a.flag("directory"),
        resource_clients: a.num("resource-clients", 1000usize),
        claims_listen: a.get("claims-listen").unwrap_or("127.0.0.1:0").into(),
        claims_advertise: a.get("claims-advertise").map(str::to_owned),
        go_file: a.get("go-file").map(PathBuf::from),
        calibrate,
        synthetic_latency_ms: a.num("synthetic-latency-ms", 5u64),
        drain_ms: a.num("drain-ms", 70_000u64),
        on_busy: a.get("on-busy").unwrap_or("retry").into(),
    };
    assert!(p.on_busy == "retry" || p.on_busy == "fail", "--on-busy retry or fail");
    assert!(p.clients > 0 && p.clients <= 64 && p.client_index < p.clients, "invalid client allocation");
    assert!(p.transports > 0 && p.transports <= 128 && p.max_inflight > 0 && p.max_inflight <= 500_000, "invalid capacity settings");
    assert!(p.max_lag_us > 0 && p.max_lag_us <= 1_000_000, "invalid scheduling lag bound");
    assert!(p.stages.iter().all(|s| s.rate_rps > 0 && s.rate_rps <= 100_000 && s.duration_ms <= 600_000), "invalid stages");
    assert!(p.calibrate || p.drain_ms >= 70_000, "native trials require at least 70s final drain for requests and Take acknowledgements");
    assert!(p.drain_ms <= 180_000, "invalid drain");
    p
}

async fn run(p: Params) {
    fs::create_dir_all(&p.out).unwrap();
    atomic_json(&p.out.join("params.json"), &p);
    let nonce = ((p.seed & 0xFFFF_FFFF) << 32) | ((p.client_index + 1) << 24);
    let _host = directory(&p, nonce).await;
    let clients: Vec<Client> = if p.calibrate { Vec::new() } else { (0..p.transports).map(|_| Client::connect(&p.nodes, ClientConfig::default())).collect() };
    #[cfg(not(legacy_raft))]
    if p.on_busy == "fail" {
        clients.iter().for_each(|c| c.set_on_busy(rescuemesh::client::OnBusy::Fail));
    }
    if !p.calibrate {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    atomic_json(&p.out.join("ready.json"), &serde_json::json!({"ready_unix_ms":now_ms(),"client_index":p.client_index,"nonce":nonce}));
    let start_at = if let Some(path) = &p.go_file {
        loop {
            if let Ok(bytes) = fs::read(path) {
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                    if let Some(t) = v["start_unix_ms"].as_u64() {
                        break t;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    } else {
        now_ms() + 100
    };
    assert!(now_ms() <= start_at + 20, "start gate arrived too late");
    let anchor = Instant::now() + Duration::from_millis(start_at.saturating_sub(now_ms()));
    let total_ms: u64 = p.stages.iter().map(|s| s.duration_ms).sum();
    atomic_json(
        &p.out.join("run-start.json"),
        &serde_json::json!({"scheduled_start_unix_ms":start_at,"anchor_written_unix_ms":now_ms(),
        "client_index":p.client_index,"stages":p.stages,"total_scheduled_ms":total_ms,"native_deadline_ms":60_000,
        "observer_timeout_ms":70_000,"explicit_server_rejections_observable":cfg!(not(legacy_raft)),
        "rate_semantics":"unique application RPC starts; middleware multicasts to three peers and retries. Not a server-acceptance or wire-delivery count."}),
    );
    let (tx, rx) = mpsc::channel::<Trace>();
    let output = p.out.clone();
    let writer = std::thread::spawn(move || {
        let mut f = BufWriter::with_capacity(256 * 1024, File::create(output.join("requests.csv")).unwrap());
        writeln!(f, "seq,stage,scheduled_us,dispatch_us,finished_us,outcome,retries,worker,attempt,replied_by,unmet,severity").unwrap();
        let mut arrivals = BufWriter::with_capacity(32 * 1024, File::create(output.join("dispatches.csv")).unwrap());
        writeln!(arrivals, "seq,stage,scheduled_us,dispatch_us").unwrap();
        f.flush().unwrap();
        arrivals.flush().unwrap();
        let mut counts = BTreeMap::<String, u64>::new();
        let mut rows = 0u64;
        let mut events = 0u64;
        loop {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(Trace::Started { seq, stage, scheduled_us, dispatch_us }) => {
                    writeln!(arrivals, "{},{},{},{}", seq, stage, scheduled_us, dispatch_us).unwrap();
                }
                Ok(Trace::Finished(r)) => {
                    writeln!(
                        f,
                        "{},{},{},{},{},{},{},{},{},{},{},{}",
                        r.seq, r.stage, r.scheduled_us, r.dispatch_us, r.finished_us, r.outcome, r.retries, r.worker, r.attempt, r.replied_by, r.unmet, r.severity
                    )
                    .unwrap();
                    *counts.entry(r.outcome.into()).or_default() += 1;
                    rows += 1;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    f.flush().unwrap();
                    arrivals.flush().unwrap();
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            events += 1;
            if events % 128 == 0 {
                f.flush().unwrap();
                arrivals.flush().unwrap();
            }
        }
        f.flush().unwrap();
        arrivals.flush().unwrap();
        (rows, counts)
    });
    let counts = Arc::new(Counts::default());
    let sem = Arc::new(Semaphore::new(p.max_inflight));
    let sampler_counts = counts.clone();
    let sample_out = p.out.clone();
    let sample_clients = clients.clone();
    let sample_nodes = p.nodes.clone();
    let sample_index = p.client_index;
    let sample_calibrate = p.calibrate;
    let sampler = tokio::spawn(async move {
        let mut f = BufWriter::new(File::create(sample_out.join("client-timeline.csv")).unwrap());
        writeln!(f, "elapsed_ms,dispatched,finished,timed_out,generator_dropped,active,native_pending").unwrap();
        let mut nodes = BufWriter::new(File::create(sample_out.join("nodes-timeline.jsonl")).unwrap());
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if Instant::now() < anchor {
                continue;
            }
            let elapsed = anchor.elapsed().as_secs_f64() * 1000.;
            writeln!(
                f,
                "{:.3},{},{},{},{},{},{}",
                elapsed,
                sampler_counts.dispatched.load(Ordering::Relaxed),
                sampler_counts.finished.load(Ordering::Relaxed),
                sampler_counts.timed_out.load(Ordering::Relaxed),
                sampler_counts.dropped.load(Ordering::Relaxed),
                sampler_counts.active.load(Ordering::Relaxed),
                sample_clients.iter().map(Client::pending).sum::<usize>()
            )
            .unwrap();
            f.flush().unwrap();
            if sample_index == 0 && !sample_calibrate {
                // Sample avoids the full state fingerprint. Missing responses remain null.
                let mut samples = Vec::new();
                for address in &sample_nodes {
                    let value = tokio::time::timeout(Duration::from_millis(800), rescuemesh::client::admin(address, AdminReq::Sample)).await;
                    samples.push(match value {
                        Ok(Ok(AdminResp::Status(s))) => serde_json::to_value(*s).unwrap(),
                        _ => serde_json::Value::Null,
                    });
                }
                writeln!(nodes, "{}", serde_json::json!({"elapsed_ms":elapsed,"observed_elapsed_ms":anchor.elapsed().as_secs_f64()*1000.,"nodes":samples})).unwrap();
                nodes.flush().unwrap();
            }
        }
    });
    let mut tasks = JoinSet::new();
    let mut stage_base_us = 0u64;
    let mut seq_base = 0u64;
    for (stage_index, stage) in p.stages.iter().enumerate() {
        let mut slot = p.client_index;
        while slot < stage.count() {
            while let Some(result) = tasks.try_join_next() {
                result.expect("request task panic");
            }
            let scheduled_us = stage_base_us + slot * 1_000_000 / stage.rate_rps;
            let due = anchor + Duration::from_micros(scheduled_us);
            if Instant::now() < due {
                tokio::time::sleep_until(due.into()).await;
            }
            let now = anchor.elapsed().as_micros() as u64;
            let seq = seq_base + slot;
            let permit = sem.clone().try_acquire_owned();
            let drop_reason = if now > scheduled_us + p.max_lag_us {
                Some("generator_late")
            } else if permit.is_err() {
                Some("generator_inflight_limit")
            } else {
                None
            };
            if let Some(reason) = drop_reason {
                counts.dropped.fetch_add(1, Ordering::Relaxed);
                tx.send(Trace::Finished(Row {
                    seq,
                    stage: stage_index,
                    scheduled_us,
                    dispatch_us: -1,
                    finished_us: now,
                    outcome: reason,
                    retries: 0,
                    worker: 0,
                    attempt: 0,
                    replied_by: 0,
                    unmet: 0,
                    severity: 0,
                }))
                .unwrap();
            } else {
                let permit = permit.unwrap();
                let tx = tx.clone();
                let counts = counts.clone();
                let (seed, max_lag_us, synthetic_latency_ms) = (p.seed, p.max_lag_us, p.synthetic_latency_ms);
                let client = if p.calibrate { None } else { Some(clients[(slot / p.clients) as usize % clients.len()].clone()) };
                tasks.spawn(async move {
                    let _permit = permit;
                    let dispatch = anchor.elapsed().as_micros() as u64;
                    let mut row = Row {
                        seq,
                        stage: stage_index,
                        scheduled_us,
                        dispatch_us: dispatch as i64,
                        finished_us: dispatch,
                        outcome: "ok",
                        retries: 0,
                        worker: 0,
                        attempt: 0,
                        replied_by: 0,
                        unmet: 0,
                        severity: 0,
                    };
                    if dispatch > scheduled_us + max_lag_us {
                        row.dispatch_us = -1;
                        row.outcome = "generator_task_late";
                        counts.dropped.fetch_add(1, Ordering::Relaxed);
                    } else {
                        tx.send(Trace::Started { seq, stage: stage_index, scheduled_us, dispatch_us: dispatch }).unwrap();
                        counts.dispatched.fetch_add(1, Ordering::Relaxed);
                        let active = counts.active.fetch_add(1, Ordering::Relaxed) + 1;
                        counts.peak.fetch_max(active, Ordering::Relaxed);
                        if let Some(client) = client {
                            let mut rng = SplitMix64::new(seed ^ seq.wrapping_mul(1_000_003));
                            let user = nonce | (seq % 256);
                            let spec = incident(&mut rng, user);
                            row.severity = spec.severity;
                            let op = ClientOp::SubmitIncident(spec);
                            match tokio::time::timeout(Duration::from_secs(70), client.request(RequestId { client: user, seq }, op)).await {
                                Ok(Ok(reply)) => {
                                    row.retries = reply.retries;
                                    row.replied_by = reply.replied_by;
                                    match reply.result {
                                        OpResult::Plan { plan, worker, attempt } => {
                                            row.unmet = plan.unmet.len();
                                            row.worker = worker;
                                            row.attempt = attempt;
                                        }
                                        _ => row.outcome = "unexpected_response",
                                    }
                                }
                                Ok(Err(ClientError::Timeout { retries })) => {
                                    row.outcome = "request_timeout";
                                    row.retries = retries;
                                    counts.timed_out.fetch_add(1, Ordering::Relaxed);
                                }
                                // The service said that it has no room (design log D162).
                                #[cfg(not(legacy_raft))]
                                Ok(Err(ClientError::Busy { retries, .. })) => {
                                    row.outcome = "busy";
                                    row.retries = retries;
                                }
                                Err(_) => {
                                    row.outcome = "observer_deadline_overrun";
                                    counts.timed_out.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        } else {
                            tokio::time::sleep(Duration::from_millis(synthetic_latency_ms)).await;
                            row.outcome = "calibration_ok";
                        }
                        counts.active.fetch_sub(1, Ordering::Relaxed);
                        counts.finished.fetch_add(1, Ordering::Relaxed);
                    }
                    row.finished_us = anchor.elapsed().as_micros() as u64;
                    tx.send(Trace::Finished(row)).unwrap();
                });
            }
            slot += p.clients;
        }
        seq_base += stage.count();
        stage_base_us += stage.duration_ms * 1000;
    }
    while let Some(result) = tasks.join_next().await {
        result.expect("request task panic");
    }
    tokio::time::sleep_until((anchor + Duration::from_millis(total_ms + p.drain_ms)).into()).await;
    sampler.abort();
    let _ = sampler.await;
    drop(tx);
    let (rows, outcomes) = writer.join().expect("CSV writer panic");
    #[cfg(not(legacy_raft))]
    let take_unacked = Some(clients.iter().map(Client::take_unacked).sum::<u64>());
    #[cfg(legacy_raft)]
    let take_unacked: Option<u64> = None;
    #[cfg(not(legacy_raft))]
    let busy_answers = Some(clients.iter().map(Client::busy_answers).sum::<u64>());
    #[cfg(legacy_raft)]
    let busy_answers: Option<u64> = None;
    atomic_json(
        &p.out.join("summary.json"),
        &serde_json::json!({"rows":rows,"outcomes":outcomes,"dispatched":counts.dispatched.load(Ordering::Relaxed),
        "generator_dropped":counts.dropped.load(Ordering::Relaxed),"timed_out":counts.timed_out.load(Ordering::Relaxed),"peak_inflight":counts.peak.load(Ordering::Relaxed),
        "take_unacked":take_unacked,"duplicates":clients.iter().map(Client::duplicates).sum::<u64>(),"finished_elapsed_ms":anchor.elapsed().as_secs_f64()*1000.,
        "explicit_server_rejections":busy_answers,"rejection_note":"Busy answers received, one per server that had no room (design log D162); null for the historical Raft build, whose protocol has none. Replica rejected-command counters have different semantics."}),
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    run(parse()).await;
    #[cfg(not(legacy_raft))]
    if !rescuemesh::trace::flush(Duration::from_secs(2)) { eprintln!("request trace flush timed out; retained trace may be incomplete"); }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strided_arrivals_preserve_aggregate_rate_without_rounding() {
        for rate in [1000, 2000, 5000, 10000, 20000] {
            let stage = Stage { name: "target".into(), rate_rps: rate, duration_ms: 20_000 };
            let mut all = Vec::new();
            for client in 0..3 {
                all.extend((client..stage.count()).step_by(3));
            }
            all.sort_unstable();
            assert_eq!(all, (0..rate * 20).collect::<Vec<_>>());
        }
    }
}
