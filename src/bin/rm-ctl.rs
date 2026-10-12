//! Control tool for a running cluster: inspect state, inject faults and load,
//! and change the shared configuration.

use std::time::Duration;

use rescuemesh::client::{admin, status};
use rescuemesh::types::*;
use rescuemesh::util::Args;

const USAGE: &str = "\
rm-ctl [--nodes a:p,b:p,c:p] <command>

  status                         one line per node
  watch [--interval MS]          repeat status
  check                          verify that caught-up nodes hold identical state
  json                           full status of every node as JSON
  silence --node N --ms D        node N ignores all traffic for D ms
  burn --node N --threads T --ms D   artificial CPU load on node N
  slow --node N --delay-ms X --ms D  node N takes X ms longer per plan for D ms
  fault [--victim N] [--ms D]    ask the peers to agree on a node to silence
  transfer --to N                the coordinator hands its role to node N (no failure involved)
  chaos --drop PCT --dup PCT --ms D  every node drops / duplicates that share of its peer messages for D ms
  config [--policy metric|static|random] [--effort N] [--bucket F] [--lease-ms N]
         [--weights q,c,d,s,b,r] [--work-timeout MS] [--max-queue N]
         [--fault-period MS] [--fault-max MS] [--retain-ms MS]
";

fn nodes(args: &Args) -> Vec<String> {
    let n = args.list("nodes");
    if n.is_empty() {
        vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into(), "127.0.0.1:7003".into()]
    } else {
        n
    }
}

fn pct(x: u32) -> String {
    format!("{:.2}", x as f64 / 1e6)
}

async fn print_status(addrs: &[String]) -> Vec<Option<NodeStatus>> {
    println!(
        "{:<4} {:<13} {:>5} {:>6} {:>9} {:>9} {:>6} {:<7} {:>5} {:>6}  {:<9} {:>9} {:>9}",
        "node", "role", "term", "leader", "commit", "applied", "queue", "state", "cost", "cpu", "eligible", "assigned", "done"
    );
    let mut all = Vec::new();
    for (i, a) in addrs.iter().enumerate() {
        let s = status(a).await;
        match &s {
            None => println!("{:<4} unreachable ({a})", i + 1),
            Some(s) => {
                let state = if s.silent {
                    "SILENT"
                } else if !s.ready {
                    "syncing"
                } else {
                    "ready"
                };
                let assigned = s.assigned_by_node.iter().find(|x| x.0 == s.id).map_or(0, |x| x.1);
                let done = s.completed_by_node.iter().find(|x| x.0 == s.id).map_or(0, |x| x.1);
                println!(
                    "{:<4} {:<13} {:>5} {:>6} {:>9} {:>9} {:>6} {:<7} {:>5} {:>6}  {:<9} {:>9} {:>9}",
                    s.id,
                    s.role,
                    s.term,
                    s.leader.map_or("-".to_string(), |l| l.to_string()),
                    s.commit,
                    s.applied,
                    s.queue_len,
                    state,
                    pct(s.cost),
                    pct(s.components[W_CPU]),
                    format!("{:?}", s.eligible),
                    assigned,
                    done
                );
            }
        }
        all.push(s);
    }
    all
}

fn target(args: &Args, addrs: &[String]) -> String {
    let n: usize = args.num("node", 0);
    if n == 0 || n > addrs.len() {
        eprintln!("--node must be between 1 and {}", addrs.len());
        std::process::exit(2);
    }
    addrs[n - 1].clone()
}

async fn send(addr: &str, req: AdminReq) {
    match admin(addr, req).await {
        Ok(AdminResp::Ok) => println!("ok"),
        Ok(AdminResp::Err(e)) => {
            eprintln!("refused: {e}");
            std::process::exit(1);
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("cannot reach {addr}: {e}");
            std::process::exit(1);
        }
    }
}

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    let addrs = nodes(&args);
    match args.positional.first().map(|s| s.as_str()) {
        Some("status") => {
            print_status(&addrs).await;
        }
        Some("watch") => loop {
            print_status(&addrs).await;
            println!();
            tokio::time::sleep(Duration::from_millis(args.num("interval", 1000))).await;
        },
        Some("json") => {
            let mut all = Vec::new();
            for a in &addrs {
                all.push(status(a).await);
            }
            println!("{}", serde_json::to_string_pretty(&all).unwrap());
        }
        Some("check") => {
            // Hashes are comparable only at the same applied index, so poll until the nodes line up.
            for _ in 0..50 {
                let mut st = Vec::new();
                for a in &addrs {
                    if let Some(s) = status(a).await {
                        if !s.silent {
                            st.push(s);
                        }
                    }
                }
                if st.len() >= 2 && st.iter().all(|s| s.applied == st[0].applied) {
                    let same = st.iter().all(|s| s.state_hash == st[0].state_hash);
                    for s in &st {
                        println!("node {} applied {} hash {:016x}", s.id, s.applied, s.state_hash);
                    }
                    println!("{}", if same { "CONSISTENT" } else { "DIVERGED" });
                    std::process::exit(if same { 0 } else { 1 });
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            eprintln!("nodes did not reach a common applied index (still under load?)");
            std::process::exit(1);
        }
        Some("silence") => send(&target(&args, &addrs), AdminReq::Silence { duration_ms: args.num("ms", 10_000) }).await,
        Some("burn") => send(&target(&args, &addrs), AdminReq::Burn { threads: args.num("threads", 4), duration_ms: args.num("ms", 20_000) }).await,
        Some("slow") => send(&target(&args, &addrs), AdminReq::Slow { delay_ms: args.num("delay-ms", 50), duration_ms: args.num("ms", 20_000) }).await,
        Some("chaos") => {
            let permille = |key: &str| (args.num::<f64>(key, 0.0).clamp(0.0, 100.0) * 10.0) as u32;
            for a in &addrs {
                send(a, AdminReq::Chaos { drop_permille: permille("drop"), dup_permille: permille("dup"), duration_ms: args.num("ms", 10_000) }).await;
            }
        }
        Some("fault") => {
            let victim = args.get("victim").map(|v| v.parse::<NodeId>().expect("victim id"));
            let duration_ms = args.get("ms").map(|v| v.parse::<u64>().expect("ms"));
            // A silent node accepts the request but cannot pass it on, so ask one that is not silent.
            let mut to = addrs[0].clone();
            for a in &addrs {
                if status(a).await.map_or(false, |s| !s.silent && s.leader.is_some()) {
                    to = a.clone();
                    break;
                }
            }
            send(&to, AdminReq::Fault { victim, duration_ms }).await
        }
        Some("transfer") => {
            let to: NodeId = args.num("to", 0);
            // Only the coordinator can hand its role over, so find it first.
            let mut leader = None;
            for a in &addrs {
                if let Some(s) = status(a).await {
                    if !s.silent && s.role == "leader" {
                        leader = Some(a.clone());
                    }
                }
            }
            match leader {
                Some(a) => send(&a, AdminReq::Transfer { to }).await,
                None => {
                    eprintln!("no coordinator found");
                    std::process::exit(1);
                }
            }
        }
        Some("config") => {
            let Some(current) = first_config(&addrs).await else {
                eprintln!("no node reachable");
                std::process::exit(1)
            };
            let cfg = apply_config_args(&args, current);
            println!("{}", serde_json::to_string_pretty(&cfg).unwrap());
            for a in &addrs {
                if let Ok(AdminResp::Ok) = admin(a, AdminReq::SetConfig(cfg.clone())).await {
                    println!("ok");
                    return;
                }
            }
            eprintln!("no node accepted the change");
            std::process::exit(1);
        }
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    }
}

async fn first_config(addrs: &[String]) -> Option<SharedConfig> {
    let mut best: Option<SharedConfig> = None;
    for a in addrs {
        if let Some(c) = status(a).await.and_then(|s| s.config) {
            if best.as_ref().map_or(true, |b| c.version > b.version) {
                best = Some(c);
            }
        }
    }
    best
}

fn apply_config_args(args: &Args, mut c: SharedConfig) -> SharedConfig {
    c.version += 1;
    if let Some(p) = args.get("policy") {
        c.policy = p.parse().unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(2)
        });
    }
    c.plan_effort = args.num("effort", c.plan_effort);
    if let Some(b) = args.get("bucket") {
        c.bucket_micros = (b.parse::<f64>().expect("bucket") * 1e6) as u32;
    }
    c.lease_ms = args.num("lease-ms", c.lease_ms);
    c.work_timeout_ms = args.num("work-timeout", c.work_timeout_ms);
    c.max_queue = args.num("max-queue", c.max_queue);
    c.fault_period_ms = args.num("fault-period", c.fault_period_ms);
    c.fault_max_ms = args.num("fault-max", c.fault_max_ms);
    c.retain_ms = args.num("retain-ms", c.retain_ms);
    let w = args.list("weights");
    if !w.is_empty() {
        if w.len() != 6 {
            eprintln!("--weights needs six values: queue,cpu,delay,service,io,reliability");
            std::process::exit(2);
        }
        for (i, x) in w.iter().enumerate() {
            c.weights[i] = x.parse().expect("weight");
        }
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Args {
        Args::parse(list.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn config_arguments_change_only_what_they_name() {
        let old = SharedConfig::default();
        let new = apply_config_args(&args(&["config", "--policy", "random", "--bucket", "0.1", "--weights", "250,100,50,500,50,50", "--fault-period", "30000"]), old.clone());
        assert_eq!(new.version, old.version + 1, "the cluster accepts only a higher version");
        assert_eq!((new.policy, new.bucket_micros, new.fault_period_ms), (Policy::Random, 100_000, 30_000));
        assert_eq!(new.weights, [250, 100, 50, 500, 50, 50]);
        assert!(new.validate().is_ok());
        // Everything not named keeps its value.
        let untouched =
            SharedConfig { version: old.version, policy: old.policy, bucket_micros: old.bucket_micros, weights: old.weights, fault_period_ms: old.fault_period_ms, ..new };
        assert_eq!(untouched, old);
        // With no option at all only the version moves.
        assert_eq!(apply_config_args(&args(&["config"]), old.clone()), SharedConfig { version: old.version + 1, ..old });
    }
}
