//! rm-p2pcheck: the lab test of the P2P link's promises across the client PCs (student 1, design log
//! D105; the core is `peer::check`).
//!
//! `run` hosts one client PC's peers, sends numbered messages to the other hosts' peers from `--t0-ms`
//! for `--send-s`, waits `--quiet-s`, and logs every send, ending and receipt under `--out`. The lab
//! script starts one per client PC with the same `--t0-ms`, injects the faults, and then runs `verify`
//! on the logs of all of them.
//!
//! Exit codes: `run` 0 when it ended on its own, 2 for bad arguments or an error; `verify` 0 when every
//! rule held, 1 when one did not, 2 for bad arguments or an error.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use rescuemesh::peer::bench::BenchConfig;
use rescuemesh::peer::check::{load_dir, load_faults, run_host, verify, CheckConfig, VerifyParams, VerifyReport, STALL_MS};
use rescuemesh::peer::net::TcpConfig;
use rescuemesh::util::Args;

const USAGE: &str = "usage:
  rm-p2pcheck run --servers A,B,C --host H --t0-ms T --out DIR [--hosts 3] [--peers 20] [--rate 5]
                  [--send-s 40] [--quiet-s 12] [--pause FROM_S:TO_S] [--app-cut AT_S:LEN_S,...]
                  [--zone-base 220] [--listen ADDR] [--advertise ADDR] [--local]
    --host H         this client PC, 1 to --hosts; its peers are in zone --zone-base + H
    --t0-ms T        when every host starts sending (epoch ms, the same on every host)
    --rate R         messages a second per peer, to the other hosts' peers in turn
    --pause A:B      no sends from A to B seconds after t0 (the idle-close scenario)
    --app-cut A:L    this process cuts itself off L seconds from A seconds after t0: the stand-in for
                     a network cut when tc needs a sudo the PC does not give
    --listen/--advertise  as rm-p2pbench: the other PCs reach these peers at the advertised address,
                     which must not be loopback or 0.0.0.0 unless --local (every host on one machine)
  rm-p2pcheck verify --dir RUN_DIR [--faults FILE] [--give-up-ms 6000] [--margin-ms 1000]
                  [--allow-duplicates] [--json OUT]
    --dir            the run's folder: one subfolder per host incarnation (meta.json, events.csv)
    --faults         host,kind,start_ms,end_ms lines: cut, stop and kill excuse sends near them, as do
                     the stalls a process records itself; loss, delay and server faults do not
    --allow-duplicates  the frozen-receiver run: duplicates are counted, not failures";

fn secs_pair(s: &str) -> Option<(u64, u64)> {
    let (a, b) = s.split_once(':')?;
    let ms = |x: &str| x.trim().parse::<f64>().ok().filter(|v| *v >= 0.0).map(|v| (v * 1_000.0) as u64);
    Some((ms(a)?, ms(b)?))
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::from_env();
    match args.positional.first().map(String::as_str) {
        Some("run") => run(&args).await,
        Some("verify") => verify_cmd(&args),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

async fn run(args: &Args) -> ExitCode {
    let servers = args.list("servers");
    let (Some(out), Some(t0)) = (args.get("out"), args.get("t0-ms").and_then(|t| t.parse::<u64>().ok())) else {
        eprintln!("rm-p2pcheck run: --out and --t0-ms are needed\n{USAGE}");
        return ExitCode::from(2);
    };
    if servers.is_empty() {
        eprintln!("rm-p2pcheck run: --servers is needed\n{USAGE}");
        return ExitCode::from(2);
    }
    let parse_pairs = |key: &str| -> Option<Vec<(u64, u64)>> { args.list(key).iter().map(|s| secs_pair(s)).collect() };
    let (Some(pauses), Some(cuts)) = (parse_pairs("pause"), parse_pairs("app-cut")) else {
        eprintln!("rm-p2pcheck run: --pause and --app-cut take FROM_S:TO_S and AT_S:LEN_S\n{USAGE}");
        return ExitCode::from(2);
    };
    let d = CheckConfig::default();
    let cfg = CheckConfig {
        host: args.num("host", 0),
        hosts: args.num("hosts", d.hosts),
        peers: args.num("peers", d.peers),
        rate: args.num("rate", d.rate),
        t0_ms: t0,
        send_ms: (args.num::<f64>("send-s", d.send_ms as f64 / 1_000.0) * 1_000.0) as u64,
        quiet_ms: (args.num::<f64>("quiet-s", d.quiet_ms as f64 / 1_000.0) * 1_000.0) as u64,
        pauses: pauses.into_iter().map(|(a, b)| (a, b.max(a))).collect(),
        app_cuts: cuts,
        zone_base: args.num("zone-base", d.zone_base),
        listen: args.string("listen", &d.listen),
        advertise: args.get("advertise").map(str::to_string),
        out: PathBuf::from(out),
        ..d
    };
    if let Err(why) = cfg.check() {
        eprintln!("rm-p2pcheck run: {why}\n{USAGE}");
        return ExitCode::from(2);
    }
    // The same rule as the bench's two-PC modes: the address in the rows must lead to this PC.
    if !args.flag("local") {
        let b = BenchConfig { listen: cfg.listen.clone(), advertise: cfg.advertise.clone(), ..BenchConfig::default() };
        if let Err(why) = b.check_remote() {
            eprintln!("rm-p2pcheck run: {why} (or --local, with every host on this machine)");
            return ExitCode::from(2);
        }
    }
    eprintln!("rm-p2pcheck: host {} of {}, {} peers at {}/s each, sending from {} for {} ms", cfg.host, cfg.hosts, cfg.peers, cfg.rate, cfg.t0_ms, cfg.send_ms);
    match run_host(&cfg, &servers).await {
        Ok(dir) => {
            println!("rm-p2pcheck: done, logs in {}", dir.display());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("rm-p2pcheck run: {e}");
            ExitCode::from(2)
        }
    }
}

fn verify_cmd(args: &Args) -> ExitCode {
    let Some(dir) = args.get("dir") else {
        eprintln!("rm-p2pcheck verify: --dir is needed\n{USAGE}");
        return ExitCode::from(2);
    };
    let incs = match load_dir(Path::new(dir)) {
        Ok(i) if !i.is_empty() => i,
        Ok(_) => {
            eprintln!("rm-p2pcheck verify: no host logs under {dir}");
            return ExitCode::from(2);
        }
        Err(e) => {
            eprintln!("rm-p2pcheck verify: {dir}: {e}");
            return ExitCode::from(2);
        }
    };
    let faults = match args.get("faults") {
        None => Vec::new(),
        Some(f) => match load_faults(Path::new(f)) {
            Ok(f) => f,
            Err(e) => {
                eprintln!("rm-p2pcheck verify: {f}: {e}");
                return ExitCode::from(2);
            }
        },
    };
    let p = VerifyParams {
        give_up_ms: args.num("give-up-ms", TcpConfig::default().timers.give_up_ms),
        margin_ms: args.num("margin-ms", VerifyParams::default().margin_ms),
        allow_duplicates: args.flag("allow-duplicates"),
    };
    let r = verify(&incs, &faults, &p);
    print_report(&r, faults.len());
    if let Some(path) = args.get("json") {
        let json = serde_json::to_string_pretty(&r).expect("the report serializes");
        if let Err(e) = std::fs::write(path, json) {
            eprintln!("rm-p2pcheck verify: writing {path}: {e}");
            return ExitCode::from(2);
        }
    }
    if r.pass {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn print_report(r: &VerifyReport, faults: usize) {
    let ms = |v: &[f64; 3]| format!("{:.1}/{:.1}/{:.1}", v[0], v[1], v[2]);
    println!("incarnations {} ({} killed), fault windows {faults}", r.incarnations, r.killed);
    println!("sends {}, delivered {}, gave up {}, no ending (killed) {}", r.sends, r.delivered, r.gave_up, r.no_ending);
    println!("had to be delivered (rule 3) {}, were {}", r.required, r.required_delivered);
    println!("received {}, duplicates {}, out of order {}", r.received, r.duplicates, r.reordered);
    if r.stalls > 0 {
        println!("stalls (a process that did not run for over {STALL_MS} ms; sends near them are excused): {}, {} ms in all", r.stalls, r.stalled_ms);
    }
    println!("latency send->delivered p50/p95/p99 ms: all {}, in faults {} ({} sends), outside {}", ms(&r.latency_ms), ms(&r.latency_in_faults_ms), r.delivered_in_faults, ms(&r.latency_outside_ms));
    let finds: Vec<String> = r.find_ms.iter().map(|(h, _, f)| format!("h{h}:{}", f.map_or("never".to_string(), |f| format!("{f}ms")))).collect();
    println!("partners found after: {}", finds.join(" "));
    for x in &r.resumes {
        println!("restart of host {}: first receipt after {:?} ms, first delivered after {:?} ms", x.host, x.first_received_ms, x.first_delivered_ms);
    }
    for (rule, n) in &r.violation_counts {
        println!("BROKEN {rule}: {n}");
    }
    for v in &r.violations {
        println!("  {v}");
    }
    if r.required == 0 && r.violation_counts.is_empty() {
        println!("nothing was checked: every send was excused (by a fault or a stall), so this run shows nothing");
    }
    println!("the link kept its promises: {}", if r.pass { "yes" } else { "no" });
}
