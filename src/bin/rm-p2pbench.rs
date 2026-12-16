//! rm-p2pbench: shows that the servers carry no P2P (student 1, design log D104).
//!
//! Pairs of peers find each other through the directory, then three windows run in turn: idle, a direct
//! exchange of pings, and the same exchange through the servers (directory row changes pushed to the
//! partner's subscription). The servers' byte counters are read around each window. It prints the
//! servers' bytes per second, the P2P bytes, the P2P frames that reached a server, the round trips of
//! both paths, and the verdict.
//!
//! One PC:   rm-p2pbench --servers A,B,C
//! Two PCs:  on the second, rm-p2pbench --servers A,B,C --echo --listen 0.0.0.0:7400 --advertise IP:7400
//!           on the first,  rm-p2pbench --servers A,B,C --remote-echo --listen 0.0.0.0:7401 --advertise IP:7401
//! Exit code: 0 when the servers carried no P2P, 1 when they did, 2 for bad arguments or an error.

use std::process::ExitCode;

use rescuemesh::peer::bench::{echo, run, to_json, verdict, BenchConfig, BenchReport, WindowReport, MARGIN};
use rescuemesh::util::Args;

const USAGE: &str = "usage: rm-p2pbench --servers A,B,C [--pairs N] [--rate R] [--window-s S] [--zone-base Z]
                   [--listen ADDR] [--advertise ADDR] [--json PATH] [--echo | --remote-echo]
  --pairs N        pairs of peers (default 10)
  --rate R         pings per second per pair, at most: each waits for its answer (default 20)
  --window-s S     length of each of the three windows, in seconds (default 30)
  --zone-base Z    pair i uses zones Z+2i and Z+2i+1 (default 200; zones end at 255)
  --listen ADDR    where this bench's peers listen (default 127.0.0.1:0)
  --advertise ADDR the address in their rows, for a bench on another PC
  --json PATH      also write the report as JSON, with the settings and the verdict
  --echo           only answer pings, until stopped (run on a second PC)
  --remote-echo    only send pings; the echoers run elsewhere with --echo
                   (both need an address the other PC can reach: --advertise, or a --listen
                   address that is not loopback or 0.0.0.0)
The servers must be quiet: other clients add server bytes the bench cannot tell from its own.";

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::from_env();
    let servers = args.list("servers");
    if servers.is_empty() || args.flag("help") {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    let d = BenchConfig::default();
    let cfg = BenchConfig {
        pairs: args.num("pairs", d.pairs),
        rate: args.num("rate", d.rate),
        window_ms: (args.num::<f64>("window-s", d.window_ms as f64 / 1_000.0) * 1_000.0).max(0.0) as u64,
        zone_base: args.num("zone-base", d.zone_base),
        listen: args.string("listen", &d.listen),
        advertise: args.get("advertise").map(str::to_string),
        ..d
    };
    if let Err(why) = cfg.check() {
        eprintln!("rm-p2pbench: {why}\n{USAGE}");
        return ExitCode::from(2);
    }
    let remote = args.flag("remote-echo");
    if args.flag("echo") && remote {
        eprintln!("rm-p2pbench: --echo and --remote-echo are the two ends of a two-PC run: one on each PC\n{USAGE}");
        return ExitCode::from(2);
    }
    if args.flag("echo") || remote {
        if let Err(why) = cfg.check_remote() {
            eprintln!("rm-p2pbench: {why}");
            return ExitCode::from(2);
        }
    }
    if args.flag("echo") {
        eprintln!("rm-p2pbench: answering pings for {} pairs (zones {}..={}); stop with Ctrl-C", cfg.pairs, cfg.zone_base, cfg.zone_base + 2 * cfg.pairs - 1);
        return match echo(cfg, servers, std::future::pending()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("rm-p2pbench: {e}");
                ExitCode::from(2)
            }
        };
    }
    let report = match run(&cfg, &servers, !remote).await {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rm-p2pbench: {e}");
            return ExitCode::from(2);
        }
    };
    print_report(&cfg, &report, remote);
    if let Some(path) = args.get("json") {
        let json = serde_json::to_string_pretty(&to_json(&cfg, &servers, remote, &report)).expect("the report serializes");
        if let Err(e) = std::fs::write(path, json) {
            eprintln!("rm-p2pbench: writing {path}: {e}");
            return ExitCode::from(2);
        }
    }
    let yes = verdict(&report);
    if report.direct.answered == 0 {
        println!("the direct exchange did not run: no ping was answered, so nothing was shown");
    }
    println!("the servers carried no P2P: {}", if yes { "yes" } else { "no" });
    if yes {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn print_report(cfg: &BenchConfig, r: &BenchReport, remote: bool) {
    println!("rm-p2pbench: {} pairs, up to {} pings/s each, windows of {:.1} s, {} servers", cfg.pairs, cfg.rate, cfg.window_ms as f64 / 1_000.0, r.servers);
    if remote {
        println!("layout: echoers in another process (--remote-echo)");
    } else {
        println!("layout: one PC: the direct path is local TCP (run --echo on a second PC for network figures)");
    }
    println!();
    let w = [&r.idle, &r.direct, &r.via_servers];
    let row = |name: &str, f: &dyn Fn(&WindowReport) -> String| println!("{name:<30}{:>16}{:>16}{:>16}", f(w[0]), f(w[1]), f(w[2]));
    println!("{:<30}{:>16}{:>16}{:>16}", "", "idle", "direct", "via servers");
    row("window (s)", &|x| format!("{:.1}", x.ms as f64 / 1_000.0));
    row("server bytes in /s", &|x| per_second(x.server_in, x.ms));
    row("server bytes out /s", &|x| per_second(x.server_out, x.ms));
    row("P2P frames at servers", &|x| x.p2p_at_servers.to_string());
    row("P2P bytes /s (peers)", &|x| per_second(x.p2p_bytes, x.ms));
    row("pings sent/answered/lost", &|x| if x.sent == 0 { "-".to_string() } else { format!("{}/{}/{}", x.sent, x.answered, x.lost) });
    row("round trip p50/p95/p99 (ms)", &|x| if x.answered == 0 { "-".to_string() } else { format!("{:.2}/{:.2}/{:.2}", x.rtt_ms[0], x.rtt_ms[1], x.rtt_ms[2]) });
    println!();
    println!("P2P frames that ever reached a server: {}", r.p2p_at_servers_total);
    let grew = r.direct.server_bytes().saturating_sub(r.idle.server_bytes());
    let share = if r.direct.p2p_bytes == 0 { 0.0 } else { 100.0 * grew as f64 / r.direct.p2p_bytes as f64 };
    println!("server bytes, direct window over idle: +{grew} B, {share:.2}% of its P2P bytes (at most {:.0}%)", MARGIN * 100.0);
}

fn per_second(bytes: u64, ms: u64) -> String {
    let b = bytes as f64 * 1_000.0 / ms.max(1) as f64;
    if b >= 1e6 {
        format!("{:.2} MB", b / 1e6)
    } else if b >= 1e3 {
        format!("{:.1} KB", b / 1e3)
    } else {
        format!("{b:.0} B")
    }
}
