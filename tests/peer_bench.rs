//! The bench that shows the servers carry no P2P (design log D104), run on three in-process servers:
//! idle, direct and via-the-servers windows, with every server's byte counters read around each one.

use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, DirMsg, Role, Row, Update};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::net::encode;
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::bench::{echo, run, verdict, BenchConfig};
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::net::TcpConfig;
use rescuemesh::types::*;

/// The short link times of `tests/peer_tcp.rs`: give up after 1 s, remember 5 s.
fn fast() -> TcpConfig {
    TcpConfig {
        timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 },
        connect_timeout_ms: 200,
        backoff_first_ms: 50,
        backoff_max_ms: 200,
        idle_ms: 3_000,
        stall_ms: 500,
        queue_age_ms: 200,
        inbox_age_ms: 500,
        ..TcpConfig::default()
    }
}

/// Short windows: 5 pairs, up to 100 pings a second each, 1.5 s per window.
fn t() -> BenchConfig {
    BenchConfig {
        pairs: 5,
        rate: 100,
        window_ms: 1_500,
        lost_after_ms: 1_000,
        find_timeout_ms: 10_000,
        host: HostConfig { heartbeat_ms: 200, ..HostConfig::default() },
        link: fast(),
        ..BenchConfig::default()
    }
}

/// A pinger row as the bench makes it, with no address: a lower bound on a row change's size.
fn bench_row() -> Row {
    Row { id: 7_000_000, incarnation: 1, version: 1, role: Role::User, zone: 200, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: Vec::new() }
}

/// Three in-process nodes in directory mode, as in `tests/peer_host.rs`.
struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    /// Short directory times, to go with `t()`'s 200 ms heartbeat.
    async fn start(name: &str) -> Cluster {
        Self::start_with(name, 200, 600).await
    }

    async fn start_with(name: &str, heartbeat_ms: u64, expiry_ms: u64) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-bench-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let mut handles = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
            let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
            cfg.fsync = false;
            cfg.resources = ResourceSource::Directory;
            cfg.dir_heartbeat_ms = heartbeat_ms;
            cfg.dir_expiry_ms = expiry_ms;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait_ready().await;
        c
    }

    async fn wait_ready(&self) {
        for _ in 0..300 {
            let mut ready = 0;
            for a in &self.addrs {
                if status(a).await.map_or(false, |s| s.ready && s.dir_settled) {
                    ready += 1;
                }
            }
            if ready == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for all nodes ready");
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The whole claim on one run: no P2P frame reached a server, the servers' bytes did not grow with the
/// P2P bytes, every ping was answered on both paths, and the same exchange sent through the servers
/// does show up in their bytes (so the counters see traffic, and the first check is not passed by
/// counting nothing).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_bench_run_on_three_real_nodes() {
    let cluster = Cluster::start("one").await;
    let r = run(&t(), &cluster.addrs, true).await.unwrap();
    assert_eq!(r.servers, 3);
    assert_eq!(r.p2p_at_servers_total, 0, "no P2P frame reached a server");
    assert!(verdict(&r), "{r:?}");
    assert_eq!(r.idle.p2p_bytes, 0, "{r:?}");
    assert!(r.direct.p2p_bytes > 100_000, "{r:?}");
    for w in [&r.direct, &r.via_servers] {
        assert!(w.answered > 0 && w.lost == 0, "{w:?}");
        assert!(w.rtt_ms[0] > 0.0 && w.rtt_ms[0] <= w.rtt_ms[1] && w.rtt_ms[1] <= w.rtt_ms[2], "{w:?}");
    }
    let row_bytes = (encode(&Frame::Client(ClientMsg::Dir(DirMsg::Update(Update::Publish(bench_row()))))).len() + 4) as u64;
    let grew = r.via_servers.server_bytes().saturating_sub(r.idle.server_bytes());
    assert!(grew > 2 * r.via_servers.answered * 3 * row_bytes, "grew {grew} for {} answered pings: {r:?}", r.via_servers.answered);
    cluster.stop().await;
}

/// The echoers in a bench of their own, as on a second PC (`--echo` and `--remote-echo`): the pingers
/// find them through the directory only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bench_finds_echoers_run_apart() {
    let cluster = Cluster::start("apart").await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let echoers = tokio::spawn(echo(t(), cluster.addrs.clone(), async move {
        let _ = stopped.await;
    }));
    let r = run(&t(), &cluster.addrs, false).await.unwrap();
    assert!(verdict(&r) && r.direct.answered > 0 && r.via_servers.answered > 0, "{r:?}");
    let _ = stop.send(());
    echoers.await.unwrap().unwrap();
    cluster.stop().await;
}

/// A second run soon after the first, while the first run's rows (the same IDs) may still be listed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_run_on_the_same_cluster_works() {
    let cluster = Cluster::start("twice").await;
    let cfg = BenchConfig { window_ms: 500, ..t() };
    let first = run(&cfg, &cluster.addrs, true).await.unwrap();
    let second = run(&cfg, &cluster.addrs, true).await.unwrap();
    assert!(verdict(&first) && verdict(&second), "{first:?} {second:?}");
    assert!(second.direct.answered > 0 && second.via_servers.answered > 0, "{second:?}");
    cluster.stop().await;
}

/// Rows with the echoers' IDs left by an earlier run that stopped without a word: still listed, at an
/// address nobody listens on. The pingers find those first, and must follow the directory to the real
/// echoers when they start (review of D104: the second run above may see no stale rows at all, since
/// a run's peers say goodbye when it ends).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_rows_of_the_echoers_do_not_stop_the_bench() {
    let cluster = Cluster::start_with("stale", 200, 10_000).await;
    let cfg = t();
    let servers = Client::connect(&cluster.addrs, ClientConfig::default());
    let old = ClientHost::start("127.0.0.1:0", Some("127.0.0.1:1"), servers, HostConfig { heartbeat_ms: 200, ..HostConfig::default() }).await.unwrap();
    for i in 0..cfg.pairs {
        let (id, zone) = cfg.echoer(i);
        old.add(Row { id, zone, ..bench_row() });
        old.stop(id);
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let addrs = cluster.addrs.clone();
    let echoers = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        echo(t(), addrs, async move {
            let _ = stopped.await;
        })
        .await
    });
    let r = run(&cfg, &cluster.addrs, false).await.unwrap();
    assert!(verdict(&r) && r.direct.answered > 0 && r.via_servers.answered > 0, "{r:?}");
    let _ = stop.send(());
    echoers.await.unwrap().unwrap();
    drop(old);
    cluster.stop().await;
}

/// A server that does not answer a status read: the bench stops with an error naming it, rather than
/// giving a verdict from the others' sums.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_does_not_answer_stops_the_bench() {
    let dead = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().to_string()
    };
    let err = run(&t(), &[dead.clone()], true).await.unwrap_err();
    assert!(err.to_string().contains(&dead), "{err}");
}

/// `rm-p2pbench` refuses settings that cannot work, with exit code 2.
#[test]
fn the_tool_refuses_bad_arguments() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rm-p2pbench")).args(["--pairs", "0", "--servers", "127.0.0.1:1"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2), "{}", String::from_utf8_lossy(&out.stderr));
}

/// Runs the tool and returns its exit code and stderr; a tool still running after 10 s is killed and
/// fails the test (`--echo` runs until stopped).
fn tool_exit(args: &[&str]) -> (Option<i32>, String) {
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_rm-p2pbench"))
        .args(args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let end = std::time::Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() >= end {
            child.kill().unwrap();
            let _ = child.wait();
            panic!("rm-p2pbench {args:?} still running after 10 s");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
}

/// In the two-PC modes the other PC reaches these peers at the address in their rows. The default
/// listen address is loopback, so each mode refuses it at once, naming it, before any server is
/// asked (the server here does not exist).
#[test]
fn the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach() {
    for mode in ["--echo", "--remote-echo"] {
        let (code, stderr) = tool_exit(&[mode, "--servers", "127.0.0.1:1"]);
        assert_eq!(code, Some(2), "{mode}: {stderr}");
        assert!(stderr.contains("127.0.0.1:0"), "{mode}: the error names the address in the rows: {stderr}");
    }
}

/// `--echo` and `--remote-echo` are the two ends of one two-PC run; one process given both is refused.
#[test]
fn the_tool_refuses_both_ends_at_once() {
    let (code, stderr) = tool_exit(&["--echo", "--remote-echo", "--listen", "0.0.0.0:0", "--advertise", "10.7.57.12:7400", "--servers", "127.0.0.1:1"]);
    assert_eq!(code, Some(2), "{stderr}");
}

/// The tool on three in-process servers with the default directory times (the tool's peers heartbeat
/// every 2 s): it prints the table and the verdict, exits 0, and with `--json` writes the report with
/// its settings and verdict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tool_runs_against_three_real_nodes() {
    let cluster = Cluster::start_with("tool", 2_000, 6_000).await;
    let servers = cluster.addrs.join(",");
    let json = std::env::temp_dir().join(format!("rm-p2pbench-tool-{}.json", std::process::id()));
    let path = json.to_str().unwrap().to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rm-p2pbench")).args(["--servers", &servers, "--pairs", "3", "--rate", "100", "--window-s", "1", "--json", &path]).output().unwrap()
    })
    .await
    .unwrap();
    let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    println!("{stdout}");
    assert_eq!(out.status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains("the servers carried no P2P: yes"), "{stdout}");
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&json).expect("--json wrote the file")).unwrap();
    let _ = std::fs::remove_file(&json);
    assert_eq!(v["verdict"], true, "{v}");
    assert_eq!(v["settings"]["pairs"], 3, "{v}");
    assert_eq!(v["settings"]["window_ms"], 1_000, "{v}");
    assert_eq!(v["settings"]["servers"].as_array().map(Vec::len), Some(3), "{v}");
    assert!(v["direct"]["answered"].as_u64() > Some(0), "{v}");
    cluster.stop().await;
}
