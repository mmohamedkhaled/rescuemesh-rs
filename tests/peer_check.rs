//! The lab test of the P2P link (design log D105) on one machine: three hosts of `rm-p2pcheck` against
//! three in-process servers, with the short link times of `tests/peer_tcp.rs`, and the checker over
//! their logs. On the lab PCs the same runs cross the network (`scripts/p2-peer-lab.sh`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use rescuemesh::client::status;
use rescuemesh::directory::net::HostConfig;
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::check::{load_dir, run_host, verify, CheckConfig, Incarnation, Kind, VerifyParams};
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::net::TcpConfig;
use rescuemesh::types::*;
use rescuemesh::util::now_ms;

/// Give up after 1 s, remember 5 s.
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

/// Time from the start to the first send: every host must have found the others by then.
const LEAD_MS: u64 = 4_000;

fn params() -> VerifyParams {
    VerifyParams { give_up_ms: 1_000, margin_ms: 300, allow_duplicates: false }
}

/// Four peers on each host, 20 messages a second each, 3 s of sends from `t0` and 2.5 s of quiet.
fn cfg(host: u16, t0_ms: u64, out: &Path) -> CheckConfig {
    CheckConfig {
        host,
        hosts: 3,
        peers: 4,
        rate: 20.0,
        t0_ms,
        send_ms: 3_000,
        quiet_ms: 2_500,
        out: out.to_path_buf(),
        host_cfg: HostConfig { heartbeat_ms: 200, ..HostConfig::default() },
        link: fast(),
        ..CheckConfig::default()
    }
}

/// Each host's start-up, ms after its start: listening, every partner found, the first and last send.
/// Printed with a failure, since most failures here are a host that was not ready in time.
fn timings(incs: &[Incarnation]) -> String {
    let mut s = String::new();
    for i in incs {
        let m = &i.meta;
        let sends: Vec<u64> = i.events.iter().filter(|e| e.kind == Kind::Send).map(|e| e.t_ms).collect();
        let rel = |t: Option<u64>| t.map_or("-".to_string(), |t| format!("{}", t as i64 - m.start_ms as i64));
        s += &format!(
            "
  host {} inc {}: listening {}, found {}, t0 {}, sends {} from {} to {}",
            m.host, m.incarnation, rel(Some(m.listening_ms)), rel(m.found_ms), rel(Some(m.t0_ms)), sends.len(), rel(sends.iter().min().copied()), rel(sends.iter().max().copied())
        );
    }
    s
}

/// The same with 6 s of sends: after the faults (which end 2 s in) the hosts, the restarted one too,
/// still send for seconds, even if the machine stalls for a moment (WSL does, for about 2 s).
fn long(host: u16, t0_ms: u64, out: &Path) -> CheckConfig {
    CheckConfig { send_ms: 6_000, ..cfg(host, t0_ms, out) }
}

fn out_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rescuemesh-check-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// Three in-process nodes in directory mode, as in `tests/peer_bench.rs`.
struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-check-nodes-{name}-{}", std::process::id()));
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
            cfg.dir_heartbeat_ms = 200;
            cfg.dir_expiry_ms = 600;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        for _ in 0..300 {
            let mut ready = 0;
            for a in &c.addrs {
                if status(a).await.map_or(false, |s| s.ready && s.dir_settled) {
                    ready += 1;
                }
            }
            if ready == 3 {
                return c;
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

/// No fault: every send had to be delivered, and was, exactly once; every host found the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_hosts_with_no_fault_deliver_everything_once() {
    let cluster = Cluster::start("clean").await;
    let out = out_dir("clean");
    let t0 = now_ms() + LEAD_MS;
    let mut tasks = Vec::new();
    for h in 1..=3 {
        let (c, servers) = (cfg(h, t0, &out), cluster.addrs.clone());
        tasks.push(tokio::spawn(async move { run_host(&c, &servers).await }));
    }
    for t in tasks {
        t.await.unwrap().expect("a host runs to its end");
    }
    let incs = load_dir(&out).unwrap();
    let r = verify(&incs, &[], &params());
    println!("{r:?}");
    assert!(r.pass, "{:?}", r.violations);
    assert_eq!(r.incarnations, 3);
    // Discovery first: a host sends only to partners it has found.
    assert!(r.find_ms.iter().all(|(_, _, f)| f.is_some_and(|ms| ms < LEAD_MS)), "discovery took longer than the lead: {:?}", r.find_ms);
    assert_eq!(r.duplicates, 0);
    if r.stalls == 0 {
        // 3 hosts x 4 peers x 20/s x 3 s, give or take the edges of the window.
        assert!((680..=760).contains(&r.sends), "{} sends{}", r.sends, timings(&incs));
        assert_eq!((r.delivered, r.required, r.required_delivered, r.gave_up), (r.sends, r.sends, r.sends, 0));
    } else {
        // The machine stood still (WSL does, now and then): the slots it missed are not sent, and sends
        // near the stall are excused. The rules must still hold for the rest.
        println!("{} stalls, {} ms: {}", r.stalls, r.stalled_ms, timings(&incs));
        assert!(r.sends >= 200 && r.sends <= 760, "{} sends{}", r.sends, timings(&incs));
    }
    let _ = std::fs::remove_dir_all(&out);
    cluster.stop().await;
}

/// Host 3 cuts itself off for 1.5 s (longer than the 1 s give-up), and host 2 is killed and comes back
/// on another port. Sends near the cut and to the dead process may give up; everything else is delivered
/// once, and the restarted host is found again and receives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_and_a_killed_host_are_excused_and_everything_else_is_delivered() {
    let cluster = Cluster::start("faults").await;
    let out = out_dir("faults");
    let t0 = now_ms() + LEAD_MS;
    let mut tasks = Vec::new();
    for h in [1, 3] {
        let mut c = long(h, t0, &out);
        if h == 3 {
            c.app_cuts = vec![(500, 1_500)];
        }
        let servers = cluster.addrs.clone();
        tasks.push(tokio::spawn(async move { run_host(&c, &servers).await }));
    }
    // Host 2: killed 1 s into the sends (its task dropped, as a process killed without a word), then a
    // new incarnation on another port half a second later.
    let (c, servers) = (long(2, t0, &out), cluster.addrs.clone());
    let first = tokio::spawn(async move { run_host(&c, &servers).await });
    tokio::time::sleep(Duration::from_millis((t0 + 1_000).saturating_sub(now_ms()))).await;
    first.abort();
    let _ = first.await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (c, servers) = (long(2, t0, &out), cluster.addrs.clone());
    tasks.push(tokio::spawn(async move { run_host(&c, &servers).await }));
    for t in tasks {
        t.await.unwrap().expect("a host runs to its end");
    }
    let incs = load_dir(&out).unwrap();
    let r = verify(&incs, &[], &params());
    println!("{r:?}");
    assert!(r.pass, "{:?}", r.violations);
    assert_eq!((r.incarnations, r.killed), (4, 1));
    let first: Vec<_> = r.find_ms.iter().filter(|(h, inc, _)| *h != 2 || r.resumes.iter().all(|x| x.incarnation != *inc)).collect();
    assert!(first.iter().all(|(_, _, f)| f.is_some_and(|ms| ms < LEAD_MS)), "discovery took longer than the lead: {:?}", r.find_ms);
    assert!(r.gave_up > 0, "the cut made sends give up: {r:?}{}", timings(&incs));
    // The cut excuses sends near host 3 and the kill those near host 2: many sends must still be
    // delivered, and all of them are (fewer if the machine stalled, which excuses sends too).
    assert!(r.required_delivered == r.required && (r.required >= 100 || r.stalls > 0), "{r:?}");
    assert_eq!(r.duplicates, 0);
    let back = r.resumes.iter().find(|x| x.host == 2).expect("host 2 came back");
    assert!(back.first_received_ms.is_some_and(|ms| ms < 2_000) && back.first_delivered_ms.is_some(), "{back:?}");
    let _ = std::fs::remove_dir_all(&out);
    cluster.stop().await;
}

fn tool(args: &[&str]) -> (Option<i32>, String) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rm-p2pcheck")).args(args).output().unwrap();
    (out.status.code(), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
}

/// `run` refuses a loopback address without `--local`, as the bench's two-PC modes do, before it asks
/// any server (there is none at port 1).
#[test]
fn the_tool_refuses_an_address_the_other_pcs_cannot_reach() {
    let dir = out_dir("refuse");
    let (code, text) = tool(&["run", "--servers", "127.0.0.1:1", "--host", "1", "--t0-ms", "1", "--out", dir.to_str().unwrap()]);
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("127.0.0.1:0"), "{text}");
    assert!(!dir.exists(), "it wrote nothing");
}

/// `verify` exits 0 when the logs keep every rule and 1 when they break one.
#[test]
fn the_tool_verifies_logs_and_says_so_in_its_exit_code() {
    let dir = out_dir("verify");
    let write = |sub: &str, meta: &str, events: &str| {
        let d = dir.join(sub);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("meta.json"), meta).unwrap();
        std::fs::write(d.join("events.csv"), events).unwrap();
    };
    let meta = |host: u16, inc: u64| format!(r#"{{"host":{host},"incarnation":{inc},"peers":[],"peer_incs":{{"{}":{inc}}},"start_ms":900,"listening_ms":1000,"found_ms":1500,"t0_ms":2000,"send_end_ms":30000,"end_ms":60000,"app_cuts":[],"counters":{{}},"max_rss_kb":null,"settings":{{}}}}"#, 7_100_000 + 1_000 * u64::from(host));
    let head = "kind,t_ms,from,to,origin,inc,seq,peer_inc\n";
    write("h1-100", &meta(1, 100), &format!("{head}send,10000,7101000,7102000,7101000,100,1,200\ndelivered,10002,7101000,7102000,7101000,100,1,0\n"));
    write("h2-200", &meta(2, 200), &format!("{head}received,10001,7101000,7102000,7101000,100,1,200\n"));
    let d = dir.to_str().unwrap();
    let (code, text) = tool(&["verify", "--dir", d]);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("the link kept its promises: yes"), "{text}");
    // The same message received a second time by the same incarnation.
    write("h2-200", &meta(2, 200), &format!("{head}received,10001,7101000,7102000,7101000,100,1,200\nreceived,10050,7101000,7102000,7101000,100,1,200\n"));
    let (code, text) = tool(&["verify", "--dir", d]);
    assert_eq!(code, Some(1), "{text}");
    assert!(text.contains("BROKEN at most once"), "{text}");
    let (code, _) = tool(&["verify", "--dir", d, "--allow-duplicates"]);
    assert_eq!(code, Some(0));
    let _ = std::fs::remove_dir_all(&dir);
}
