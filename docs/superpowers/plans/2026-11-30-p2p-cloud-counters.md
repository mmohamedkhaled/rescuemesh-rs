# The servers carry no P2P: counters and a bench, implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Servers count every byte they read and write and every P2P frame that reaches them, and a bench (`rm-p2pbench`, core in `peer::bench`) shows that their bytes do not grow while peers talk directly, and how direct and via-the-servers round trips compare.

**Architecture:** Three new counter pairs in `NetCounters`, filled at the socket level in `net.rs` and on the claim links. `peer::bench` holds pure parts (settings, a per-pair pacer, the report and its verdict) and an async part (`run`, `echo`) built on `PeerHost`, directory subscriptions and server status reads. The tool is a thin CLI over it, and `tests/peer_bench.rs` runs it on three in-process servers.

**Tech Stack:** Rust 2021, tokio 1 (features `rt-multi-thread, net, io-util, sync, time, macros`; no `signal`), serde/serde_json, bincode 1.3.

**Spec:** `docs/superpowers/specs/2026-11-30-p2p-cloud-counters-design.md` (D104).

## Global Constraints

- `rust-version` 1.75, no new crates, no new tokio features.
- Tests pass on Windows and Linux. `$RUN` below is the local wrapper that runs `cargo test --release <args>` in WSL on this tree (groups separated by `';;'`); anywhere else, run `cargo test --release <args>` directly. Suite of record: `bash $RUN --all-targets --no-fail-fast -- --test-threads=1`.
- Mutation group: on a clean LF clone, `CARGO_TARGET_DIR=~/rm-target-mut python3 tools/mutation_check.py --group p2-peer` (the working tree is CRLF).
- No names or student IDs in tracked files. Design log number D104.
- Existing per-type counters keep their meaning. The new `NetCounters` fields go after `claim`.
- Bytes are the frame plus its 4-byte length prefix, as the existing counters.
- Bench defaults: pairs 10, rate 20 pings/s per pair, window 30 s, `zone_base` 200, a ping is lost after 5 s, echoers must be found within 30 s, verdict margin 5%. Zones stay below `planner::ZONES` (256).
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A server that does not answer a status read → the bench stops with an error naming its address, and never gives a verdict from partial sums (Task 3, `a_server_that_does_not_answer_stops_the_bench`).
2. A second run on the same cluster soon after the first, while the old rows with the same IDs are still listed → it finds the new echoers, and its verdict is yes (Task 3, `a_second_run_on_the_same_cluster_works`).
3. A late answer to a ping already counted as lost → ignored, never taken for the next ping's answer (Task 2, `a_late_answer_to_a_lost_ping_is_ignored`).
4. Settings that cannot work (0 pairs, rate 0, window 0, a ping never lost, zones past 255) → refused with a message before anything starts (Task 2, `refused_settings`).
5. A rate the path cannot keep up with → the next ping waits for the answer, so the report shows the pings actually sent, not the rate asked for (Task 2, `the_next_ping_waits_for_the_answer_and_the_rate`).

## Before Task 1

When the PeerHost branch is finished (its review fixes committed): `git checkout -b p2-peer-bench p2-peer-host`, then commit the spec and this plan there.

---

### Task 1: Server counters

**Files:**
- Modify: `src/types.rs` (`NetCounters`, about line 864)
- Modify: `src/net.rs` (`NetStats`, `encode_peer`, `connection`, `reply_writer`, tests)
- Modify: `src/directory/net.rs` (`write_claim`, `claim_link`'s reader, tests)
- Modify: `src/bin/rm-ctl.rs` (`print_status`)
- Modify: `tools/mutation_check.py` (`P2_PEER`)

**Interfaces:**
- Produces: `NetCounters { .., claim, wire_in: (u64, u64), wire_out: (u64, u64), p2p_in: (u64, u64) }` (frames, bytes); `NetStats::add_in(&self, bytes: usize)`, `NetStats::add_out(&self, bytes: usize)`, `NetStats::add_p2p_in(&self, bytes: usize)`, each counting one frame.

- [ ] **Step 1: Write the failing tests in `src/net.rs` `mod tests`**

Each sends real frames to `serve(listener, tx, silent, stats)` (as `a_server_ignores_peer_traffic` does) and reads `stats.snapshot()`.

```rust
// a_server_counts_every_frame_it_reads: Admin(Status) (a bytes), a stray P2P Ack (p bytes), Admin(Status) again.
// After both Admin events arrived:
assert_eq!(st.wire_in, (3, 2 * (a + 4) + p + 4));
assert_eq!(st.p2p_in, (1, p + 4));
// a_silent_server_still_counts_what_it_reads: silent = true; a Client Request (r bytes), then Admin(Status).
// After the Admin event:
assert_eq!(st.wire_in, (2, r + 4 + a + 4));
assert_eq!(st.client_in, (0, 0));
// a_frame_that_does_not_decode_is_counted: write_frame(b"junk"); within 5 s:
assert_eq!(st.wire_in, (1, 8));
// a_server_counts_its_replies: from Event::Admin(_, tx), tx.send(NodeReply::TakeAck { request: RequestId { client: 1, seq: 1 } });
// the client reads one frame of m bytes; within 5 s:
assert_eq!(st.wire_out, (1, m + 4));
// a_server_counts_frames_to_other_servers: a TcpListener plays server 2; PeerNet::start(1, &[(2, addr)], ..)
// .send(2, PeerMsg::Ping { seq: 1, sent_us: 0 }); the listener reads one frame of k bytes; within 5 s:
assert_eq!(st.wire_out, (1, k + 4));
```

- [ ] **Step 2: Write the failing test in `src/directory/net.rs` `mod tests`**

`a_server_counts_claims_and_their_answers`: a TcpListener plays a resource. It reads one `Frame::Claim` (c bytes) and answers with one `Frame::Claim` (d bytes). `ClaimNet::new(on_answer, silent, stats).send(addr, msg)`, where `on_answer` forwards to a channel. Once the answer reached `on_answer`:

```rust
assert_eq!(st.wire_out, (1, c + 4));
assert_eq!(st.wire_in, (1, d + 4));
```

- [ ] **Step 3: Run them to verify they fail**

Run: `bash $RUN --lib net::tests ';;' --lib directory::net::tests::a_server_counts_claims_and_their_answers`
Expected: compile error, no field `wire_in` on `NetCounters`.

- [ ] **Step 4: Implement**

- `NetStats` gets its own atomics for the three pairs; `snapshot` fills them.
- `connection` calls `add_in(bytes.len() + 4)` right after `read_frame`, before decoding: frames skipped while silent and frames that do not decode are counted too.
- The `Frame::P2p(_)` arm becomes its own arm: it calls `add_p2p_in` and still `continue`s. `Frame::Reply(_) | Frame::Claim(_)` keep `continue`.
- `reply_writer` takes `stats: Arc<NetStats>` and calls `add_out` once per frame written (both write sites).
- `encode_peer` and `write_claim` call `add_out` beside their existing `stats.add`.
- `claim_link`'s reader task gets a clone of `stats` and calls `add_in` per frame read.
- `rm-ctl status` prints, under the existing table, one line per node with `wire_in`, `wire_out` and `p2p_in` (layout free).

- [ ] **Step 5: Run the tests to verify they pass**

Run: `bash $RUN --lib net::tests ';;' --lib directory::net::tests`
Expected: all pass, `a_server_ignores_peer_traffic` included.

- [ ] **Step 6: Add the mutation entries to `P2_PEER`**

Under a comment `# Server counters (D104)`, one entry for each call, each deleted, with `["--lib"]`:

| Call | Caught by |
|---|---|
| `add_in` in `connection` | `a_server_counts_every_frame_it_reads` |
| `add_p2p_in` | `a_server_counts_every_frame_it_reads` |
| `add_out` in `reply_writer` (first write) | `a_server_counts_its_replies` |
| `add_out` in `encode_peer` | `a_server_counts_frames_to_other_servers` |
| `add_out` in `write_claim` | `a_server_counts_claims_and_their_answers` |
| `add_in` in the claim reader | `a_server_counts_claims_and_their_answers` |

- [ ] **Step 7: Commit**

```bash
git add src/types.rs src/net.rs src/directory/net.rs src/bin/rm-ctl.rs tools/mutation_check.py
git commit -m "Servers count every frame they read and write, and every P2P frame that reaches them (D104)"
```

---

### Task 2: Bench settings, pacing and verdict

**Files:**
- Create: `src/peer/bench.rs` (pure part, with `#[cfg(test)] mod tests`)
- Modify: `src/peer/mod.rs` (`pub mod bench;`, plus a docs line naming it, D104)
- Modify: `tools/mutation_check.py`

**Interfaces:**
- Consumes: `NetCounters` fields from Task 1 (in Task 3).
- Produces:

```rust
pub const ID_BASE: ClientId = 7_000_000;   // pinger i = ID_BASE + 2i, echoer i = ID_BASE + 2i + 1
pub const MARGIN: f64 = 0.05;
pub struct BenchConfig {
    pub pairs: u16, pub rate: u32, pub window_ms: u64, pub zone_base: ZoneId,
    pub lost_after_ms: u64, pub find_timeout_ms: u64,
    pub listen: String, pub advertise: Option<String>, pub host: HostConfig, pub link: TcpConfig,
}
impl Default for BenchConfig   // 10, 20, 30_000, 200, 5_000, 30_000, "127.0.0.1:0", None, defaults
impl BenchConfig {
    pub fn check(&self) -> Result<(), &'static str>;
    pub fn pinger(&self, i: u16) -> (ClientId, ZoneId);   // (ID_BASE + 2i, zone_base + 2i)
    pub fn echoer(&self, i: u16) -> (ClientId, ZoneId);   // (ID_BASE + 2i + 1, zone_base + 2i + 1)
}
pub struct Pacer;   // one per pair; times in µs from a monotonic clock
impl Pacer {
    pub fn new(interval_us: u64, lost_after_us: u64) -> Pacer;
    pub fn due(&self, now_us: u64) -> bool;              // nothing outstanding, and now ≥ last send + interval
    pub fn sent(&mut self, ping: u64, now_us: u64);
    pub fn answered(&mut self, ping: u64, now_us: u64) -> Option<u64>;  // round trip µs, only for the outstanding ping
    pub fn expire(&mut self, now_us: u64) -> bool;       // true once: the outstanding ping is lost
    pub fn outstanding(&self) -> Option<u64>;
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct WindowReport {
    pub ms: u64, pub server_in: u64, pub server_out: u64, pub p2p_at_servers: u64, pub p2p_bytes: u64,
    pub sent: u64, pub answered: u64, pub lost: u64, pub rtt_ms: [f64; 3],   // p50, p95, p99
}
impl WindowReport { pub fn server_bytes(&self) -> u64; }   // server_in + server_out
#[derive(Clone, Debug, Default, Serialize)]
pub struct BenchReport {
    pub servers: usize, pub idle: WindowReport, pub direct: WindowReport, pub via_servers: WindowReport,
    pub p2p_at_servers_total: u64,
}
pub fn verdict(r: &BenchReport) -> bool;
```

- [ ] **Step 1: Write the failing tests**

```rust
// refused_settings
assert!(BenchConfig::default().check().is_ok());
for bad in [BenchConfig { pairs: 0, ..d() }, BenchConfig { rate: 0, ..d() }, BenchConfig { window_ms: 0, ..d() },
            BenchConfig { lost_after_ms: 0, ..d() }, BenchConfig { pairs: 29, ..d() }] { assert!(bad.check().is_err()); }
assert!(BenchConfig { pairs: 28, ..d() }.check().is_ok());          // 200 + 56 = 256

// ids_and_zones_of_a_pair
assert_eq!(d().pinger(0), (7_000_000, 200));
assert_eq!(d().echoer(0), (7_000_001, 201));
assert_eq!(d().pinger(3), (7_000_006, 206));

// the_next_ping_waits_for_the_answer_and_the_rate
let mut p = Pacer::new(50_000, 5_000_000);
assert!(p.due(0)); p.sent(1, 0);
assert!(!p.due(60_000));                                   // still outstanding
assert_eq!(p.answered(1, 70_000), Some(70_000));
assert!(p.due(70_000)); p.sent(2, 70_000);
assert_eq!(p.answered(2, 71_000), Some(1_000));
assert!(!p.due(100_000)); assert!(p.due(120_000));         // the rate

// a_late_answer_to_a_lost_ping_is_ignored
let mut p = Pacer::new(50_000, 5_000_000);
p.sent(1, 0);
assert!(!p.expire(4_999_999)); assert!(p.expire(5_000_000)); assert!(!p.expire(5_000_001));
assert!(p.due(5_000_000)); p.sent(2, 5_000_000);
assert_eq!(p.answered(1, 5_000_100), None);
assert_eq!(p.outstanding(), Some(2));
assert_eq!(p.answered(2, 5_000_200), Some(200));

// the_verdict: idle server bytes 100_000 (in 40_000, out 60_000); direct p2p_bytes 100_000
assert!(verdict(&report(104_000, 0)));       // grew 4_000 ≤ 5% of 100_000
assert!(verdict(&report(105_000, 0)));       // exactly 5%
assert!(!verdict(&report(105_001, 0)));
assert!(verdict(&report(99_000, 0)));        // fewer bytes than idle
assert!(!verdict(&report(100_000, 1)));      // one P2P frame reached a server
```

`d()` is `BenchConfig::default()`. `report(direct_server_bytes, p2p_at_servers_total)` builds the report above.

- [ ] **Step 2: Run them to verify they fail**

Run: `bash $RUN --lib peer::bench`
Expected: compile error, module `bench` not found.

- [ ] **Step 3: Implement the items in Interfaces**

`check` refuses `zone_base as u32 + 2 * pairs as u32 > planner::ZONES as u32`. `verdict` uses a saturating growth, `direct.server_bytes() − idle.server_bytes() ≤ MARGIN × direct.p2p_bytes`, and needs `p2p_at_servers_total == 0`.

- [ ] **Step 4: Run them to verify they pass**

Run: `bash $RUN --lib peer::bench`
Expected: 5 passed.

- [ ] **Step 5: Add the mutation entries** (`["--lib"]`)

| Mutation | Caught by |
|---|---|
| the verdict's `p2p_at_servers_total == 0` condition → `true` | `the_verdict` |
| the verdict's growth condition → `true` | `the_verdict` |
| `Pacer::answered`'s check that the ping is the outstanding one → `true` | `a_late_answer_to_a_lost_ping_is_ignored` |
| `check`'s zone bound → `false` | `refused_settings` |

- [ ] **Step 6: Commit**

```bash
git add src/peer/bench.rs src/peer/mod.rs tools/mutation_check.py
git commit -m "Bench settings, a per-pair pacer and the verdict: no P2P frame at a server, and server bytes grow by at most 5% of the P2P bytes (D104)"
```

---

### Task 3: The bench run

**Files:**
- Modify: `src/peer/bench.rs` (`run`, `echo`)
- Create: `tests/peer_bench.rs`
- Modify: `tools/mutation_check.py`

**Interfaces:**
- Consumes: Task 1's `NetCounters::{wire_in, wire_out, p2p_in}` through `client::status(addr) -> Option<NodeStatus>` (`.sent`); Task 2's items. `PeerHost::{start, add, change, poll, send, links, wake, shutdown}` (D103). `Client::{connect, dir_query(Query::InZone(z)), dir_subscribe(Filter { zone: Some(z), caps: Caps::NONE, listening: None })}`, `Subscription::try_recv() -> Option<SubEvent>`.
- Produces:

```rust
pub async fn run(cfg: &BenchConfig, servers: &[String], local_echo: bool) -> io::Result<BenchReport>;
pub async fn echo(cfg: BenchConfig, servers: Vec<String>, until: impl Future<Output = ()> + Send) -> io::Result<()>;
```

What `run` does, in order (the spec's design §2):

1. `cfg.check()` (an error becomes `InvalidInput` with its message).
2. Read every server's status. A missing one is an error naming its address. The same check runs at every window boundary.
3. With `local_echo`, spawn `echo` on its own `PeerHost`, stopped by a oneshot at the end or on an error. The same code serves `--echo` on a second PC.
4. Start the pingers' `PeerHost` and add one row per pair:
   - role `User`, its zone, `incarnation` `util::now_ms()`, version 1, `Caps::NONE`, no subscribed zones;
   - a subscription to its echoer's zone.
5. Find each echoer's row by `Query::InZone` and its expected ID, within `find_timeout_ms`.
6. **Warm-up (not counted):** each pair completes one direct and one via-servers ping, within `find_timeout_ms`. By then every echoer has seen its pinger's row (its address), and the direct connections are open.
7. The windows `idle`, `direct` and `via_servers`, each `window_ms` long, with a status read before and after each.
   - Pings still outstanding when a window ends are dropped, not counted.
   - `p2p_bytes` is the change in `bytes_out + bytes_in` of the pingers' `links().counters()`.
8. Fill in `p2p_at_servers_total` from the last status read, shut the pingers' host down, and stop the echo task.

Pings:
- direct ping: `Body::Summary` of a fixed made-up incident whose `id.seq` is the ping number;
- via-servers ping: `PeerHost::change(id, |_| {})`.

The echoer:
- answers a `Received` Summary from its pinger by sending the same body back to the pinger's row address. It knows that address from its subscription; it drops the ping if it hasn't seen the row yet;
- answers an `Up` of its pinger's row, at a version above the last one it answered, by `change` setting its `caps` to `Caps(version)`.

The pinger takes as the answer only one naming its outstanding ping (`Pacer::answered`). Round trips are timed in µs from an `Instant`. The links are polled on `util::Clock` ms, once before the first send (D103).

- [ ] **Step 1: Write the failing tests in `tests/peer_bench.rs`**

Copy `Cluster` and `fast()` from `tests/peer_host.rs` (three nodes, directory mode, heartbeat 200 ms, expiry 600 ms). The test settings are `t()`: pairs 5, rate 100, `window_ms` 1_500, `lost_after_ms` 1_000, `find_timeout_ms` 10_000, `host.heartbeat_ms` 200, `link` `fast()`.

```rust
// one_bench_run_on_three_real_nodes (local echo)
let r = run(&t(), &cluster.addrs, true).await.unwrap();
assert_eq!(r.servers, 3);
assert_eq!(r.p2p_at_servers_total, 0, "no P2P frame reached a server");
assert!(verdict(&r), "{r:?}");
assert_eq!(r.idle.p2p_bytes, 0);
assert!(r.direct.p2p_bytes > 100_000, "{r:?}");
for w in [&r.direct, &r.via_servers] {
    assert!(w.answered > 0 && w.lost == 0, "{w:?}");
    assert!(w.rtt_ms[0] > 0.0 && w.rtt_ms[0] <= w.rtt_ms[1] && w.rtt_ms[1] <= w.rtt_ms[2], "{w:?}");
}
// The contrast: the same exchange through the servers shows up in their bytes.
let row_bytes = (encode(&Frame::Client(ClientMsg::Dir(DirMsg::Update(Update::Publish(bench_row()))))).len() + 4) as u64;
assert!(r.via_servers.server_bytes().saturating_sub(r.idle.server_bytes()) > 2 * r.via_servers.answered * 3 * row_bytes, "{r:?}");

// the_bench_finds_echoers_run_apart: tokio::spawn(echo(t(), addrs.clone(), async { rx.await.ok(); }));
let r = run(&t(), &cluster.addrs, false).await.unwrap();
assert!(verdict(&r) && r.direct.answered > 0 && r.via_servers.answered > 0, "{r:?}");

// a_second_run_on_the_same_cluster_works: two runs in a row, window_ms 500, local echo
assert!(verdict(&first) && verdict(&second));
assert!(second.direct.answered > 0 && second.via_servers.answered > 0, "{second:?}");

// a_server_that_does_not_answer_stops_the_bench: no cluster; a port bound then closed
let err = run(&t(), &[dead.clone()], true).await.unwrap_err();
assert!(err.to_string().contains(&dead), "{err}");
```

`bench_row()` is a pinger row as the bench makes it, with an empty `addr`, so it's a lower bound.

- [ ] **Step 2: Run them to verify they fail**

Run: `bash $RUN --test peer_bench`
Expected: compile error, no `run` or `echo` in `peer::bench`.

- [ ] **Step 3: Implement `run` and `echo` as described above**

- [ ] **Step 4: Run the tests to verify they pass**

Run: `bash $RUN --test peer_bench ';;' --lib peer::bench`
Expected: 4 + 5 passed.

- [ ] **Step 5: Add the mutation entries** (`["--test", "peer_bench"]`)

| Mutation | Caught by |
|---|---|
| the missing-status error → skip the missing server | `a_server_that_does_not_answer_stops_the_bench` |
| the echoer's `Caps(version)` answer → `Caps::NONE` | `one_bench_run_on_three_real_nodes` |

- [ ] **Step 6: Commit**

```bash
git add src/peer/bench.rs tests/peer_bench.rs tools/mutation_check.py
git commit -m "The bench: idle, direct and via-the-servers windows on real servers, with echoers found through the directory (D104)"
```

---

### Task 4: The tool and the docs

**Files:**
- Create: `src/bin/rm-p2pbench.rs`
- Modify: `tests/peer_bench.rs`
- Modify: `docs/design-log.md` (D104 after D103)
- Modify: `docs/phase2-work-distribution.md` (the "Direct P2P after discovery" status line)

**Interfaces:**
- Consumes: `bench::{BenchConfig, run, echo, verdict, BenchReport}`.

The tool:
- Flags: `--servers a,b,c` (required), `--pairs`, `--rate`, `--window-s`, `--zone-base`, `--listen`, `--advertise`, `--json PATH`, `--echo`, `--remote-echo`. Argument parsing follows the style of `rm-load`.
- `--echo` runs `echo(cfg, servers, std::future::pending())`.
- Otherwise it runs `run(&cfg, &servers, !remote_echo)`, prints the table from the spec's sketch, and prints a line saying which layout produced it: "one PC: the direct path is local TCP", or "echoers in another process (--remote-echo)".
- It ends with `the servers carried no P2P: yes|no`. With `--json` it also writes the report.
- Exit codes: 0 when the verdict is yes, 1 when it is no, 2 for bad arguments or an error.

- [ ] **Step 1: Write the failing tests in `tests/peer_bench.rs`**

```rust
// the_tool_refuses_bad_arguments
let out = Command::new(env!("CARGO_BIN_EXE_rm-p2pbench")).args(["--pairs", "0", "--servers", "127.0.0.1:1"]).output().unwrap();
assert_eq!(out.status.code(), Some(2));
// the_tool_runs_against_three_real_nodes
let out = Command::new(env!("CARGO_BIN_EXE_rm-p2pbench"))
    .args(["--servers", &cluster.addrs.join(","), "--pairs", "2", "--rate", "50", "--window-s", "1"]).output().unwrap();
assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
assert!(String::from_utf8_lossy(&out.stdout).contains("the servers carried no P2P: yes"));
```

- [ ] **Step 2: Run them to verify they fail**

Run: `bash $RUN --test peer_bench the_tool`
Expected: compile error, `CARGO_BIN_EXE_rm-p2pbench` not defined.

- [ ] **Step 3: Implement the tool**

- [ ] **Step 4: Run them to verify they pass**

Run: `bash $RUN --test peer_bench`
Expected: 6 passed.

- [ ] **Step 5: Write the docs**

- **D104:** in the D103 style (Decision, Alternatives, Why, Left to the team). It records that the counters are socket-level, that the comparison path is directory pushes, that the figures are round trips, the 5% margin, and that a quiet cluster is needed. It also records that `NodeStatus` changed shape, so `rm-ctl`, `rm-load` and `rm-node` must come from the same build on the lab PCs. Left to the team: whether `rm-load` reports `wire_in`/`wire_out`, and whether the report runs the bench on the lab PCs with `--echo` on a second PC.
- **Status line:** in `docs/phase2-work-distribution.md`, "The no-P2P-payload counters still to do" becomes "The no-P2P-payload counters and `rm-p2pbench` built (D104, branch `p2-peer-bench`)."

- [ ] **Step 6: Mutation group and suite of record**

Run the mutation group on a clean LF clone of the branch. Expected: every `P2_PEER` entry CAUGHT, the 47 earlier ones plus 12 new.
Run: `bash $RUN --all-targets --no-fail-fast -- --test-threads=1`
Expected: every test passes.

- [ ] **Step 7: Commit**

```bash
git add src/bin/rm-p2pbench.rs tests/peer_bench.rs docs/design-log.md docs/phase2-work-distribution.md
git commit -m "rm-p2pbench: the servers' bytes idle, during a direct exchange and through the servers, with round trips and a verdict (D104)"
```
