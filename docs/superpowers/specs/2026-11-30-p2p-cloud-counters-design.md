# The servers carry no P2P: counters and a bench (student 1, design log D104)

## Intent

Student 1's code list in `docs/phase2-work-distribution.md` asks for "counters showing that the cloud
carries no P2P payload", and the measurements "P2P delivery latency (p50, p95, p99) against the cloud
path; bytes on the servers during a P2P exchange". Both feed the report and the demo (direct P2P
exchange). The claim to prove: once peers have found each other through the directory, what they say
to each other never passes through a server, in any form.

Today the servers count messages and bytes by type (`NetCounters` in `NodeStatus`), but:

- a P2P frame that reaches a server is skipped without being counted (`net::connection`,
  `Frame::P2p(_) => continue`), so "zero" cannot be shown;
- the counts miss traffic: replies to clients are counted as 0 bytes (`MsgClass::ClientOut, 0`),
  bytes a server receives from the other servers are not counted, nor are claim answers;
- nothing compares the servers' bytes while peers talk with their bytes while peers are quiet.

## Goals

1. Every server counts every byte it reads and writes, on every connection, and separately every P2P
   frame that reaches it.
2. A bench, `rm-p2pbench`, that runs peers against real servers (three local ones or the lab PCs) and
   prints, for an idle period, a period of direct exchange, and a period of the same exchange through
   the servers: the servers' bytes, the P2P bytes, the P2P frames at the servers, and the round-trip
   delay p50/p95/p99 of each path. It ends with a verdict: the servers carried no P2P, yes or no.
3. An automated test that runs the bench on three in-process servers and checks the verdict on every
   CI run.

## Non-goals

- Load at scale (thousands of peers): that is `rm-load --peers` (student 6).
- Changing `rm-load` (student 6's file).
- The P2P dashboard panel (student 2).
- Windows CI (a separate item of student 1's list).

## Anti-goals

- A server byte count that misses some traffic. A total that leaves something out proves nothing.
- A delay comparison that favours one path through the layout of the machines without saying so.
- Changing what the existing counters mean: Phase 1 results must read the same.

## Constraints

Rust 2021, `rust-version` 1.75, no new crates. Tests pass on Windows and Linux. No names or student
IDs in tracked files. Design log numbers D100-D109 (this is D104).

## Approaches (chosen by the user on 2026-11-30)

**What the servers count.**
(a) Add a P2P class to the existing counts by type. Rejected: those counts miss traffic (above), so a
"server bytes" figure built from them would be low and the proof weak.
(b) **Chosen:** count every frame read and written at the socket level, whatever it is, plus a separate
count of P2P frames that reach a server.

**What P2P is compared against.**
(a) A request and its reply to the servers. Rejected: it is not one peer telling another something.
(b) **Chosen:** one peer telling another through the servers, the way the system already works without
P2P: peer A changes its directory row, the servers push the change to peer B, which subscribes to A's
zone.

**Scope.** (1) only the zero counter, or (2) the counter plus the before/after bench. **Chosen: (2).**

## Design

### 1. Server counters (`src/net.rs`, `src/types.rs`, `src/directory/net.rs`)

`NetCounters` gains three pairs `(frames, bytes)`, added after the existing fields:

- `wire_in`: every frame a server reads, on any connection, counted before decoding: frames from
  clients, from the other servers, admin requests, frames skipped while the node is silent, frames
  that do not decode, and claim answers read on a server's claim links (`claim_link`).
- `wire_out`: every frame a server writes: to the other servers (`peer_writer`), to clients
  (`reply_writer`: replies, admin answers, directory pushes) and to resources (claims).
- `p2p_in`: frames read by a server that decode as `Frame::P2p`. It should stay 0 forever. The frame
  is still skipped, as today (D100).

Bytes are the frame plus its 4-byte length prefix, as the existing counters. The existing per-type
counts do not change. `rm-ctl status` shows `wire_in`, `wire_out` and `p2p_in` per node (layout left
to the builder).

### 2. The bench core (`src/peer/bench.rs`, student 1's file)

Library code, so the tool and the test run the same thing.

**Peers.** `pairs` pairs (default 10). Pair *i* has a pinger in zone `zone_base + 2i` and an echoer in
zone `zone_base + 2i + 1` (default `zone_base` 200; zones must stay below `planner::ZONES`, 256, so
the tool refuses a `zone_base + 2 * pairs` above 256). Pingers are on one `PeerHost`, echoers on
another (in the same process, or in a second bench process with `--echo`, below). Each peer subscribes
(`Client::dir_subscribe`, filter on the partner's zone) to its partner's zone. The pinger side finds
the echoers' rows through the directory (a zone query), so their addresses come from discovery, as in
the real flow, and waits until all are found (at most 30 s, then it stops with an error).

Echoers do not know which window is running: they always answer both kinds of ping.

**Three windows** of `window` each (default 30 s), in this order, with the servers' `NodeStatus` read
from every server before and after each one:

1. **Idle.** Peers are registered and heartbeat; nothing else is sent.
2. **Direct.** Each pinger sends a ping envelope to its echoer over its `PeerHost`; the echoer answers
   with an envelope back as soon as it receives it; the pinger times the round trip from its send to
   the answer's `Received`. Body: `Body::Summary` of a fixed made-up incident, the type the workload
   sends, so the size is realistic. The ping's number is the incident's ID, and the answer carries
   the same body back.
3. **Via the servers.** The same exchange, but a ping is a change of the pinger's row
   (`PeerHost::change(id, |_| {})`, version + 1), seen by the echoer through its subscription
   (`SubEvent::Up` with a higher version); the answer is a change of the echoer's row that sets its
   `caps` to the pinger's row version it answers (nothing in the bench queries echoers by
   capability), seen by the pinger the same way. Heartbeats keep the version, so they are never taken
   for a ping.

In both, a pinger takes as the answer only one that names its outstanding ping: a late answer to a
ping already counted as lost is ignored, not taken for the next one's.

**Pacing.** Stop-and-wait per pair: one ping outstanding; the next is sent `1000 / rate` ms after the
previous one was sent, or when its answer arrives, whichever is later (default `rate` 20 per second
per pair). A ping not answered within 5 s counts as lost, and the pair goes on.

**Round trips, not one-way delays.** Both paths are timed on one clock, in the pinger's process, so no
clock agreement between machines is needed: direct is A → B → A, via the servers is
A → servers → B → servers → A.

**The report**, per window: the servers' `wire_in` and `wire_out` bytes (summed over the servers) and
per second; P2P frames at the servers (the window's delta, and the total since each server started);
P2P bytes (the delta of `bytes_out + bytes_in` on the pingers' link, which sees every P2P byte of the
pairs, whether the echoers are in this process or not); pings sent, answered, lost; and for the
direct and via-servers windows the round trip p50/p95/p99 (`stats::percentile`).

**The verdict** (a pure function of the report, tested on its own): the servers carried no P2P if
`p2p_in` is 0 on every server, and the servers' bytes (`wire_in + wire_out`, summed over the servers)
in the direct window exceed those of the idle window by at most 5% of the P2P bytes in the direct
window. The 5% absorbs heartbeat timing noise between windows.

### 3. The tool (`src/bin/rm-p2pbench.rs`)

A thin command line around the core. Flags: `--servers a,b,c` (required), `--pairs`, `--rate`,
`--window-s`, `--zone-base`, `--listen` and `--advertise` (for its `PeerHost`s), `--json PATH` (the
report as JSON), and:

- `--echo`: host the echoers only and answer pings until stopped (for a second PC);
- `--remote-echo`: host the pingers only, and find the echoers in the directory.

Run on one PC, the direct path is local TCP; for figures across the network, run `--echo` on a second
PC. The tool prints the table and the verdict, and exits 1 when the verdict is no, so a script can use
it.

### 4. Tests

- **Unit, `src/net.rs`:** a server counts a frame it reads in `wire_in` (exactly its length + 4), a
  reply it writes in `wire_out`, a P2P frame in `p2p_in` and `wire_in`, and a frame skipped while
  silent in `wire_in`.
- **Unit, `src/peer/bench.rs`:** the verdict is no when a server counted one P2P frame, and no when the
  servers' bytes grew by more than 5% of the P2P bytes; yes otherwise.
- **Integration, `tests/peer_bench.rs`:** three in-process servers in directory mode (as in
  `tests/peer_host.rs`), the bench with short windows (a few pairs, about 2 s each):
  - the verdict is yes, and `p2p_in` is 0 on every server;
  - every ping is answered in both exchange windows;
  - the via-servers window makes the servers' bytes exceed the idle window's by more than the bytes
    of the row changes it made (each change reaches three servers). This is the contrast: it shows
    the counters see traffic, so a broken counter cannot pass the first check by counting nothing;
  - the report has all three delay percentiles for both paths.
- **Mutation entries** in the `p2-peer` group of `tools/mutation_check.py` for each counter and the
  verdict's two conditions.

### 5. Docs

Design log D104; the status line and student 1's file list in `docs/phase2-work-distribution.md`.

## Known limits

- The bench's own status reads add a small, fixed number of server bytes to each window (the same in
  each).
- On one PC the direct path never crosses the network, so it looks faster than it would between two
  devices; the report must say which layout produced its figures (`--echo` on a second PC for network
  figures).
- `wire_in` and `wire_out` count frames, not TCP/IP headers or retransmissions.
- The bench needs a quiet cluster: other clients running at the same time (`rm-load`, or anyone
  subscribed to the bench's zones) add server bytes the bench cannot tell apart from its own.

## Left to the builder

The `rm-ctl` layout, the JSON shape, the exact names in `bench.rs`, and whether the test cluster helper
is copied from `tests/peer_host.rs` or shared.

## Branch

A new branch `p2-peer-bench`, cut from `p2-peer-host` (the bench needs `PeerHost`).
