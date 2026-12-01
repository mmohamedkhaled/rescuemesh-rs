# TCP Peer Link Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `peer::net::TcpLinks`, a `PeerLink` over real TCP sockets that runs `peer::link::LinkCore` unchanged, with lazy connections, idle close, backoff, the wire budget that keeps promise 1, and handover of connections from another listener.

**Architecture:**
- `TcpLinks` owns one `LinkCore`, a bounded inbox of arrived frames, and one bounded queue per destination address. Each address's queue feeds a spawned task that connects and writes.
- Every connection, in or out, has a reader that pushes `(frame, reply handle, Instant)` into the inbox. `poll(now)` drains the inbox into `LinkCore`, writes each `Ack` to the handle it came with, runs `on_tick`, and queues the transmits.
- Tasks are spawned through a stored `tokio::runtime::Handle` and all stop when a `watch` sender owned by `TcpLinks` is dropped.

**Tech Stack:** Rust 2021 (rust-version 1.75), tokio 1.53 (`net`, `io-util`, `sync`, `time`, `rt-multi-thread`, `macros`), bincode 1.3.

**Spec:** `docs/superpowers/specs/2026-11-28-tcp-peerlink-design.md`. It builds on `2026-11-28-simlinks-design.md` and `2026-11-27-peer-contract-design.md`.

## Global Constraints

- The contract (D100) does not change: `Outgoing`, `LinkEvent`, `PeerLink { send, poll }`, `P2pFrame`, `Envelope::check`, promises 1-7. `LinkCore`'s rules do not change. The only change to `link.rs` is the shared helper `drop_events_of`.
- On the wire, a frame is `net::encode(&Frame::P2p(..))` behind `net::write_frame`'s 4-byte big-endian length.
- No new crates. Nothing newer than Rust 1.75. Tokio features as in `Cargo.toml`.
- `send` and `poll` never block and never await. Every queue is offered with `try_send`; a full one drops the frame. Tasks are spawned with the `Handle` captured in `start`, never with `tokio::spawn`.
- Bounded: `queue_len` per address, `inbox_len`, `max_links`. The reader checks the announced length against `MAX_P2P_FRAME` before allocating.
- `TcpLinks` and `P2pAcceptor` are `Send`. `P2pAcceptor` is also `Clone + Sync`. Not test-only.
- Student 1's files only: `src/peer/net.rs`, `src/peer/link.rs`, `src/peer/sim.rs` (to call the moved helper), `src/peer/mod.rs`, `tests/peer_tcp.rs`, `tools/mutation_check.py` (`P2_PEER`), `docs/design-log.md`.
- No names or student IDs in tracked files; roles such as "student 1" are fine.
- Comments: plain sentences that say what and why, citing D102. Commit messages: a plain sentence, no `feat:` prefix, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Tests:
  - on `127.0.0.1`, port 0;
  - `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]`;
  - green with `--test-threads=1`;
  - no assertion finer than about 50 ms of timing.
- Cargo runs in WSL from Git Bash, with `REPO` the checkout's WSL path:
  ```bash
  MSYS_NO_PATHCONV=1 wsl.exe -e bash -l -s <<'EOF'
  cd "$REPO"
  CARGO_TARGET_DIR=~/rm-target-direct cargo test --release <ARGS>
  EOF
  ```
  The suite of record is `--all-targets --no-fail-fast -- --test-threads=1`. The mutation group runs on an LF clone of the branch (`git clone -b p2-peer-tcp "$REPO" ~/rm-mut-p2tcp`), with `CARGO_TARGET_DIR=~/rm-target-mut python3 tools/mutation_check.py --group p2-peer`. Windows is not run; say so in the PR.

## Review Focus

1. **A link used from a plain thread.** `rm-load` may move the link out of a tokio task. A `send` or `poll` from a `std::thread` must not panic, which is why spawns go through the stored `Handle`. Test: `a_link_can_be_driven_from_a_plain_thread` (Task 1).
2. **A receiver that never reads.** Its kernel buffer fills and the sender's write blocks. Every `poll` must still return quickly, the connection must be aborted within the stall limit, and every send must end. Test: `a_receiver_that_never_reads_cannot_block_the_sender` (Task 2).
3. **An address that is not an address** (`"not-an-address"`, `"127.0.0.1:99999"`, `""`). The send ends in `GaveUp` with no panic, and connects are counted as failed. Test: `a_malformed_address_gives_up_without_panicking` (Task 2).
4. **More destinations than `max_links`.** Frames for a new address are dropped and counted, the link count never exceeds the limit, and the sends end in `GaveUp`. Test: `more_addresses_than_max_links_are_dropped_not_grown` (Task 2).
5. **A link dropped after its runtime is gone.** `Drop` must not panic or block, as at process exit or at the end of a test runtime. Test: `dropping_a_link_after_its_runtime_is_gone_does_not_panic` (Task 1).

---

### Task 1: `TcpLinks` over real sockets: connections, handover, shutdown

**Files:**
- Create: `src/peer/net.rs`
- Modify:
  - `src/peer/link.rs`: add the helper;
  - `src/peer/sim.rs`: its private `drop_events_of` calls the helper. Keep the method and its call sites, so the mutation entries' text still matches;
  - `src/peer/mod.rs`: add `pub mod net;` and the docs line.
- Test: `tests/peer_tcp.rs`

**Interfaces:**
- Consumes:
  - `LinkCore::{new, serve, forget, stop_serving, send, on_frame, on_tick, next_due, counters}`, `LinkTimers`, `LinkCounters`, `Step`, `Arrival`;
  - `peer::{Outgoing, LinkEvent, PeerLink}`, `peer::msg::{P2pFrame, PeerId, MsgId, MAX_P2P_FRAME}`;
  - `net::{encode, write_frame}`, `types::Frame`.
- Produces:
  ```rust
  // link.rs
  /// Drop the queued events that belong to `peer`: Received with to == peer, Delivered with from == peer, GaveUp with from == peer.
  pub fn drop_events_of(events: &mut Vec<LinkEvent>, peer: PeerId);
  // net.rs
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub struct TcpConfig { pub timers: LinkTimers, pub connect_timeout_ms: u64, pub backoff_first_ms: u64, pub backoff_max_ms: u64,
      pub idle_ms: u64, pub stall_ms: u64, pub queue_age_ms: u64, pub inbox_age_ms: u64,
      pub queue_len: usize, pub inbox_len: usize, pub max_links: usize }
  // Default: timers = LinkTimers { remember_ms: 30_000, ..Default::default() }, 1_000, 200, 1_600, 30_000, 5_000, 1_000, 5_000, 4_096, 65_536, 4_096
  #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
  pub struct TcpCounters { pub link: LinkCounters, pub connects: u64, pub connect_failed: u64, pub accepted: u64, pub adopted: u64,
      pub closed_idle: u64, pub aborted_stalled: u64, pub write_failed: u64, pub dropped_queue_full: u64, pub dropped_down: u64,
      pub dropped_no_link: u64, pub dropped_stale_queue: u64, pub dropped_stale_inbox: u64, pub dropped_reply: u64,
      pub bad_frames: u64, pub too_large_frames: u64, pub delivers_out: u64, pub acks_out: u64, pub bytes_out: u64, pub bytes_in: u64 }
  pub struct TcpLinks { /* private */ }
  impl TcpLinks {
      pub async fn start(listen: Option<&str>, cfg: TcpConfig) -> io::Result<TcpLinks>;
      pub fn addr(&self) -> Option<&str>;
      pub fn acceptor(&self) -> P2pAcceptor;
      pub fn add_peer(&mut self, peer: PeerId);
      pub fn restart(&mut self, peer: PeerId);
      pub fn remove_peer(&mut self, peer: PeerId);
      pub fn next_due(&self) -> Option<u64>;
      pub fn wake(&self) -> Arc<Notify>;
      pub fn counters(&self) -> TcpCounters;
  }
  impl PeerLink for TcpLinks {}
  impl Drop for TcpLinks {}
  #[derive(Clone)] pub struct P2pAcceptor { /* private */ }
  impl P2pAcceptor {
      pub fn adopt(&self, stream: TcpStream);
      pub fn adopt_after(&self, rd: OwnedReadHalf, wr: OwnedWriteHalf, first: P2pFrame);
  }
  ```
  Byte counts include the 4-byte prefix (`bytes.len() + 4`), as `NetStats` does.

- [ ] **Step 1: Write the failing tests in `tests/peer_tcp.rs`**

  Helpers:
  - `fast() -> TcpConfig`:
    - `timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 }`;
    - `connect_timeout_ms: 200`, `backoff_first_ms: 50`, `backoff_max_ms: 200`;
    - `idle_ms: 300`, `stall_ms: 500`, `queue_age_ms: 200`, `inbox_age_ms: 500`;
    - the rest as `Default`.
  - `async fn bound(cfg: TcpConfig, clock: &Clock) -> TcpLinks`: `start(Some("127.0.0.1:0"), cfg)`, then `poll(clock.ms())` once.
  - `fn big_env(ids, from, to) -> Envelope`: a `Body` sized so that `deliver_len` is between 25 KiB and 40 KiB. Task 2 uses it.
  - `env(ids, from, to)` as in `tests/peer_sim.rs`.
  - `async fn drive(links: &mut [TcpLinks], clock: &Clock, ms: u64) -> Vec<Vec<(u64, LinkEvent)>>`: polls every link at `clock.ms()`, sleeps 2 ms, and repeats for `ms` milliseconds. It returns each link's events with their times.
  - Raw-socket helpers built on `net::{write_frame, read_frame, encode}`.

  Tests:
  - `an_envelope_crosses_real_sockets_and_is_acknowledged`:
    - A serves 1 and B serves 2. A sends `env(1→2)` to `B.addr()`, then the test drives for 300 ms.
    - Events: B gets exactly `[Received(env)]`, and A gets exactly `[Delivered { from: 1, to: 2, id }]`.
    - Counters: `A.connects == 1` and `B.accepted == 1`.
    - Bytes: `A.bytes_out == A.delivers_out * (deliver_len(&env) + 4)`, and `B.acks_out >= 1`.
  - `many_sends_to_one_address_share_one_connection`: B serves 2 and 3, and A sends 100 envelopes, alternating between them. All 100 are `Delivered`, and `A.connects == 1`.
  - `a_bad_envelope_is_never_received_over_tcp`: an `env` with `id.incarnation = 0`. B has no `Received` and `B.link.refused >= 1`. A gets one `GaveUp` between 1_000 and 1_300 ms after the send.
  - `an_oversized_frame_closes_the_connection_without_reading_it`: a raw socket writes the length `100_000u32` (big-endian) and no body. Within 1 s, `B.too_large_frames == 1`, and the raw socket reads EOF or an error. A's normal send to B is then `Delivered`.
  - `garbage_or_a_non_p2p_frame_closes_only_that_connection`: one raw socket sends a length-prefixed `[0xff; 16]`, another sends `Frame::Client(ClientMsg::Admin(AdminReq::Status))`. `B.bad_frames == 2`, and A's send to B is still `Delivered`.
  - `a_copy_sent_twice_is_received_once_and_acked_twice`: a raw socket writes the same `Deliver(env)` twice while B is driven. B gets exactly one `Received`, and the raw socket reads two `Frame::P2p(P2pFrame::Ack { from: env.to, to: env.from, id: env.id })`.
  - `one_id_to_two_peers_behind_one_address_reaches_both`: one `id`, sent to 2 and to 3 at B. B gets two `Received`, and A gets two `Delivered`.
  - `a_handed_over_connection_works_like_an_accepted_one`:
    - B starts with `start(None, fast())`. A test listener accepts two connections:
      - for the first, it reads one frame, decodes `Frame::P2p(f)`, and calls `adopt_after(rd, wr, f)`;
      - the second it passes whole with `adopt`.
    - Senders A1 and A2 each send to the test listener's address.
    - Both envelopes are `Received` at B and `Delivered` at their senders. `B.adopted == 2` and `B.accepted == 0`.
  - `dropping_a_link_frees_its_port_and_stops_its_tasks`:
    - A raw socket delivers `env` to B, and B gets `Received`.
    - The test drops B, then binds `TcpLinks` on B's address, retrying every 10 ms; it succeeds within 1 s.
    - A new raw socket writes the same `Deliver(env)`, and the new link gets `Received` again.
    - A's next send to that address is `Delivered`.
  - `refused_settings`: each of these gives `ErrorKind::InvalidInput`:
    - `stall_ms: 20_000` with otherwise default settings (budget 26 s > 24 s);
    - `timers.first_resend_ms: 0`;
    - `backoff_first_ms > backoff_max_ms`;
    - zero `connect_timeout_ms`, `idle_ms`, `stall_ms`, `queue_age_ms`, `inbox_age_ms`, `queue_len`, `inbox_len`, `max_links`.

    `TcpConfig::default()` starts.
  - `a_link_can_be_driven_from_a_plain_thread` (Review Focus 1): the test moves A into `std::thread::spawn`, where A sends and polls every 2 ms for 500 ms. B is driven in the test. A gets `Delivered`.
  - `dropping_a_link_after_its_runtime_is_gone_does_not_panic` (Review Focus 5): a plain `#[test]` builds a runtime, starts a link with a send pending, drops the runtime, then drops the link.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test --release --test peer_tcp`
  Expected: compile error, `unresolved import rescuemesh::peer::net`.

- [ ] **Step 3: Implement Task 1's interfaces**

  `start`:
  - It checks the settings first: every zero value in `refused_settings`, `backoff_first_ms <= backoff_max_ms`, the timers `LinkCore::new` would refuse, and `queue_age_ms + stall_ms + inbox_age_ms <= remember_ms - give_up_ms`.
  - It captures `Handle::current()`, binds if asked, and spawns the accept loop. The loop counts `accepted`, sets `set_nodelay`, and serves each connection.

  Connections:
  - **Out.** `transmit` (used by `send` and `poll`) encodes `Frame::P2p(P2pFrame::Deliver(env))` once and offers it to the address's queue with `try_send`. On `Closed`, it drops the entry and spawns a new link task. Before spawning, it prunes closed senders; if `max_links` live links remain, it counts `dropped_no_link`. The link task connects, counts `connects`, calls `set_nodelay` and `set_zero_linger`, and then runs the connection. In this task, a failed connect only counts `connect_failed` and drains the queue into `dropped_down`; backoff is Task 2.
  - **In.** Each accepted or adopted connection gets its own reply queue (`queue_len`).
  - **Readers.** Every reader reads a `u32` length. Over `MAX_P2P_FRAME`, it counts `too_large_frames` and closes the connection. It then reads the body; a body that doesn't decode as `Frame::P2p` counts `bad_frames` and closes. Otherwise it counts `bytes_in`, pushes an `Inbound { frame, reply, at: Instant::now() }` with `send().await`, and calls `notify_one`.
  - **Writers.** Every writer counts `delivers_out`, `acks_out` and `bytes_out`.

  `poll`:
  - It drains the inbox with `try_recv` and runs `on_frame`. Each reply is encoded and offered with `try_send` to the handle the frame came with; a failure counts `dropped_reply`.
  - It then runs `on_tick` and transmits.
  - It returns `std::mem::take(&mut self.events)`.

  Other members:
  - `send` uses the last poll's time.
  - `next_due` is `Some(now)` when events are queued or the inbox is not empty, otherwise `LinkCore::next_due()`.
  - `restart` and `remove_peer` call `forget` or `stop_serving`, then `drop_events_of`.

  Shutdown:
  - Every task, the accept loop included, `select!`s on its own clone of the `watch::Receiver<()>`; `changed()` returning `Err` means stop.
  - `Drop` only drops the sender. It must not spawn or block.

  `mod.rs`:
  - Name `net::TcpLinks` next to `SimLinks`.
  - Add one sentence: a driver on TCP waits on `wake()` or until `next_due()`.

- [ ] **Step 4: Run the tests, the `SimLinks` tests and the library tests**

  Run: `cargo test --release --test peer_tcp`, then `--test peer_sim`, then `--lib peer::`
  Expected: all pass.

- [ ] **Step 5: Commit**

  ```bash
  git add src/peer/net.rs src/peer/link.rs src/peer/sim.rs src/peer/mod.rs tests/peer_tcp.rs
  git commit -m "The TCP peer link: LinkCore over real sockets, connections opened on first use, Acks on the arriving connection, handover from another listener (D102)"
  ```

### Task 2: Failure handling: backoff, idle close, and the wire budget

**Files:**
- Modify: `src/peer/net.rs`
- Test: `tests/peer_tcp.rs`

**Interfaces:**
- Consumes: Task 1's types; the `TcpConfig` fields `connect_timeout_ms`, `backoff_*`, `idle_ms`, `stall_ms`, `queue_age_ms`, `inbox_age_ms`.
- Produces: no new public names. The test file gains `struct Proxy`, which Task 3 extends:
  ```rust
  impl Proxy {
      async fn start(target: &str) -> Proxy;  // listens on 127.0.0.1:0 and forwards both ways
      fn addr(&self) -> String;
      fn hold(&self, ms: u64);              // hold client→target bytes this long before forwarding (0: off)
      fn resets(&self) -> u64;              // client sides that ended with ConnectionReset
      fn eofs(&self) -> u64;                // client sides that ended with a normal close
  }
  ```
  On a reset from the client, the proxy drops what it holds and closes the target side. On EOF, it forwards what it holds (each chunk once its time comes), then closes the target side.

- [ ] **Step 1: Write the failing tests**

  - `an_idle_connection_closes_and_the_next_send_reopens_it`:
    - A sends to B and the test drives for 200 ms; the send is `Delivered`.
    - The test drives for 600 ms more, then A sends again and the test drives for 200 ms.
    - Both sends are `Delivered`, `A.closed_idle >= 1` and `A.connects == 2`.
  - `a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off`:
    - The test binds a listener on port 0, keeps its address and drops it. A sends there and the test drives for 1_300 ms.
    - A gets one `GaveUp`, 1_000 to 1_300 ms after the send.
    - `1 <= A.connect_failed <= 8`.
  - `a_receiver_that_starts_late_still_gets_the_envelope`:
    - The address is reserved the same way. A sends there.
    - At 300 ms, B starts on that address.
    - A gets `Delivered` before 1_000 ms, and B gets exactly one `Received`.
  - `a_stalled_connection_is_aborted_and_its_frames_never_arrive_late`:
    - A `Proxy` sits in front of B with `hold(2_000)`. A sends to the proxy, and the test drives for 3_000 ms.
    - A gets `GaveUp`, `A.aborted_stalled >= 1`, and B has no `Received`.
    - `proxy.resets() >= 1` and `proxy.eofs() == 0`.
  - `a_slow_poll_drops_stale_arrivals`:
    - A sends to B. A is driven for 700 ms, but B is not polled.
    - After that, both are driven for 500 ms.
    - `B.dropped_stale_inbox >= 1`, B gets exactly one `Received`, and A gets `Delivered`.
  - `a_receiver_that_never_reads_cannot_block_the_sender` (Review Focus 2):
    - A raw listener accepts and never reads. A sends 500 `big_env`s to it, and the test drives for 1_500 ms.
    - Every `poll` and `send` call takes under 100 ms.
    - `A.aborted_stalled + A.write_failed >= 1`, and all 500 sends end in `GaveUp`.
  - `a_frame_that_waited_too_long_in_its_queue_is_dropped`:
    - A raw listener accepts, reads 16 KiB every 20 ms, and never acks. A sends 500 `big_env`s to it, and the test drives for 1_500 ms.
    - `A.dropped_stale_queue >= 1`, and all 500 sends end in `GaveUp`.
  - `a_malformed_address_gives_up_without_panicking` (Review Focus 3): sends to `"not-an-address"`, `"127.0.0.1:99999"` and `""` each give one `GaveUp`, and `A.connect_failed >= 3`.
  - `more_addresses_than_max_links_are_dropped_not_grown` (Review Focus 4): with `max_links: 4`, A sends to 10 dead addresses (reserved as above). `A.dropped_no_link >= 1`, and all 10 sends end in `GaveUp`.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test --release --test peer_tcp`
  Expected: the idle, backoff, stall, slow-poll and never-reads tests fail. For example, `closed_idle == 0`, `connect_failed` above 8, `aborted_stalled == 0`, `dropped_stale_inbox == 0`, and the never-reads test sends that never end. Tests that already pass are noted, not changed.

- [ ] **Step 3: Implement the failure rules in `net.rs`**

  - **Connect and backoff.** `connect` runs under `timeout(connect_timeout_ms)`. A failed connect, a stall abort, a failed write, a bad frame and a peer's close are all failures:
    1. count the failure;
    2. drain the queue into `dropped_down`;
    3. sleep the backoff (`select!` with shutdown);
    4. drain the queue again into `dropped_down`;
    5. wait for the next frame.

    The backoff starts at `backoff_first_ms` and doubles up to `backoff_max_ms`; a successful connect resets it.
  - **Idle.** An outgoing connection with no frame either way for `idle_ms` closes, counts `closed_idle`, and ends its link task. Incoming connections close after `2 * idle_ms`, a safety net for senders that vanished. That way the sender's idle close always comes first, and the idle test is not a race between the two ends. This refines the spec's single `idle_ms`: ledger it as a ruling.
  - **Queue age.** A dequeued frame older than `queue_age_ms` counts `dropped_stale_queue` and is not written.
  - **Stall list.** Each outgoing connection keeps a `VecDeque<(Key, Instant)>`, shared with its reader:
    - a `Deliver` is pushed just before it is written;
    - a read `Ack` with key `k` pops entries from the front up to and including the first entry equal to `k` (an absent `k` changes nothing);
    - the writer aborts the connection (`aborted_stalled`) when the front entry is older than `stall_ms`. It checks before each write and on a tick of `max(stall_ms / 5, 10)` ms while waiting for frames.
  - **Write deadline.** Each write plus flush runs under a deadline: the earlier of `now + stall_ms` and the front entry's `Instant + stall_ms`. Missing it counts `write_failed`. Reply writers on incoming connections use `now + stall_ms`.
  - **Closing.** Every outgoing close is abortive (zero linger from Task 1), so the kernel never sends held bytes late.
  - **Inbox age.** In `poll`, an inbox frame whose `at` is older than `inbox_age_ms` counts `dropped_stale_inbox` and is not passed to `LinkCore`.

- [ ] **Step 4: Run the tests**

  Run: `cargo test --release --test peer_tcp`, then `--test peer_sim`
  Expected: all pass. Run `peer_tcp` three times in a row; it is green every time.

- [ ] **Step 5: Commit**

  ```bash
  git add src/peer/net.rs tests/peer_tcp.rs
  git commit -m "TCP peer link failure rules: backoff, idle close, and the wire budget (queue age, stall abort, inbox age) that keeps promise 1 (D102)"
  ```

### Task 3: The randomized invariant over TCP, the burst, mutation entries and D102

**Files:**
- Modify: `tests/peer_tcp.rs`, `tools/mutation_check.py` (`P2_PEER`), `docs/design-log.md`
- Test: `tests/peer_tcp.rs`

**Interfaces:**
- Consumes:
  - Task 1's API and Task 2's `Proxy`, which gains `fn cut(&self)` (reset every live connection now) and `fn refuse(&self, ms: u64)` (for `ms`, accept and reset at once);
  - `util::SplitMix64::{new, below, range}`.
- Produces: nothing new for other tasks.

- [ ] **Step 1: Write the two tests**

  - `delivery_invariant_holds_over_tcp_with_breaks_and_restarts`, with seeds `1..=5` and `fast()`:
    - **Setup.** Four links `L0..L3`, each serving peers `10*i + 1` and `10*i + 2`, and a `Proxy` in front of each. Sends go to the proxy's address.
    - **Chaos (0 to 3_000 ms).** Every 10 ms a random peer sends to a random peer on another link. Every 100 ms the seed picks one action:
      - `cut` a random proxy;
      - `hold(800)` a random proxy for 400 ms;
      - `refuse(300)` a random proxy;
      - restart a random link: drop it and start it again on the same address, retrying as in Task 1;
      - nothing.
    - **Quiet (3_000 to 5_000 ms).** No faults, and every hold is ended. Sends continue until 4_000 ms.
    - **Checks.** The test tracks `(link, incarnation)`. It checks that:
      - no receiver incarnation logs the same `(from, to, id)` `Received` twice;
      - each send has at most one ending, and exactly one unless its own incarnation was dropped;
      - every send made between 3_200 and 4_000 ms ends in `Delivered`.
    - **Coverage.** Over all seeds, the run made at least one cut, one stall abort (sum of `aborted_stalled`), one refusal and one restart.
  - `ten_thousand_sends_in_one_burst_all_end`: default config. A sends 10_000 envelopes from 1 to 2 at B in one call loop, and the test drives until all have ended or 15 s have passed.
    - All 10_000 are `Delivered`.
    - `A.connects <= 2`.
    - The test prints the elapsed time and the counters.

- [ ] **Step 2: Run them**

  Run: `cargo test --release --test peer_tcp delivery_invariant ten_thousand`
  Expected: both pass. If one fails, find the cause in `net.rs` with superpowers:systematic-debugging; don't weaken the assertion.

- [ ] **Step 3: Add the mutation entries**

  Add to `P2_PEER` under a `# The TCP link (peer/net.rs, D102)` comment. Each entry's original text is copied exactly from `net.rs`, and each runs with `["--test", "peer_tcp"]`:

  | Rule | Mutation | Caught by |
  |---|---|---|
  | read limit | length check → `false` | `an_oversized_frame_closes_the_connection_without_reading_it` |
  | `Ack` on the arriving connection | reply dropped instead of offered | `an_envelope_crosses_real_sockets_and_is_acknowledged` |
  | queue age | check → `false` | `a_frame_that_waited_too_long_in_its_queue_is_dropped` |
  | stall abort | check → `false` | `a_stalled_connection_is_aborted_and_its_frames_never_arrive_late` |
  | zero linger | call removed | the same test (`proxy.eofs() == 0`) |
  | inbox age | check → `false` | `a_slow_poll_drops_stale_arrivals` |
  | idle close | timeout → never | `an_idle_connection_closes_and_the_next_send_reopens_it` |
  | backoff | the sleep removed, so it reconnects on the next frame | `a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off` (`connect_failed` over 8) |
  | budget check | → `true` | `refused_settings` |
  | `adopt_after`'s first frame | not pushed to the inbox | `a_handed_over_connection_works_like_an_accepted_one` |

- [ ] **Step 4: Run the mutation group on an LF clone**

  Run: in WSL, `rm -rf ~/rm-mut-p2tcp && git clone -q -b p2-peer-tcp "$REPO" ~/rm-mut-p2tcp && cd ~/rm-mut-p2tcp && CARGO_TARGET_DIR=~/rm-target-mut python3 tools/mutation_check.py --group p2-peer`. Commit Steps 1-3 first, so the clone has them.
  Expected: every entry `CAUGHT`. A mutant that survives is either an entry whose text doesn't match (fix the entry) or a test that misses the rule (strengthen the test).

- [ ] **Step 5: Write D102 in `docs/design-log.md`**

  Add `### D102. The TCP peer link: LinkCore over real sockets, and a wire budget for promise 1 (2026-11-28)` after D101, in D101's form (Decision, Alternatives, Why, Left to the team). It covers:
  - approach A, with B as the alternative;
  - one connection per direction;
  - the 30 s memory and the 11 s budget;
  - `Ack`s written at poll, and `wake`;
  - the zero-linger abort;
  - what is left to students 5, 6 and 2 (from the spec).

- [ ] **Step 6: Run the suite of record, then commit**

  Run: `cargo test --release --all-targets --no-fail-fast -- --test-threads=1`
  Expected: every test passes. Note the count.

  ```bash
  git add tests/peer_tcp.rs tools/mutation_check.py docs/design-log.md
  git commit -m "Randomized delivery test over TCP with cuts, stalls and restarts; a 10,000-send burst; mutation entries for the TCP link; design log D102"
  ```
