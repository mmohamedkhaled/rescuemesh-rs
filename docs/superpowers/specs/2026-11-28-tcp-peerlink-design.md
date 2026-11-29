# The TCP peer link (Phase 2, student 1): design

2026-11-28. Status: proposed. Design log entry: D102. Builds on the peer contract (D100, PR #2) and
on `SimLinks` and the receipt protocol (D101, PR #3).

## Why

`SimLinks` lets the team build and test on a fake network. The demo (a direct P2P exchange), student
1's measurements (P2P delivery latency against the cloud path, bytes on the servers) and student 6's
cross-test under `rm-load --peers` need the real one: envelopes between processes, over TCP, on the
lab PCs.

The team plan asks for one connection per pair of peers, opened on first use and closed when idle,
with timeouts, retries with backoff, an `Ack` for each `Deliver`, and duplicates dropped by envelope
ID. The last three already exist in `peer::link::LinkCore`. This piece adds the sockets around it and
the rules that keep the contract's promises when a real network stalls, breaks or restarts.

## Goals

- `peer::net::TcpLinks`: a `PeerLink` over TCP that runs `LinkCore` unchanged, for every peer one
  process hosts.
- Connections opened on first use, one per destination address. Each is closed when idle, and
  reopened with backoff after a failure.
- The same seven promises as `SimLinks`. In particular, no copy reaches the application twice even
  when TCP holds a frame for a long time (a stalled connection, a slow driver).
- It can receive on its own listener (tests, standalone peers), or on connections handed to it by
  another listener (`ClientHost`, later). This is approach A: peers keep one address, `Row::addr`.
- `send` and `poll` never block and never wait on a socket, so a core's driver loop stays the one
  in the contract's module docs.
- Bounded everywhere: queues, frames read from a stranger, and the number of connections.

## Non-goals

- `PeerHost`, and the hookup in `ClientHost`'s listener (student 5's `src/directory/net.rs`). Both
  come in the next piece; the hookup needs student 5's OK. Its intended shape is under "Left to the
  team".
- The cloud's no-P2P counters, the Windows CI job.
- Authentication, encryption, forged `Ack`s. Peers are trusted, as in D100.
- Reusing one connection in both directions. See "Connections".
- A three-node end-to-end test across PCs. That belongs with `PeerHost` and `rm-load`.

## Anti-goals (would make it a failure even if it compiles)

- A `send` or `poll` that blocks on the network, or that needs to be awaited.
- A copy delivered to the application twice because TCP delivered it late.
- A stranger's connection that makes the link allocate more than one frame (64 KiB), or that grows a
  queue without bound.
- Tasks or sockets that outlive the `TcpLinks` that started them, so a restarted process cannot bind
  its port again.
- A protocol that differs from `SimLinks`'s. Rules for resends, `Ack`s and memory stay in `LinkCore`.

## Constraints

- The contract and the frame format as in PR #2 and PR #3. A frame on the wire is
  `net::encode(&Frame::P2p(..))` behind the usual 4-byte big-endian length (`net::write_frame`).
  Nothing in the contract changes.
- No new crates; `rust-version = 1.75`; tokio with the features `Cargo.toml` already has (`sync` has
  `Notify` and `watch`).
- Student 1's own files only: `src/peer/net.rs` (new), `src/peer/link.rs`, `src/peer/mod.rs` (docs),
  `tests/peer_tcp.rs` (new), `tools/mutation_check.py` (the `p2-peer` group), `docs/design-log.md`
  (D102).
- `TcpLinks` must be `Send`, so that `rm-load` can hold it inside a tokio task.

## Approaches (decided)

How P2P traffic reaches a peer at its row address. The directory says `Row::addr` receives both claims
and direct messages, and several simulated clients share one listener there (`ClientHost`). That
listener reads only claim frames today and skips the rest.

| | Approach | Trade-off |
|---|---|---|
| **A** | **Share the listener.** `TcpLinks` can bind its own port, or take connections handed over by another listener. `ClientHost` would hand over any connection whose first frame is `Frame::P2p`. | Rows stay as they are. About five lines in student 5's file, done later with their OK. |
| B | **A second address in each row, for P2P only.** | `ClientHost` doesn't change, but the row format does: student 5's size checks and the saved-snapshot test in CI. |

**Chosen: A** (2026-11-28).

## The design

### Files

- `src/peer/net.rs`: `TcpConfig`, `TcpCounters`, `TcpLinks`, `P2pAcceptor`, and the socket tasks.
- `src/peer/link.rs`: one shared helper, so `SimLinks` and `TcpLinks` drop the queued events of a
  restarted or removed peer by the same rule. This is `SimLinks::drop_events_of`, moved: an `Envelope`
  with `to == peer` for `Received`, `from == peer` for `Delivered` and `GaveUp`. Nothing else in the
  protocol changes.
- `src/peer/mod.rs`: the module list and one docs line on driving the TCP link.
- `tests/peer_tcp.rs`: the tests below, on `127.0.0.1` with real sockets.

### The API

```rust
pub struct TcpConfig {
    pub timers: LinkTimers,        // LinkTimers { remember_ms: 30_000, ..Default::default() }
    pub connect_timeout_ms: u64,   // 1_000
    pub backoff_first_ms: u64,     // 200, doubling after each failed connect
    pub backoff_max_ms: u64,       // 1_600
    pub idle_ms: u64,              // 30_000: no frame either way for this long closes a connection
    pub stall_ms: u64,             // 5_000: see "The wire budget"
    pub queue_age_ms: u64,         // 1_000
    pub inbox_age_ms: u64,         // 5_000
    pub queue_len: usize,          // 4_096 frames waiting per destination address
    pub inbox_len: usize,          // 65_536 frames waiting for a poll
    pub max_links: usize,          // 4_096 outgoing connections
}

pub struct TcpLinks { /* LinkCore, the inbox, the outgoing links, the shutdown signal */ }

impl TcpLinks {
    /// Bind `listen` (or no listener if `None`), check the settings. Must run inside a tokio runtime;
    /// the link keeps its handle and spawns its tasks there.
    pub async fn start(listen: Option<&str>, cfg: TcpConfig) -> io::Result<TcpLinks>;
    pub fn addr(&self) -> Option<&str>;          // the bound address, e.g. "127.0.0.1:41234"
    pub fn acceptor(&self) -> P2pAcceptor;       // Clone + Send + Sync
    pub fn add_peer(&mut self, peer: PeerId);    // serve it (LinkCore::serve)
    pub fn restart(&mut self, peer: PeerId);     // LinkCore::forget + drop its queued events
    pub fn remove_peer(&mut self, peer: PeerId); // LinkCore::stop_serving + drop its queued events
    pub fn next_due(&self) -> Option<u64>;       // now if events or arrivals wait, else LinkCore's
    pub fn wake(&self) -> Arc<Notify>;           // notified when a frame arrives
    pub fn counters(&self) -> TcpCounters;
}
impl PeerLink for TcpLinks { /* send, poll */ }
impl Drop for TcpLinks { /* stop every task, close every socket */ }

impl P2pAcceptor {
    /// A connection accepted elsewhere, untouched.
    pub fn adopt(&self, stream: TcpStream);
    /// A connection whose first frame another listener already read and found to be P2P.
    pub fn adopt_after(&self, rd: OwnedReadHalf, wr: OwnedWriteHalf, first: P2pFrame);
}
```

`TcpConfig::default()` has the values in the comments above. `start` refuses, with
`ErrorKind::InvalidInput`, the timers `LinkCore::new` refuses, and any zero
time or length. It also refuses a wire budget that does not fit:
`queue_age_ms + stall_ms + inbox_age_ms > remember_ms - give_up_ms`. With the defaults that is 11 s
against 24 s.

`TcpCounters` holds `link: LinkCounters` and these counts:
- connections: `connects`, `connect_failed`, `accepted`, `adopted`, `closed_idle`,
  `aborted_stalled`, `write_failed`;
- frames dropped: `dropped_queue_full`, `dropped_down` (link down or backing off), `dropped_no_link`
  (`max_links` reached), `dropped_stale_queue`, `dropped_stale_inbox`, `dropped_reply`;
- frames refused at read: `bad_frames` (not decodable, or not `Frame::P2p`), `too_large_frames`;
- traffic: `delivers_out`, `acks_out`, `bytes_out`, `bytes_in`.

The tasks update them as atomics. Byte counts include the 4-byte length prefix, as `NetStats` does.
`SimLinks` leaves it out.

### Time

`poll(now_ms)` drives `LinkCore`, as on `SimLinks`. A caller passes wall-clock milliseconds, from
`util::Clock` for example, polls once before its first send, and polls again soon after `wake`
fires. `Ack`s are written when the receiver polls, so a driver that sleeps for a second adds a
second to every round trip. A driver waits for whichever comes first: `wake().notified()`, or a
sleep until `next_due()`.

The socket tasks use `Instant` for their own limits: connect timeout, backoff, idle, stall and the
two ages. These are real-time safety limits and do not depend on the caller's clock.

### Connections

- **Out.** The first transmit to an address spawns that address's link: a bounded queue, plus a task
  that connects (`connect_timeout_ms`, `set_nodelay`) and writes frames.
  - A failed connect drops what is queued and backs off: 200 ms, doubling to 1.6 s, reset by a
    successful connect. Frames for an address that is down or backing off are dropped at once. Each
    connect attempt then covers every pending send to that address; `LinkCore` resends anyway.
  - A stall abort or a failed write counts as a failure, like a failed connect: the queue is dropped
    and the link backs off.
  - A full queue drops the frame. When `max_links` addresses have live links, a frame for a new
    address is dropped.
- **In.** Each accepted or adopted connection gets a reader and a writer for its replies.
- **Same handling both ways.** Every connection, in or out, works the same way:
  - The reader reads frames of at most `MAX_P2P_FRAME`. It checks the announced length before
    allocating; a longer one, or bytes that do not decode as `Frame::P2p`, close the connection.
  - Each frame goes to the inbox with the `Instant` it arrived and a handle on that connection's
    writer.
  - A `Deliver`'s `Ack` goes back on the connection the `Deliver` came in on.
  - A connection closes after `idle_ms` with no frame either way; the next transmit reopens it.
  - A write that hasn't finished after `stall_ms` closes its connection (`write_failed`), so a peer
    that stops reading can't hold a writer forever.
- **One connection per direction.** "One connection per pair" becomes one connection per pair of
  processes and direction: A sends on A→B and B's `Ack`s come back on it; B sends on B→A. The
  receiver can't reuse the incoming connection to send, because it doesn't know the sender's listen
  address. Envelopes name peers, not addresses.

### `send` and `poll`

- `send(out)` calls `LinkCore::send(out, now)` with the last poll's time. Each transmit is encoded
  once and offered to its address's queue with `try_send`. Events (an immediate `GaveUp`) wait for
  the next `poll`.
- `poll(now)` does three things:
  1. It drains the inbox. A frame that waited longer than `inbox_age_ms` is dropped and counted.
     Every other frame goes to `LinkCore::on_frame(frame, now)`, and its reply is offered to the
     handle the frame came with.
  2. It runs `LinkCore::on_tick(now)` and offers its transmits as `send` does.
  3. It returns the events, oldest first.
- Neither waits on anything. A queue that is full drops the frame; the protocol resends or gives up.

### The wire budget (promise 1 on a real network)

A receiver remembers a copy for `remember_ms` after the first one. A resend leaves at most
`give_up_ms` after the send. So no copy may take longer than `remember_ms - give_up_ms` (24 s) from
the sender's `LinkCore` to the receiver's. On `SimLinks` that bound is a refused setting. On TCP,
frames can wait in three places, and each has a limit:

1. **The sender's queue.** A frame that waited longer than `queue_age_ms` (1 s) before being written
   is dropped.
2. **The connection.** A partition or a stuck receiver leaves written bytes in the kernel. When the
   gap ends, TCP would deliver them late. Each outgoing connection keeps a list of the `Deliver`s
   written on it that have no `Ack` yet: the key `(from, to, id)` and the write's `Instant`.
   - An `Ack` read back removes its key and every entry written before it. TCP keeps order, so those
     arrived. An `Ack` for a key not in the list changes nothing.
   - When the oldest entry is older than `stall_ms` (5 s), the connection is aborted with a zero
     linger. The kernel then throws its unsent bytes away instead of delivering them late.
   - The abort happens even while a write is blocked. A `Deliver` the receiver refuses (no `Ack`)
     also leads to an abort after 5 s. That costs a reconnect, not a duplicate.
3. **The receiver's inbox.** A frame that waited longer than `inbox_age_ms` (5 s) for a poll is
   dropped.
4. **The receiver's kernel.** A reset throws away only what the sender's kernel still holds. Bytes
   already in the receiver's kernel can still be read. So a reader never waits for room in the
   inbox: a full inbox drops the frame (`dropped_inbox_full`) and the reader goes on reading, so
   nothing waits unread there. (Added after review: a reader that waited let a copy be `Received`
   twice.)

Total: 11 s, inside 24 s, with room for the propagation the limits don't count. One case stays
outside the budget: a receiving process that is frozen (suspended or stopped) with frames in its
kernel buffer. When it resumes, it reads them as new arrivals. Only a sender timestamp on the wire
could catch that, and the frame format is fixed.

The memory is raised from 12 s to 30 s for TCP to make that room. It costs memory: one entry per
envelope received in the last 30 s, about 30,000 at 1,000 envelopes per second.

### Restarts and shutdown

Dropping a `TcpLinks` stops its listener and every connection task, through a `watch` channel that
every task also selects on. Its pending sends end with no event (promise 6), and its port can be
bound again at once. A new `TcpLinks` on the same port is the restarted process: what it had
received is forgotten, so a later copy is `Received` again (rule 5).

`restart(peer)` and `remove_peer(peer)` act as on `SimLinks`, minus the wire. Frames already in a
socket stay there; the receiver's `LinkCore` handles them.

### How the promises are kept

| Promise | On TCP |
|---|---|
| 1. At most once | `LinkCore`'s memory (30 s), and the wire budget (11 s). Every copy reaches the receiver's core within 11 s or never, unless the receiving process was frozen with it in its kernel buffer. |
| 2. Delivered while reachable | Connect on first use, reconnect with backoff of at most 1.6 s, resends until 6 s. |
| 3. One ending per send | `LinkCore`. |
| 4. `GaveUp` is not "not delivered" | As on `SimLinks`: an `Ack` lost to an abort or a drop. |
| 5. No order | Resends, and the inbox drained per connection. |
| 6. Memory only | Dropping the link ends everything with no event. |
| 7. Checked | `LinkCore::on_frame` runs `Envelope::check`. The reader's limit and decode check close a bad connection before that. |

## Tests

In `tests/peer_tcp.rs`, on `127.0.0.1` with real sockets, each test on a multi-threaded tokio runtime.
Most tests use a short config so they run in well under a second:
- timers: 50 ms first resend, 200 ms cap, 1 s give-up, 5 s memory;
- links: 300 ms idle, 500 ms stall, 200 ms queue age, 500 ms inbox age, backoff 50 ms to 200 ms.

A `drive` helper polls each link at least every 2 ms on one `util::Clock`, and logs events with
their times.

1. `an_envelope_crosses_real_sockets_and_is_acknowledged`: `Received` at B, `Delivered` at A. A has
   `connects == 1`, and B has `accepted == 1`.
2. `many_sends_to_one_address_share_one_connection`: 100 sends to two peers behind B, so A has
   `connects == 1`.
3. `an_idle_connection_closes_and_the_next_send_reopens_it`: `closed_idle >= 1`, `connects == 2`,
   and both sends `Delivered`.
4. `a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off`: `GaveUp` at about 1 s, with
   `connect_failed <= 8` in that second.
5. `a_receiver_that_starts_late_still_gets_the_envelope`: B binds the port 300 ms after A's send,
   and A gets `Delivered` before giving up.
6. `a_stalled_connection_is_aborted_and_its_frames_never_arrive_late`: a test proxy in front of B
   holds every byte from A for 2 s, then forwards it. It behaves like a kernel:
   - if A resets the connection, the proxy drops what it held;
   - if A closes it normally, the proxy still forwards what it held, so a graceful close would
     deliver late.

   A aborts (`aborted_stalled >= 1`) and gives up at 1 s. B never `Received`s anything, and the
   proxy saw only resets.
7. `a_bad_envelope_is_never_received_over_tcp`: A sends an envelope that fails `check`. B never
   `Received`s it, B's `refused` counts it, and A gets `GaveUp`.
8. `an_oversized_frame_closes_the_connection_without_reading_it`: a raw socket announces 100,000
   bytes. B counts `too_large_frames == 1`, and a normal send from A still arrives.
9. `garbage_or_a_non_p2p_frame_closes_only_that_connection`: B counts `bad_frames` and keeps
   serving A.
10. `a_copy_sent_twice_is_received_once_and_acked_twice`: a raw socket writes the same `Deliver`
    twice. B has one `Received`, and the raw socket reads two `Ack`s.
11. `one_id_to_two_peers_behind_one_address_reaches_both`.
12. `a_handed_over_connection_works_like_an_accepted_one`: B starts with no listener. A test
    listener reads the first frame and calls `adopt_after`. B gets `Received`, A gets `Delivered`,
    and B has `adopted == 1`.
13. `a_slow_poll_drops_stale_arrivals`: B doesn't poll for 700 ms. Its `dropped_stale_inbox`
    counts the frames that waited longer than 500 ms, and once B polls again a later copy is
    `Received` once.
14. `dropping_a_link_frees_its_port_and_stops_its_tasks`: binding the same port right after the
    drop succeeds, and a new link there `Received`s a resend again (the restart).
15. `refused_settings`: a budget over `remember_ms - give_up_ms`, zero times and zero lengths each
    fail with `InvalidInput`.
16. `delivery_invariant_holds_over_tcp_with_breaks_and_restarts` (randomized, 5 seeds):
    - four links, with a test proxy in front of each listener;
    - for 3 s, the proxies cut connections, stall them and refuse connections at random, and
      receivers restart;
    - then 2 s of quiet.

    Checks:
    - no `(from, to, id)` `Received` twice by one incarnation of a receiver;
    - every send has at most one ending, and exactly one unless its own link was dropped first
      (promise 6);
    - every send made after the first 200 ms of quiet is `Delivered`.

    The seed draws the faults. Socket timing still varies between runs, so the invariants must hold
    whatever the timing.
17. `ten_thousand_sends_in_one_burst_all_end` (default config): every send `Delivered`, at most
    2 connections, under 10 s in a release build. Queue drops are allowed; resends cover them.

The `p2-peer` mutation group gains one entry per rule here, each caught by a test above:
- the read limit (8);
- the `Ack` on the arriving connection (1);
- the queue age (6 or 16);
- the stall abort (6);
- the inbox age (13);
- the idle close (3);
- the backoff (4);
- the budget check (15);
- `adopt_after` passing its first frame on (12).

## Delivery

- Commits go on the branch `p2-peer-tcp`, stacked on `p2-peer-sim`.
- Tests are run on Linux (WSL). Windows remains untested until a toolchain or CI job exists.
- The design log gets D102.
- A PR into `p2-peer-sim` when asked.

## Left to the team (in the PR's review)

- **Student 5.** The hookup, done in the `PeerHost` piece. In `serve_claims`, the first frame is
  decoded. If it is `Frame::P2p(f)` and the host was given a `P2pAcceptor`, the host calls
  `acceptor.adopt_after(rd, w.into_inner(), f)` and returns. Otherwise it serves claims as today.
  `ClientHost::start` (or `HostConfig`) takes the acceptor as an `Option`.
- **Student 6.** `rm-load` drives the link with `wake` and `next_due` rather than a fixed sleep. Its
  memory window is 30 s on TCP and 12 s on `SimLinks`.
- **Student 2.** Byte counts include the length prefix on TCP but not on `SimLinks`.

## Left to the builder

- The task structure inside `net.rs`, and how the stall watchdog shares the unacknowledged list with
  the reader.
- Zero-linger close: whichever tokio 1.53 call does it without a deprecation warning.
- How the test proxy is built, and how `drive` waits: sleep or `wake`.
