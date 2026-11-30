# PeerHost: many simulated peers behind one address (Phase 2, student 1): design

2026-11-30. Status: proposed. Design log entry: D103. Builds on the TCP peer link (D102, PR #4) and on
student 5's `ClientHost` (D79, D144), as changed by student 4 (D131-D134) on `p2-integration`.

## Why

On the lab PCs each client machine runs one `rm-load` process that hosts hundreds of simulated users.
Each user is listed in the directory with one address, `Row::addr`, which takes both claims on its
resources and P2P envelopes (D141). Two problems remain:
- `ClientHost`'s listener ignores P2P frames;
- `TcpLinks` listens on a port of its own.

So a user that owns a resource cannot receive P2P envelopes at its address. Student 6's `rm-load`
avoids the problem for its peers by registering them under the TCP link's port. That works only
because those peers own nothing that can be claimed.

`PeerHost` is the team plan's "many simulated peers behind one listener, like `ClientHost`". One listener
per process sorts what arrives: claims go to `ClientHost`, and P2P connections go to `TcpLinks`. A single
call registers a peer on both.

## Goals

- **One address per process** for claims and P2P. `PeerHost::addr()` is every hosted peer's
  `Row::addr`.
- **One call per lifecycle step** keeps the directory row and the P2P link in step:
  - add a peer;
  - change its row;
  - take it offline and bring it back;
  - restart it;
  - stop it;
  - let it leave.
- **`PeerHost` is a `PeerLink`.** A driver polls it exactly as it polls `TcpLinks` (`wake`,
  `next_due`), so student 6's `PeerWorld` can run on it unchanged.
- **The hookup is opt-in.** The roughly 20 existing callers of `ClientHost::start` don't change and
  behave as today.
- **An end-to-end test on three real nodes.** Peers register through `PeerHost`, find each other
  through the directory, and exchange envelopes directly. The team plan asks every role for such a
  test.

## Non-goals

- **Approach B,** a loop inside `PeerHost` with a mailbox per peer (see Approaches).
- **Moving `rm-load` onto `PeerHost`.** That is student 6's file; it is offered to them.
- **The no-P2P counters on the servers, and demo scenario 1.** Those are the next piece.
- **Persistent hosts** (`ClientHost::start_persistent` with P2P). No user needs one yet.
- **Windows CI.**

## Anti-goals

- **Changing what a plain `ClientHost` does.** Without an acceptor, it serves claims exactly as
  today and still skips P2P frames.
- **A second address, or a second listener,** for any hosted peer.
- **Two lifecycles drifting apart.** For example, a peer whose row is offline while the link still
  acknowledges envelopes for it, or the reverse.
- **Blocking.** `send` and `poll` must not block, as with `TcpLinks`.

## Constraints

- No new crates; `rust-version = 1.75`.
- The contract (D100) and the receipt protocol (D101) don't change.
- **Files:**
  - student 1's: `src/peer/host.rs` (new), `src/peer/net.rs`, `src/peer/mod.rs`,
    `tests/peer_host.rs` (new), the `p2-peer` mutation group, D103;
  - student 5's `src/directory/net.rs`: the hookup only, a few lines, which needs student 5's OK in
    the PR.
- **Branch:** `p2-peer-host`, from `p2-integration`, because student 4 has already changed
  `ClientHost` there. The PR goes into `p2-integration`.

## Approaches (decided)

| | Approach | Trade-off |
|---|---|---|
| **A** | **The door only.** One listener that sorts claims from P2P, and peer lifecycle calls that update the row and the link together. The caller keeps its own poll loop. | Small. `rm-load`'s `PeerWorld` already has a loop and runs on it unchanged. Each new program writes the usual ten-line driver loop. |
| B | **The door plus a delivery service.** A background loop, and a mailbox per peer for sending and receiving. | Easiest for new programs, but it duplicates `PeerWorld`. It also costs a channel per peer (memory with thousands of peers) and adds a hop to the P2P latency being measured. |

**Chosen: A** (2026-11-30). B can be added later, on top of A.

## The design

### The hookup in `ClientHost`

- **A new constructor.** `ClientHost::start_with_p2p(listen, advertise, servers, cfg, p2p: P2pAcceptor)`.
  `start` and `start_persistent` pass `None` and behave as today.
- **The first frame decides.**
  - `serve_claims` decodes the first frame of each connection.
  - If it is `Frame::P2p(f)` and the host has an acceptor, the connection goes to
    `p2p.adopt_after(rd, w.into_inner(), f)` and `serve_claims` returns.
  - Otherwise the frame is served as a claim (or skipped, as today) and the loop goes on as today.
  - A later P2P frame on a claims connection is skipped, as today.
- **The same frame limit as the link.** A first P2P frame longer than `MAX_P2P_FRAME` closes the
  connection, as `TcpLinks`' own reader would.

### `peer::host::PeerHost`

```rust
pub struct PeerHost { /* ClientHost (with the acceptor), TcpLinks (no listener of its own) */ }

impl PeerHost {
    /// Listen on `listen`; rows carry `advertise`, or the bound address.
    pub async fn start(listen: &str, advertise: Option<&str>, servers: Client,
                       host: HostConfig, link: TcpConfig) -> io::Result<PeerHost>;
    pub fn addr(&self) -> &str;
    pub fn add(&mut self, row: Row) -> PeerId;              // row in, served on the link
    pub fn change(&self, id: PeerId, f: impl FnOnce(&mut Row));
    pub fn set_online(&mut self, id: PeerId, online: bool); // out of coverage, process running
    pub fn restart(&mut self, row: Row) -> PeerId;           // a new incarnation; the link forgets it
    pub fn stop(&mut self, id: PeerId);                      // process stopped; its row expires
    pub fn leave(&mut self, id: PeerId);                     // says goodbye; row gone at once
    pub fn host(&self) -> &ClientHost;                       // claims, holders, stats
    pub fn links(&self) -> &TcpLinks;
    pub fn next_due(&self) -> Option<u64>;
    pub fn wake(&self) -> Arc<Notify>;
    pub fn shutdown(self);
}
impl PeerLink for PeerHost { /* send and poll, passed to TcpLinks */ }
```

Each lifecycle step, on both sides:

| Step | Row (`ClientHost`) | P2P link (`TcpLinks`) |
|---|---|---|
| `add` | `add` (a new incarnation) | `add_peer` |
| `set_online(false)` | `disconnect`: no heartbeats, the row expires, and it is kept | **offline**: envelopes to it are dropped before the protocol (no `Ack`, so senders give up), and its own sends are not transmitted (they end in `GaveUp`). Its memory is kept. |
| `set_online(true)` | `reconnect` | online again |
| `restart` | `add` again (higher incarnation) | `restart` (pending sends end with no event, memory forgotten) |
| `stop` | `stop` | `remove_peer` |
| `leave` | `leave` | `remove_peer` |

### Offline on the TCP link (new in `TcpLinks`)

`TcpLinks::set_online(peer, online)` gives the TCP link the offline that `SimLinks` already has:
- an out-of-coverage peer whose process keeps running;
- `Deliver`s and `Ack`s addressed to it are dropped at `poll` and counted (`dropped_offline`);
- its own transmits are dropped at `send` and in resends, so its sends end in `GaveUp`, as on
  `SimLinks`;
- what it received before going offline is still remembered, so a copy is not `Received` again.

Today `rm-load` takes a peer offline with `remove_peer`, which behaves as if the process stopped.
`set_online` gives a choice between the two.

### Time and driving

Unchanged from D102. `poll(now_ms)` on the wall clock, a poll before the first send, and a driver
that waits on `wake()` or until `next_due()`.

### Shutdown

`shutdown` (and `Drop`) stops both halves: the `ClientHost` tasks and the link's tasks. The port can
be bound again at once.

## Tests (`tests/peer_host.rs`)

These run on 127.0.0.1 with real sockets. Times are short, as in `tests/peer_tcp.rs`.

1. `one_address_takes_claims_and_p2p`: a peer owns a resource.
   - A `DirectClaim` to its `Row::addr` holds the resource.
   - Another process sends it an envelope at the same address: `Received`, and the sender gets
     `Delivered`.
2. `a_plain_client_host_still_skips_p2p`: on a `ClientHost` started without an acceptor:
   - a P2P frame gets no `Ack` (the sender ends in `GaveUp`);
   - a claim on the same connection afterwards is still answered.
3. `many_peers_behind_one_address`: 200 peers on one `PeerHost`, an envelope sent to each from another
   process. All 200 are `Received`, on one accepted connection.
4. `an_offline_peer_gets_nothing_and_its_sends_give_up`:
   - while offline: envelopes to it end in `GaveUp`, its own send ends in `GaveUp`, and its row is
     disconnected;
   - back online: a new envelope is `Delivered`, and a copy of one received before it went offline
     is not `Received` again (memory kept).
5. `a_restarted_peer_has_a_new_incarnation_and_forgets`: the row's incarnation is higher, and a copy
   of an earlier envelope is `Received` again.
6. `a_peer_that_leaves_or_stops_is_no_longer_served`: no `Ack` for envelopes to it.
   - `leave`: `host().row(id)` is `None`.
   - `stop`: the servers expire the row.
7. `discovery_then_p2p_on_three_real_nodes`: the end-to-end test.
   - Three in-process nodes run in directory mode, with two `PeerHost`s (two client machines) of
     20 peers each, subscribed to 4 zones.
   - A peer finds a zone's listeners with `Query::Listening`, sends to each one at its `Row::addr`,
     and every listener gets it.
   - A claim on a resource of one of those peers succeeds at the same addresses.
8. `shutting_down_frees_the_port`: binding the same address afterwards succeeds within 1 s.
9. `the_link_offline_matches_simlinks` (unit, in `net.rs` or `tests/peer_tcp.rs`):
   - envelopes for an offline peer count as `dropped_offline`;
   - its sends end in `GaveUp` at the give-up time.

Mutation entries (`p2-peer` group), one per rule:
- the hookup's P2P branch (test 1);
- the first-frame limit;
- offline dropping arrivals (test 4);
- offline dropping transmits (test 4 or 9);
- offline keeping memory (test 4);
- restart forgetting (test 5);
- leave and stop removing the peer from the link (test 6).

## Delivery

- Commits on `p2-peer-host`, from `p2-integration`.
- Tests on Linux (WSL); Windows is not run.
- D103 in the design log; `src/peer/host.rs` added to student 1's file list.
- A PR into `p2-integration` when asked.

## Left to the team

- **Student 5:** the hookup in `serve_claims` (their file). The PR asks for their OK.
- **Student 6:** whether `rm-load --peers --p2p tcp` moves to `PeerHost`, which drops the second
  host and listener. Also, whether offline should use the new `set_online` (process still running)
  or stay as `remove_peer` (process stopped).

## Left to the builder

- Whether `PeerHost` holds the `ClientHost` in an `Option` so that `Drop` can shut it down.
- Where the link's offline check sits in `poll` and `transmit`.
- How test 7 reuses a cluster helper (`tests/directory_roles.rs` has one).
