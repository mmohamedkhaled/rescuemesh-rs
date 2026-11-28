# SimLinks and the receipt protocol (Phase 2, student 1): design

2026-11-28. Status: proposed. Design log entry: D101. Builds on the peer contract (D100, PR #2).

## Why

Students 2, 3, 4 and 6 need a network between peers now, to build and test their parts. The real
TCP link comes later. `SimLinks` is a fake network in memory, driven by virtual time, that keeps the
contract's seven promises while it delays, loses and duplicates messages and takes peers offline.

Student 1's own invariant ("delivered at most once to the application, and delivered once both ends
are reachable long enough") is tested here first. For that test to mean something, the logic that
keeps the promises must be real code that can fail, not rules that are true by construction.

## Goals

- `peer::link`: the receipt protocol (resend until an `Ack` comes back or it is time to give up;
  remember what was received and drop copies), with no I/O and no clock. `SimLinks` uses it now. The
  TCP link reuses it later and only adds the sockets.
- `peer::sim::SimLinks`: a `PeerLink` that runs that protocol over a fake wire with loss, delay,
  duplication, offline peers, cut links and restarts.
- Reproducible: the same seed and the same calls give the same events.
- Fast enough for student 2's storm: 1,000 peers sending 100,000 envelopes at 10% loss run in a few
  seconds in a release build. Work grows with the frames sent, not with the milliseconds simulated.
- Usable from a real program: student 6's `rm-load --peers` runs on it, on the wall clock, until the
  TCP link exists.

## Non-goals

- The TCP link, `PeerHost`, the counters on the cloud, CI. Next pieces.
- Connections. `SimLinks` models frames, not TCP connections. Opening, idle close and reconnect
  backoff belong to the TCP link.
- A driver loop or a runtime that runs several cores per peer. Each caller writes the loop from the
  contract's module docs; `PeerHost` comes later.
- Any rule of gossip, retention, conflicts or the incident view.

## Anti-goals (would make it a failure even if it compiles)

- A run that differs between two executions with the same seed: no `HashMap` iteration, no wall
  clock and no thread inside `SimLinks` or `peer::link`.
- A duplicate that reaches the application from the same sender, or a send with no ending, or with two.
- A different protocol in `SimLinks` and in the TCP link. Tests on the fake network must exercise the
  code that runs on the real one.
- Test-only code (`#[cfg(test)]`): `rm-load` is a binary and needs `SimLinks`.

## Constraints

- The contract as in PR #2: `Outgoing`, `LinkEvent`, `PeerLink { send, poll }`, `P2pFrame`,
  `Envelope::check`, promises 1-7. Nothing in it changes.
- No new crates; `rust-version = 1.75`. Randomness from `util::SplitMix64`, as in `paxos::tests` and
  `directory::tests`. Fault rates are integers in per mille, as in `directory::tests`.
- `SimLinks` must be `Send`, so that `rm-load` can hold it inside a tokio task.

## Approaches (decided)

| | Approach | Trade-off |
|---|---|---|
| **A** | **The real receipt protocol on a fake wire.** Every send is a `Deliver` frame; the receiver answers with an `Ack`; the sender resends until the `Ack` arrives or it gives up; the receiver remembers what it got and drops copies. Faults act on each frame. The protocol is written once, with no I/O, and the TCP link reuses it. | The promises are kept by code that the tests can break. "Received, but the `Ack` was lost" happens by itself. The TCP link inherits tested logic. Costs more code before the team can start. |
| B | **One roll of the dice per send.** No frames: each send randomly arrives after a delay, is lost, or arrives with its receipt lost. | Smallest and quickest. The promises hold because the code says so; nothing tests resending or deduplication, and the TCP link writes both from scratch. |

**Chosen: A** (student 1, 2026-11-28).

## The design

### Files

| File | What changes |
|---|---|
| `src/peer/link.rs` (new) | `LinkTimers`, `LinkCore` (the receipt protocol), `LinkCounters` |
| `src/peer/sim.rs` (new) | `SimFaults`, `SimLinks`, `SimCounters`, `impl PeerLink for SimLinks` |
| `src/peer/mod.rs` | `pub mod link; pub mod sim;` and a line in the module docs |
| `tests/peer_sim.rs` (new) | Promise tests and the randomized invariant test on `SimLinks` |
| `tools/mutation_check.py` | Entries for each protocol rule, in group `p2-peer` |
| `docs/design-log.md` | D101 |

`link.rs` is a new file in student 1's area; the work-distribution table gets it with the follow-ups
of PR #2.

### The receipt protocol: `peer::link`

One `LinkCore` holds the protocol state for every peer one link serves: all peers, for `SimLinks`;
the peers behind one listener, for the TCP link. It does no I/O and reads no clock: every call
takes `now_ms`, and it returns what to put on the wire and what to report.

```rust
pub struct LinkTimers {
    /// The first resend; each next one waits twice as long, up to `max_resend_ms`.
    pub first_resend_ms: u64,  // 200
    pub max_resend_ms: u64,    // 1_600
    /// A send not acknowledged this long after `send` ends in `GaveUp`. Equal to the directory's
    /// `expiry_ms` (6 s): when the link gives up, the directory is about to call the peer offline.
    pub give_up_ms: u64,       // 6_000
    /// How long a receiver remembers `(from, to, id)` after its first copy.
    pub remember_ms: u64,      // 12_000
}
```

The rules, each of them tested and mutation-checked:

1. **Send.** `send(out, now)` records the envelope as pending under `(from, to, id)` and transmits a
   `Deliver` at once. With these timers, transmissions happen at `t`, `t+200`, `t+600`, `t+1400`,
   `t+3000`, `t+4600`, and the send ends in `GaveUp(env)` at `t+6000` if no `Ack` came.
   Two sends end in `GaveUp` at once, with nothing transmitted, and a counter:
   - a send from a peer the core does not serve;
   - an envelope whose `Deliver` frame, encoded with bincode as `Frame::P2p`, is longer than
     `MAX_P2P_FRAME`. The TCP link would refuse it, so the fake network does too: a core that works
     on `SimLinks` does not then fail on TCP.
2. **A second send of a pending key** (the contract says a sender does not do this on purpose) is
   folded into the pending one: the two end together, and each gets its own ending event (promise 3).
3. **Deliver arrives.** For a receiver the core does not serve, or an envelope that fails
   `Envelope::check`: nothing (no `Ack`, no event), and a counter. Otherwise the core answers with an
   `Ack { from: env.to, to: env.from, id }`, and reports `Received(env)` only if it does not remember
   `(from, to, id)`. It then remembers it until `first copy + remember_ms`.
4. **Ack arrives.** It ends the matching pending send with `Delivered`. An `Ack` with no pending send
   (late, after `GaveUp`, or after a restart) is ignored and counted.
5. **Forget a peer** (its process stopped): its pending sends end with no event (promise 6), and what
   it remembered is gone. A copy that arrives later is `Received` again, by the new process.

Which peers a core serves is set by the transport: start serving a peer, forget it (a restart: it is
still served, with no state), and stop serving it (it left: forgotten, and no longer served).

`remember_ms` must be at least `give_up_ms` plus the longest time a frame can take on the wire, so
that promise 1 holds: no copy of a send arrives after the receiver has forgotten it. `SimLinks`
enforces this by refusing a delay longer than `remember_ms - give_up_ms` (6 s with the defaults). The
TCP link's design states its own bound.

The core also offers `next_due() -> Option<u64>`, the next time it has a resend or a give-up to do,
and its `LinkCounters`: sent, resent, delivered, gave up, received, duplicates dropped, refused by
`check`, not served, stray `Ack`s.

The exact method signatures and the inner data structures (a timer heap, maps keyed by peer) are
the builder's, inside these rules.

### SimLinks

One `SimLinks` is a whole fake world: one `LinkCore` serving every peer, a set of addresses, and a
wire of frames in flight, each due at a time.

```rust
pub struct SimFaults {
    pub loss_permille: u32,    // each frame, each way; default 0
    pub dup_permille: u32,     // a frame sent twice, each copy with its own delay; default 0
    pub delay_ms: (u64, u64),  // uniform, inclusive; default (1, 5). Different delays reorder frames.
}

impl SimLinks {
    pub fn new(seed: u64) -> Self;                                  // default faults and timers
    pub fn with(seed: u64, faults: SimFaults, timers: LinkTimers) -> Self;
    pub fn set_faults(&mut self, faults: SimFaults);
    pub fn add_peer(&mut self, peer: PeerId, addr: &str);           // also moves a peer to a new address
    pub fn remove_peer(&mut self, peer: PeerId);                    // left for good
    pub fn set_online(&mut self, peer: PeerId, online: bool);
    pub fn block(&mut self, from: PeerId, to: PeerId);              // one way; `unblock` undoes it
    pub fn cut(&mut self, a: PeerId, b: PeerId);                    // both ways; `heal` undoes it
    pub fn restart(&mut self, peer: PeerId);
    pub fn set_drop_rule(&mut self, rule: Option<Box<dyn FnMut(PeerId, PeerId, &P2pFrame) -> bool + Send>>);
    pub fn now(&self) -> u64;
    pub fn next_due(&self) -> Option<u64>;
    pub fn counters(&self) -> SimCounters;
}
impl PeerLink for SimLinks { /* send, poll */ }
```

What each fault means:

- **Addresses.** Several peers can share one address, as they will behind `PeerHost`. A `Deliver`
  goes to `Outgoing::addr`; if `env.to` is not registered there (a stale directory row, a peer that
  moved), the frame is dropped and counted, so the sender ends in `GaveUp`. An `Ack` goes to wherever
  its `to` is registered when it is sent.
- **Moving and leaving.** `add_peer` for a peer already registered moves it: it keeps its pending
  sends and its memory, as a process that changed address would. `remove_peer` is a peer that left
  for good: the core stops serving it (rule 5), and frames to it are lost.
- **When a frame is lost.** Loss, duplication, delay and the drop rule are drawn when the frame is
  sent. A frame is also lost if its sender is offline when it is sent, or if, when it arrives, its
  receiver is offline or removed, the direction is blocked, or (for a `Deliver`) `env.to` is not at
  the address. A frame already in flight when a fault starts is therefore caught by it.
- **Offline** (out of coverage, process still running): frames from or to the peer are lost. Its
  timers keep running, so its own sends end in `GaveUp`.
- **Block and cut:** frames on that direction are lost. Blocking only `b → a` loses the `Ack`s of
  `a`'s sends: `b` receives once and `a` gets `GaveUp` (promise 4).
- **Restart:** the core forgets the peer (rule 5) and frames in flight to it are lost. It stays at
  its address and online. Frames it sent before the restart may still arrive. The caller gives the
  new process a new `MsgIds` with a higher incarnation; `SimLinks` does not own IDs.
- **Drop rule:** a test's own predicate, applied to each frame as it is sent, after the other faults
  (as `paxos::tests` does), for targeted cases such as "lose only the `Ack`s".

Time:

- `send` counts from the link's current time, the `now_ms` of the last `poll`. In a driver loop the
  cores' sends follow a `poll(now)`, so that is `now`. Time starts at 0, so a caller on the wall clock
  polls once before its first send (the module docs say so); otherwise that send would be 6 s late.
- `poll(now_ms)` handles every arrival and every resend or give-up due at or before `now_ms`, in
  time order (ties in the order they were scheduled), each at its own time. A poll that jumps far
  ahead, as on the wall clock, gives the same events as many small polls. A `now_ms` earlier than the
  current time is treated as the current time.
- `next_due()` lets a test jump straight to the next thing that happens instead of stepping each
  millisecond.

`SimCounters` adds the wire's counts to the core's: frames sent by kind, lost to each fault,
duplicated, misrouted. Student 2 can use them for forwarding overhead; the tests use them to check
that a fault really happened.

### How the promises are kept

| Promise | Kept by |
|---|---|
| 1. At most once per `(from, to, id)` | rule 3's memory, and the bound on `remember_ms` |
| 2. Delivered while reachable | rule 1's resends: with both ends reachable, a copy and its `Ack` get through before `give_up_ms` |
| 3. One ending per send | rules 1, 2 and 4: a pending entry ends once, by `Ack` or by time |
| 4. `GaveUp` is not "not delivered" | the `Ack` is a frame of its own and can be lost alone |
| 5. No order | random delay per frame |
| 6. Memory only | rule 5 |
| 7. Checked | rule 3 |

## Tests

Unit tests of `LinkCore` (in `link.rs`), one per rule:

- a send transmits at `t`, `t+200`, `t+600`, `t+1400`, `t+3000`, `t+4600` and gives up at `t+6000`;
- an `Ack` ends a send with `Delivered`; a later `Ack` is a stray;
- a second copy of a `Deliver` gets an `Ack` and no second `Received`; after `remember_ms` it is
  `Received` again;
- an envelope that fails `check`, and one for a peer the core does not serve: no `Ack`, no event;
- a send from a peer the core does not serve, and an envelope over `MAX_P2P_FRAME`: `GaveUp` at once,
  nothing transmitted;
- a second send of a pending key ends twice, together;
- forgetting a peer ends its sends with no event and clears its memory.

Tests on `SimLinks` (in `tests/peer_sim.rs`):

- the same seed gives the same events;
- envelopes between the same two peers arrive out of order under delay (promise 5);
- an offline receiver: `GaveUp` after 6 s; back online, a new send is `Delivered`;
- `Ack`s blocked one way: one `Received`, and the sender gets `GaveUp` (promise 4);
- one `id` sent to two peers at one address reaches both (contract promise 1, the key includes `to`);
- an envelope that fails `check` is never `Received`, and its sender gets `GaveUp` (promise 7);
- a peer that moved: a send to its old address ends in `GaveUp`;
- a restart ends the peer's pending sends with no event;
- one poll far ahead gives the same events as polls every millisecond;
- the echo core of `tests/peer_contract.rs` works the same on `SimLinks` as on the loopback.

**The randomized invariant test** (the plan's test for student 1): for each of many seeds, about 20
peers on a few addresses send to each other under random loss (up to 30%), duplication (up to 20%),
delay (1-200 ms), offline periods, one-way blocks and restarts, then a quiet period with no faults.
It checks:

1. no receiver incarnation sees `Received` twice for one `(from, to, id)`;
2. every send ends exactly once, unless its sender restarted or left first;
3. every send made during the quiet period, with both ends online, ends in `Delivered`, and its
   receiver got it;
4. `Delivered` only for an envelope its receiver got;
5. every `Received` envelope passes `check`.

Mutation-check entries: the memory (rule 3), the `check` and served checks, the give-up time, `Ack`
matching, and the bound on `remember_ms`.

## Delivery

- Branch `p2-peer-sim`, on top of `p2-peer`. While PR #2 is open, its PR targets `p2-peer`, so the
  diff shows only `SimLinks`; it is retargeted when the contract is merged.
- Design log D101: the problem, the two approaches, the decision, the timers and why.

## Left to the team (in the PR's review)

- **Students 2, 3, 4 and 6:** whether these controls cover the faults you need to test (offline, block
  and cut, restart, a moved peer, a drop rule).
- **Student 3:** the 6 s give-up. It decides when your pending store takes over an envelope.

## Left to the builder

- Inner data structures, exact signatures inside the rules above, and counter names.
- The number of seeds and peers in the randomized test, kept so the suite stays fast.
- Whether the echo test runs on both links or moves to `SimLinks`.
