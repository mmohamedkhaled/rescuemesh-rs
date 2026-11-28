# The peer contract (Phase 2, student 1): design

2026-11-27. Status: proposed; the team signs it off as the contract PR (`docs/phase2-work-distribution.md`,
"How the work stays independent", item 1). Design log entry: D100.

## Why

Students 2, 3, 4 and 6 build their parts on peer-to-peer messages. If they all agree on one message
shape and one way to hand messages to the network, each of them can write and test their part on the
fake network (`SimLinks`, the next piece) without waiting for the TCP runtime or for each other.

## Goals

- The types that travel between peers, and the one interface between a core and the network.
- Enough for students 2, 3 and 6 to start coding against `SimLinks`.
- Nothing that already works changes: existing frames and snapshots still decode.

## Non-goals

- `SimLinks`, the TCP link, `PeerHost` and the no-payload counters. They are the next pieces of student 1's
  part and implement this contract.
- Student 4's commands in `src/sm.rs` (new `CmdKind` variants). Only the state machine uses them, so they
  are student 4's to design.
- The stubs for hand-offs (`reconcile::on_reconnect`, `IncidentView::apply`). The plan has each caller
  write its own stub (item 4).
- Any rule of gossip, retention, conflicts or the incident view.

## Anti-goals (would make it a failure even if it compiles)

- A core that calls the network, blocks, or reads a clock.
- A transport that hides duplicates from student 2, who must measure the duplicate rate.
- Breaking Phase 1: an old frame or snapshot that no longer decodes.

## Constraints

- The plan's rules: new enum variants go last; no I/O in a core; no names in tracked files; tests pass
  on Windows and Linux.
- One wire type, `types::Frame`, encoded with bincode. Bincode numbers enum variants by position, which is
  why new variants go last.
- No new crates; `rust-version = 1.75`.
- `IncidentChange` exists only on `p2-directory` (D142), so the contract builds on that branch.

## Approaches (decided)

How does a core (gossip, the pending store, the incident view) connect to the network?

| | Approach | Trade-off |
|---|---|---|
| **A** | **Outbox.** A core never touches the network. Each call takes what arrived and the time, and returns the envelopes to send. A small driver loop moves them to the link and feeds the link's events back. | Deterministic, easy to test on a fake network with virtual time. It is how `paxos` (`handle(.., now, out)`) and `directory::watch` (`on_changes(..) -> Vec<SubEvent>`) already work. Costs a driver loop, which belongs to the runtime. |
| B | **Callbacks.** A core holds the link and calls `send`; the link calls a registered closure when something arrives. | The easiest to read. In Rust a callback into a core that is itself sending needs shared locks, and an arrival can interleave with a send: harder to reason about and to test. |
| C | **Async channels.** Cores are tokio tasks with channel ends. | Natural over TCP, but a core then does I/O, against the plan's rules, and the fake network can no longer control time. |

**Chosen: A** (student 1, 2026-11-27). It keeps the cores free of I/O, matches code the team has reviewed,
and keeps the plan's "send, plus something that tells you what arrived": events are read from a list
instead of arriving through a callback.

## The design

### Files

| File | What changes |
|---|---|
| `src/peer/mod.rs` (new) | Module docs, `Outgoing`, `LinkEvent`, the `PeerLink` trait; `pub mod msg;` |
| `src/peer/msg.rs` (new) | IDs, `Envelope`, `Body`, `IncidentAck`, `P2pFrame`, `ClaimTarget`, `OfflineClaim`, limits, `Envelope::check` |
| `src/types.rs` | `Frame::P2p(P2pFrame)` and `IncidentStatus::Reconciling`, each added last |
| `src/net.rs` | The server's read loop ignores `Frame::P2p` (one line; a server never takes peer traffic) |
| `src/lib.rs` | `pub mod peer;` and a line in the module map |

### Who is who

```rust
/// A peer is a client: the same number as its directory row's `id` (`directory::msg::ClientId`).
pub type PeerId = ClientId;

/// Names one message for good. Made by the peer that created the message, and kept when the message is
/// forwarded (student 2) or held and delivered later (student 3).
pub struct MsgId {
    pub origin: PeerId,
    /// The origin's `Row::incarnation` (its start time in ms), so that a restarted peer, whose `seq`
    /// starts again, does not reuse an ID.
    pub incarnation: u64,
    pub seq: u64,
}
```

### The envelope

```rust
pub struct Envelope {
    pub id: MsgId,
    /// This hop's sender and receiver. Several peers can share one address (`PeerHost`), so `to` routes.
    pub from: PeerId,
    pub to: PeerId,
    /// 0 when sent by its origin; each forward adds 1.
    pub hops: u8,
    /// The origin's wall clock when it created the message, kept when forwarded. For measurement only
    /// (delivery latency); never used to decide anything.
    pub created_ms: u64,
    pub body: Body,
}
```

### Two kinds of duplicate

- **The link's duplicates.** A resend of the same envelope by the same sender, because an `Ack` was lost.
  The link drops it: each receiver sees each `(from, id)` at most once, so the key is `(from, to, id)`.
  One link serves many peers (`SimLinks`, `PeerHost`), and the same message forwarded to two of them
  is two envelopes that must both arrive.
- **The application's duplicates.** The same message (`id`) from two different senders, for example
  two neighbours forwarding the same summary. The link passes both on. Student 2's seen set, keyed by
  `id`, catches it and counts it. This keeps the duplicate rate measurable.

A sender never sends the same `id` to the same peer twice on purpose; the link treats a second copy as a resend.

### The body

```rust
pub enum Body {
    /// An incident as the sender knows it. The same type `changes_since` returns, so the cloud and the
    /// peers hand the incident view one kind of update. `changed_at` is its version: a higher one is
    /// newer. 0 means the cloud has not confirmed it yet (a speculative entry).
    Summary(IncidentChange),
    /// A peer saw, or is responding to, an incident.
    IncidentAck(IncidentAck),
    // Students 2, 3 and 4 add their variants here, after these.
}

pub struct IncidentAck {
    pub incident: RequestId,
    pub by: PeerId,
    /// The version (`changed_at`) of the incident the peer acknowledged.
    pub version: Index,
}
```

### On the wire

```rust
pub enum P2pFrame {
    Deliver(Envelope),
    /// The receipt for one `Deliver`, sent for every copy, a duplicate included, so the sender stops
    /// resending. `from` is the receiver that acknowledges, `to` the original sender.
    Ack { from: PeerId, to: PeerId, id: MsgId },
}
// In types.rs, last: Frame::P2p(P2pFrame)
```

The `Ack` is the link's receipt, not an application message. A peer acknowledging an incident sends a
`Body::IncidentAck` in an envelope of its own.

### The interface

```rust
/// One envelope to send, and where its receiver listens (`Row::addr`).
pub struct Outgoing {
    pub addr: String,
    pub env: Envelope,
}

pub enum LinkEvent {
    /// `env.to` received this envelope; the first copy from `env.from`.
    Received(Envelope),
    /// The receiver acknowledged this send.
    Delivered { from: PeerId, to: PeerId, id: MsgId },
    /// The link stopped trying, with the envelope handed back (for example, to hold for later).
    GaveUp(Envelope),
}

pub trait PeerLink {
    /// Hand over an envelope. Never blocks and never fails here: what happens to it comes back from `poll`.
    fn send(&mut self, out: Outgoing);
    /// What happened since the last call, oldest first. `SimLinks` advances its virtual time to `now_ms`;
    /// the TCP link uses it for its timers.
    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent>;
}
```

The promises every `PeerLink` keeps:

1. **At most once.** `Received` comes at most once per `(from, to, id)`, for as long as the receiver
   remembers that envelope, which is at least as long as a sender goes on resending it.
2. **Delivered while reachable.** If both ends stay reachable long enough, the envelope is `Received`
   and the sender gets `Delivered`.
3. **One ending per send.** Each `send` ends in exactly one `Delivered` or one `GaveUp` for the sender.
4. **`GaveUp` is not "not delivered."** The receiver may have the envelope and only the `Ack` was lost.
   Whoever resends it later (student 3) must expect it to be a duplicate, and the incident view treats it as one.
5. **No order.** Envelopes may arrive in any order, even between the same two peers.
6. **Memory only.** Unacknowledged envelopes are lost if the sender's process stops. Student 3's local
   log keeps what must survive a restart.
7. **Checked.** Every `Received` envelope has passed `Envelope::check`. The link drops one that fails
   without passing it on or acknowledging it, so its sender ends in `GaveUp`.

Message IDs come from `MsgIds { origin, incarnation, next_seq }` with `fresh() -> MsgId` (seq from 1):
exactly one per peer, owned by the runtime and lent to the cores (`&mut MsgIds`). Two cores that
numbered messages on their own would reuse an ID, and the link or the seen set would drop one message
as a copy of another.

A driver loop, written once in the runtime:

```rust
let out = core.on_received(env, now);         // a core returns Vec<Outgoing>
for o in out { link.send(o); }
for ev in link.poll(now) { /* route ev to the core of ev's peer */ }
```

### Types shared by students 3 and 4

```rust
// In types.rs, last:
pub enum IncidentStatus { Open, Planned, /** Two claims could not be settled safely; visible to all. */ Reconciling }

/// What a claim is on.
pub enum ClaimTarget {
    Resource(ResourceRef),
    /// A response task: the incident it belongs to.
    Task(RequestId),
}

/// A claim made while offline. Student 3 keeps it in the local log and hands it to student 4's
/// `reconcile::on_reconnect` when the peer is back.
pub struct OfflineClaim {
    pub target: ClaimTarget,
    pub claimer: PeerId,
    /// The version the claimer saw, as a directory `Key` `(incarnation, version)`: the owner's row key
    /// for a resource (its version starts again at 1 when the owner restarts), `(0, changed_at)` for a task.
    pub seen: Key,
    /// The claimer's own clock when it claimed; for the report and the reconciliation delay, not a rule.
    pub made_ms: u64,
}
```

These are a proposal for student 4. Student 4 designs the commands that act on them.

### Limits and checks

Peers' envelopes come from other clients, so a receiver checks them before use, as servers check rows
(D26, D36):

- `MAX_P2P_FRAME = 64 KiB`, used by the TCP link when it reads a frame;
- `MAX_HOPS = 32`, a sanity bound (student 2 sets the real, smaller hop limit);
- `Envelope::check()` refuses `incarnation == 0`, `seq == 0`, `from == to`, and `hops > MAX_HOPS`.

### Compatibility

`Frame::P2p` and `IncidentStatus::Reconciling` are added last, so every existing variant keeps its
bincode number: old frames, logs and snapshots still decode. Nothing matches `IncidentStatus`
exhaustively. The one exhaustive `match` on `Frame`, the server's read loop in `net.rs`, gets a
`Frame::P2p(_) => continue` arm.

## Tests

- Each new type survives an encode-decode round trip inside a `Frame`.
- The bincode variant numbers of the existing `Frame` and `IncidentStatus` variants are pinned, so a
  variant inserted in the middle fails a test.
- `Envelope::check` accepts a good envelope and refuses each bad case.
- A test-only loopback `PeerLink` (instant, lossless) drives a tiny echo core through the driver loop. It
  shows the contract is usable end to end; `SimLinks` replaces it.
- Mutation-check entries for each `check` rule, in a new group `p2-peer` (`tools/mutation_check.py`).

## Delivery

- The design log gets D100: the problem, the three options, the decision.
- The PR goes against `p2-directory` while that branch is unmerged, so its diff shows only the contract.
  Once `p2-directory` is in `main`, it is retargeted to `main`.

## Left to the team (in the PR's review)

- **Student 4:** confirm or change `ClaimTarget` and `OfflineClaim`, and whether `Reconciling` belongs on
  incidents, as the plan says, or on resources too.
- **Student 6:** confirm that `changed_at` is the incident version and that 0 means speculative.
- **Student 2:** say whether a summary needs anything beyond `IncidentChange`.

## Left to the builder

- The exact module docs and the wording of comments.
- The loopback link's shape (test-only).
- Give-up time, resend backoff and how long the receiver remembers `(from, to, id)`. These belong to the
  `SimLinks` and TCP link designs, the next pieces.
