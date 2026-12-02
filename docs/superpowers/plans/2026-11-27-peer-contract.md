# Peer Contract Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the Phase 2 peer contract: the P2P message types, the wire frames, and the `PeerLink` outbox interface, with `IncidentStatus::Reconciling` and the offline-claim types that students 3 and 4 share.

**Architecture:** A new module `src/peer/` holds the types (`msg.rs`) and the interface (`mod.rs`). Cores never touch the network: they return `Vec<Outgoing>` and read `LinkEvent`s from `PeerLink::poll` (approach A of the spec). `types::Frame` gains `P2p` as its last variant, and the cloud server's read loop skips it.

**Tech Stack:** Rust 2021 (rust-version 1.75), serde + bincode 1.3, tokio (tests only for the server check).

**Spec:** `docs/superpowers/specs/2026-11-27-peer-contract-design.md`

## Global Constraints

- New enum variants go last: `Frame::P2p` after `Frame::Claim`; `IncidentStatus::Reconciling` after `Planned`.
- No new crates. Nothing newer than Rust 1.75.
- No names or student IDs in tracked files (roles such as "student 1" are fine).
- Comments follow the repo's style: plain sentences that say what and why, citing design-log numbers (D100).
- Commit messages follow the repo's style (a plain sentence, no `feat:` prefix) and end with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- The laptop has no Rust on Windows. Run cargo in WSL from Git Bash, with `REPO` set to the checkout's
  path as WSL sees it (`/mnt/c/.../rescuemesh-rs`):
  ```bash
  MSYS_NO_PATHCONV=1 wsl.exe -e bash -l -s <<'EOF'
  cd "$REPO"
  CARGO_TARGET_DIR=~/rm-target-direct cargo test --release <ARGS>
  EOF
  ```
  The Windows run that `docs/phase2-work-distribution.md` requires before merging comes with the CI piece
  (a later plan). Say so in the PR.
- The Windows working tree is CRLF, so `tools/mutation_check.py` runs on an LF clone in WSL (Task 1, step 9).

## Review Focus

1. **A peer pointed at a cloud server's address.** The server must skip the `Frame::P2p` and keep serving
   the same connection, not drop it or crash. Test: `a_server_ignores_peer_traffic` (Task 1).
2. **Old frames, logs and snapshots after the new variants.** Every existing variant keeps its bincode
   number. Tests: `existing_frame_variants_keep_their_numbers` and `incident_status_keeps_its_numbers` (Task 1).
3. **The hop bound's edge.** `hops == MAX_HOPS` is accepted and `MAX_HOPS + 1` refused. Test:
   `check_accepts_a_good_envelope` includes `hops == MAX_HOPS` (Task 1).
4. **A restarted peer.** An ID with `incarnation == 0` or `seq == 0` is refused. Tests:
   `check_refuses_a_zero_incarnation` and `check_refuses_a_zero_seq` (Task 1).

---

### Task 1: The message types, the frame, and the server skipping peer traffic

**Files:**
- Create: `src/peer/mod.rs`: module doc only, plus `pub mod msg;`. Task 2 fills it.
- Create: `src/peer/msg.rs`: the types, with an inline `#[cfg(test)] mod tests`.
- Modify: `src/types.rs:93-98`: add `IncidentStatus::Reconciling` last.
- Modify: `src/types.rs:432-442`: add `Frame::P2p(crate::peer::msg::P2pFrame)` last.
- Modify: `src/net.rs:389`: the server's ignore arm.
- Modify: `src/net.rs` `mod tests`: add `a_server_ignores_peer_traffic`.
- Modify: `src/lib.rs`: add `pub mod peer;` (alphabetical) and a module-map line:
  ``//! - `peer`                  peer-to-peer messages between clients (Phase 2, student 1)``
- Modify: `tools/mutation_check.py`: add group `p2-peer`.

**Interfaces:**
- Consumes: `directory::msg::{ClientId, ResourceRef}`; `types::{Index, IncidentChange, RequestId}`.
- Produces: everything below, in `crate::peer::msg`. Task 2 and the other students use these names.

```rust
pub type PeerId = ClientId;
pub const MAX_P2P_FRAME: usize = 64 << 10;
pub const MAX_HOPS: u8 = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MsgId { pub origin: PeerId, pub incarnation: u64, pub seq: u64 }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope { pub id: MsgId, pub from: PeerId, pub to: PeerId, pub hops: u8, pub created_ms: u64, pub body: Body }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Body { Summary(IncidentChange), IncidentAck(IncidentAck) }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentAck { pub incident: RequestId, pub by: PeerId, pub version: Index }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum P2pFrame { Deliver(Envelope), Ack { from: PeerId, to: PeerId, id: MsgId } }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ClaimTarget { Resource(ResourceRef), Task(RequestId) }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineClaim { pub target: ClaimTarget, pub claimer: PeerId, pub seen_version: u64, pub made_ms: u64 }

impl Envelope { pub fn check(&self) -> Result<(), &'static str> }
```

Every field and variant gets the doc comment the spec gives it (spec sections "Who is who", "The
envelope", "The body", "On the wire", "Types shared by students 3 and 4"). The module doc states the
"two kinds of duplicate" paragraph from the spec. `Body` ends with the comment
`// Students 2, 3 and 4 add their variants here, after these.`

- [ ] **Step 1: Write the failing tests in `src/peer/msg.rs` `mod tests`**

A helper `fn good() -> Envelope` returns a valid envelope (`id: MsgId { origin: 7, incarnation: 1_700_000_000_000, seq: 1 }`, `from: 7`, `to: 9`, `hops: 0`, `body: Body::Summary(..)` with an `IncidentChange` whose `incident.status` is `IncidentStatus::Open`, `changed_at: 42`, `outcome: None`; `Category::Flooding`, zone 3, severity 4).

```rust
#[test]
fn check_accepts_a_good_envelope() {
    assert_eq!(good().check(), Ok(()));
    let edge = Envelope { hops: MAX_HOPS, ..good() };
    assert_eq!(edge.check(), Ok(()), "exactly MAX_HOPS is allowed");
}
#[test]
fn check_refuses_a_zero_incarnation() { /* id.incarnation = 0 -> check().is_err() */ }
#[test]
fn check_refuses_a_zero_seq() { /* id.seq = 0 -> is_err() */ }
#[test]
fn check_refuses_a_send_to_itself() { /* to = from -> is_err() */ }
#[test]
fn check_refuses_too_many_hops() { /* hops = MAX_HOPS + 1 -> is_err() */ }

#[test]
fn every_new_frame_survives_encoding() {
    // Round trip through crate::net::encode and bincode::deserialize::<Frame>, for:
    //   P2pFrame::Deliver(good()), P2pFrame::Deliver(an envelope with Body::IncidentAck),
    //   P2pFrame::Ack { from: 9, to: 7, id: good().id }.
    // Decode, match Frame::P2p(f), assert_eq!(f, original). Any other variant: panic.
}

#[test]
fn an_offline_claim_survives_encoding() {
    // Both ClaimTarget::Resource(ResourceRef { owner: 5, item: 2 }) and ClaimTarget::Task(RequestId { client: 7, seq: 3 }),
    // through bincode::serialize / deserialize, assert_eq! with the original.
}

#[test]
fn existing_frame_variants_keep_their_numbers() {
    // tag(bytes) = u32::from_le_bytes(bytes[0..4]): bincode 1 writes the variant index first.
    // Frame::Peer { from: 1, msg: PeerMsg::Ping { seq: 1, sent_us: 1 } }   -> 0
    // Frame::Client(ClientMsg::Admin(AdminReq::Status))                    -> 1
    // Frame::Reply(NodeReply::TakeAck { request: RequestId { client: 1, seq: 1 } }) -> 2
    // Frame::Claim(ClaimMsg::Claim { item, request, attempt: 1, plan: 1, claimer: Claimer::Client(1) }) -> 3
    // Frame::P2p(P2pFrame::Ack { .. })                                     -> 4
}

#[test]
fn incident_status_keeps_its_numbers() {
    assert_eq!(bincode::serialize(&IncidentStatus::Open).unwrap(), [0, 0, 0, 0]);
    assert_eq!(bincode::serialize(&IncidentStatus::Planned).unwrap(), [1, 0, 0, 0]);
    assert_eq!(bincode::serialize(&IncidentStatus::Reconciling).unwrap(), [2, 0, 0, 0]);
}
```

- [ ] **Step 2: Write the failing server test in `src/net.rs` `mod tests`**

```rust
#[tokio::test]
async fn a_server_ignores_peer_traffic() {
    // Bind 127.0.0.1:0, spawn serve(listener, tx, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).
    // Connect; write_frame a Frame::P2p(P2pFrame::Ack { .. }), then Frame::Client(ClientMsg::Admin(AdminReq::Status)); flush.
    // The first event (tokio::time::timeout 5 s on rx.recv()) must be Event::Admin(AdminReq::Status, _):
    // the P2P frame was skipped and the connection stayed open.
}
```

- [ ] **Step 3: Run the tests and see them fail to compile** (`peer` does not exist yet)

Run: `cargo test --release --lib peer::` (WSL command from Global Constraints)
Expected: compile error, unresolved `crate::peer` / `P2pFrame`.

- [ ] **Step 4: Add the types, the two variants, the module and the ignore arm**

- `src/peer/msg.rs`: the types listed under Interfaces. The body of `check` is fixed, because the mutation entries match its text:
  ```rust
  pub fn check(&self) -> Result<(), &'static str> {
      if self.id.incarnation == 0 || self.id.seq == 0 {
          return Err("incarnation and seq start at 1");
      }
      if self.from == self.to {
          return Err("a peer does not send to itself");
      }
      if self.hops > MAX_HOPS {
          return Err("too many hops");
      }
      Ok(())
  }
  ```
- `src/types.rs`: `Reconciling` last in `IncidentStatus`, with the doc comment `/// Two claims could not be settled safely; the item waits, visible to all, until it is resolved (student 4).`; `P2p(crate::peer::msg::P2pFrame)` last in `Frame`, with the doc comment `/// Between peers (clients), never through a server (Phase 2, design log D100).`
- `src/net.rs:389`: `Frame::Reply(_) | Frame::Claim(_) | Frame::P2p(_) => continue,` with a comment above it saying that a server never takes peer-to-peer traffic and skips it.
- `src/peer/mod.rs`: module doc (one paragraph: the peer contract, D100; the types are in `msg`; the interface follows) and `pub mod msg;`.
- `src/lib.rs`: `pub mod peer;` and the module-map line.

- [ ] **Step 5: Run the new tests and see them pass**

Run: `cargo test --release --lib peer::` and `cargo test --release --lib a_server_ignores_peer_traffic`
Expected: 9 + 1 tests pass.

- [ ] **Step 6: Run the whole suite**

Run: `cargo test --release`
Expected: everything passes (the existing suite plus student 5's tests). If the build reports another non-exhaustive `match` on `Frame` or `IncidentStatus`, add the new variant to that match's ignore arm and note the file in the commit message.

- [ ] **Step 7: Add the mutation group to `tools/mutation_check.py`**

After `MUT += P2_DIRECTORY`:
```python
# Student 1's work in Phase 2 (design log D100-D109): `python tools/mutation_check.py --group p2-peer`
P2_PEER = [
    # The peer contract (peer/msg.rs, net.rs, D100): a receiver's checks of an envelope; a server skips peer traffic.
    ("src/peer/msg.rs", "if self.id.incarnation == 0 || self.id.seq == 0 {", "if self.id.seq == 0 {", "check_refuses_a_zero_incarnation", ["--lib"]),
    ("src/peer/msg.rs", "if self.id.incarnation == 0 || self.id.seq == 0 {", "if self.id.incarnation == 0 {", "check_refuses_a_zero_seq", ["--lib"]),
    ("src/peer/msg.rs", "if self.from == self.to {", "if false {", "check_refuses_a_send_to_itself", ["--lib"]),
    ("src/peer/msg.rs", "if self.hops > MAX_HOPS {", "if false {", "check_refuses_too_many_hops", ["--lib"]),
    ("src/peer/msg.rs", "if self.hops > MAX_HOPS {", "if self.hops >= MAX_HOPS {", "check_accepts_a_good_envelope", ["--lib"]),
    ("src/net.rs", "Frame::Reply(_) | Frame::Claim(_) | Frame::P2p(_) => continue,", "Frame::Reply(_) | Frame::Claim(_) => continue,\n            Frame::P2p(_) => break,", "a_server_ignores_peer_traffic", ["--lib"]),
]
MUT += P2_PEER
```
and make the group lookup `{"p2-directory": P2_DIRECTORY, "p2-peer": P2_PEER}[sys.argv[2]]`.

- [ ] **Step 8: Commit**

```bash
git add src/peer/mod.rs src/peer/msg.rs src/types.rs src/net.rs src/lib.rs tools/mutation_check.py
git commit -m "The peer contract's messages: envelope, body, P2P frames and offline claims; a server skips peer traffic (D100)"
```

- [ ] **Step 9: Run the mutation group on an LF clone**

```bash
MSYS_NO_PATHCONV=1 wsl.exe -e bash -l -s <<'EOF'
rm -rf ~/rm-mut-p2peer && git clone -q -b p2-peer "$REPO" ~/rm-mut-p2peer
cd ~/rm-mut-p2peer && CARGO_TARGET_DIR=~/rm-target-mut python3 tools/mutation_check.py --group p2-peer
EOF
```
Expected: all 6 mutations reported caught (each one's test fails). If one survives, strengthen its test, then commit the fix as a new commit and run again.

---

### Task 2: The `PeerLink` interface, shown working through the driver loop

**Files:**
- Modify: `src/peer/mod.rs`: add `Outgoing`, `LinkEvent`, `PeerLink`.
- Create: `tests/peer_contract.rs`: a loopback link and an echo core, public API only.
- Modify: `docs/design-log.md`: add D100 under `## Phase 2 (2026-11-17 onward)`, before `### D140.`

**Interfaces:**
- Consumes: `crate::peer::msg::{Envelope, MsgId, PeerId, Body, IncidentAck}` (Task 1).
- Produces, in `crate::peer`, for `SimLinks`, the TCP link and every core:

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outgoing { pub addr: String, pub env: Envelope }

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkEvent {
    Received(Envelope),
    Delivered { from: PeerId, to: PeerId, id: MsgId },
    GaveUp(Envelope),
}

pub trait PeerLink {
    fn send(&mut self, out: Outgoing);
    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent>;
}
```

The trait's doc comment lists the spec's six promises (at most once; delivered while reachable;
one ending per send; `GaveUp` is not "not delivered"; no order; memory only), numbered as in the spec.
The module doc gets the driver-loop sketch from the spec.

- [ ] **Step 1: Write the failing test `tests/peer_contract.rs`**

A test-only `Loopback` (a `VecDeque<LinkEvent>`). Its `send` queues `Received(env)` and then `Delivered { from, to, id }`; its `poll` drains the queue. An echo core, `fn echo(me: PeerId, env: &Envelope) -> Vec<Outgoing>`, answers a `Body::Summary` addressed to `me` with one `Body::IncidentAck { incident: change.incident.id, by: me, version: change.changed_at }`, sent back to `env.from` with a fresh `MsgId { origin: me, .. }`.

```rust
#[test]
fn an_echo_core_answers_through_the_driver_loop() {
    // A (7) sends a Summary (changed_at 42) to B (9) through the link. Run the driver loop:
    // poll, hand each Received to the echo core of env.to, send what it returns, until poll is empty.
    // Assert:
    //  - B received exactly one envelope, the Summary, with from == 7;
    //  - A received exactly one envelope, Body::IncidentAck { incident: <the summary's id>, by: 9, version: 42 };
    //  - A got Delivered { from: 7, to: 9, id: <the summary's MsgId> } and B got Delivered for its answer;
    //  - no GaveUp.
}
```

- [ ] **Step 2: Run it and see it fail to compile**

Run: `cargo test --release --test peer_contract`
Expected: compile error, `PeerLink` / `Outgoing` / `LinkEvent` not found in `rescuemesh::peer`.

- [ ] **Step 3: Add `Outgoing`, `LinkEvent` and `PeerLink` to `src/peer/mod.rs`**, with the doc comments described above.

- [ ] **Step 4: Run it and see it pass**

Run: `cargo test --release --test peer_contract`
Expected: 1 test passes.

- [ ] **Step 5: Write design-log entry D100**

Same shape as D141: a title line `### D100. The peer contract: one envelope, and cores that return what to send (2026-11-27)`, then **Decision**, **Alternatives**, **Why**, **Compatibility**, **Left to the team**, each as short bullets. The content comes from the spec:
- **Decision:** the outbox interface; the envelope with a `MsgId` kept across forwards; link-level deduplication by `(from, id)`; `Body::Summary(IncidentChange)`; the `Ack` receipt; `Reconciling` and `OfflineClaim`.
- **Alternatives:** B (callbacks) and C (async channels), each with its reason.
- **Why:** no I/O in cores; the duplicate rate stays measurable; it matches `paxos` and `directory::watch`.
- **Compatibility:** the variants are last; the pin tests.
- **Left to the team:** the three review questions from the spec.

- [ ] **Step 6: Run the whole suite**

Run: `cargo test --release`
Expected: everything passes.

- [ ] **Step 7: Commit**

```bash
git add src/peer/mod.rs tests/peer_contract.rs docs/design-log.md
git commit -m "The PeerLink interface: send, then poll for what happened; an echo core through the driver loop; design log D100"
```
