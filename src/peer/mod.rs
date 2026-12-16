//! The peer contract (Phase 2, design log D100): what peers (clients) send each other directly, with
//! no server in between, and how a core hands it to the network. The types are in `msg`.
//!
//! A core (dissemination, the pending store, the incident view) never touches the network. Each call
//! takes what arrived and the time, and returns what to send. A driver loop, written once in the
//! runtime, moves envelopes between the cores and a `PeerLink`:
//!
//! ```ignore
//! let out = core.on_received(env, now);         // a core returns Vec<Outgoing>
//! for o in out { link.send(o); }
//! for ev in link.poll(now) { /* route ev to the core of ev's peer */ }
//! ```
//!
//! The same cores run on the fake network (`sim::SimLinks`, virtual time) and on TCP (`net::TcpLinks`,
//! D102). Both run one receipt protocol, `link::LinkCore` (D101). A link's time starts at 0 and a send
//! counts from the last poll, so a caller on the wall clock polls once before its first send. On TCP,
//! `Ack`s are written when the receiver polls, so its driver waits on `wake()` or until `next_due()`
//! rather than sleeping a fixed time.
//!
//! `host::PeerHost`: many simulated peers behind one address, which takes claims and P2P (D103).
//! `bench`: the bench that shows the servers carry no P2P, behind `rm-p2pbench` (D104).
//! `check`: the lab test of the link's promises across the client PCs, behind `rm-p2pcheck` (D105).
//! `gossip`: zone dissemination, a summary spread to a zone's listeners by splitting the list (student 2,
//! D110-D119).
//! `pending`, `offline`: updates held for an offline peer, and an offline client's local log and
//! reconnection (student 3, D120-D129).
//! `reconcile`: claims made offline, conflicts and their resolution (student 4, D130-D139), with
//! `LiveReconciler`, the hand-off from `offline` (D139).
//! `state`, `workload`: the peer's incident view and the Phase 2 workload's peers (student 6, D151-D152).

pub mod bench;
pub mod check;
pub mod host;
pub mod gossip;
pub mod link;
pub mod msg;
pub mod net;
pub mod offline;
pub mod pending;
pub mod reconcile;
pub mod replace;
#[cfg(test)]
mod reconcile_sim;
pub mod sim;
pub mod state;
pub mod workload;

use msg::{Envelope, MsgId, PeerId};

/// One envelope to send, and where its receiver listens (`Row::addr`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outgoing {
    pub addr: String,
    pub env: Envelope,
}

/// What a `PeerLink` reports from `poll`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkEvent {
    /// `env.to` received this envelope: the first copy from `env.from`.
    Received(Envelope),
    /// The receiver acknowledged this send.
    Delivered { from: PeerId, to: PeerId, id: MsgId },
    /// The link stopped trying, and hands the envelope back (for example, to hold for later).
    GaveUp(Envelope),
}

/// The network between peers, as a core's driver loop sees it. Implemented by `SimLinks` (the fake
/// network) and by `TcpLinks` (the TCP link).
///
/// The promises every `PeerLink` keeps:
///
/// 1. **At most once.** `Received` comes at most once per `(from, to, id)`, for as long as the
///    receiver remembers that envelope, which is at least as long as a sender goes on resending it.
///    The key includes `to`: the same message sent to two peers behind one link arrives at both.
/// 2. **Delivered while reachable.** If both ends stay reachable long enough, the envelope is
///    `Received` and the sender gets `Delivered`.
/// 3. **One ending per send.** Each `send` ends in exactly one `Delivered` or one `GaveUp` for the
///    sender.
/// 4. **`GaveUp` is not "not delivered."** The receiver may have the envelope and only the `Ack` was
///    lost. Whoever sends it again later must expect it to be a duplicate.
/// 5. **No order.** Envelopes may arrive in any order, even between the same two peers.
/// 6. **Memory only.** Unacknowledged envelopes are lost if the sender's process stops. The offline
///    client's local log keeps what must survive a restart.
/// 7. **Checked.** Every `Received` envelope has passed `Envelope::check`. The link drops one that
///    fails without passing it on or acknowledging it, so its sender ends in `GaveUp`.
pub trait PeerLink {
    /// Hand over an envelope. Never blocks and never fails here: what happens to it comes back from
    /// `poll`.
    fn send(&mut self, out: Outgoing);

    /// What happened since the last call, oldest first. `SimLinks` advances its virtual time to
    /// `now_ms`; the TCP link uses it for its timers.
    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent>;
}
