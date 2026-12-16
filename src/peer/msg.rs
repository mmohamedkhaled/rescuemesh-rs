//! What travels between peers (design log D100).
//!
//! A message is an `Envelope`: an ID that names it for good, this hop's sender and receiver, and a
//! `Body`. On the wire it goes as `P2pFrame::Deliver`, and the receiver answers each copy with
//! `P2pFrame::Ack`, the link's receipt.
//!
//! There are two kinds of duplicate:
//!
//! - **The link's duplicates.** A resend of the same envelope by the same sender, because an `Ack` was
//!   lost. The link drops it: each receiver sees each `(from, id)` at most once. The key includes the
//!   receiver (`(from, to, id)`): one forwarder sending the same message to two peers behind one
//!   listener sends two different envelopes, and both arrive.
//! - **The application's duplicates.** The same message (`id`) from two different senders, for example
//!   two neighbours forwarding the same summary. The link passes both on. The dissemination core's seen
//!   set, keyed by `id`, catches it and counts it, so the duplicate rate stays measurable.
//!
//! A sender never sends the same `id` to the same peer twice on purpose; the link treats a second copy
//! as a resend.

use serde::{Deserialize, Serialize};

use crate::directory::msg::{ClientId, Key, ResourceRef, Row};
use crate::types::{IncidentChange, Index, RequestId, TaskRef};

/// A peer is a client: the same number as its directory row's `id`.
pub type PeerId = ClientId;

/// Largest P2P frame a peer's listener reads: a summary with its plan fits many times over.
pub const MAX_P2P_FRAME: usize = 64 << 10;
/// A sanity bound on `Envelope::hops`. Dissemination sets its own, smaller hop limit.
pub const MAX_HOPS: u8 = 32;

/// Names one message for good. Made by the peer that created the message, and kept when the message is
/// forwarded or held and delivered later.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MsgId {
    pub origin: PeerId,
    /// The origin's `Row::incarnation` (its start time in ms), so that a restarted peer, whose `seq`
    /// starts again, does not reuse an ID.
    pub incarnation: u64,
    pub seq: u64,
}

/// Makes one peer's message IDs. There is exactly one per peer, owned by the peer's runtime and lent to
/// its cores (`&mut MsgIds`): two cores that numbered messages on their own would reuse an ID, and the
/// link and the seen set would then drop a message as a copy of another.
#[derive(Clone, Debug)]
pub struct MsgIds {
    origin: PeerId,
    incarnation: u64,
    next_seq: u64,
}

impl MsgIds {
    /// `incarnation` is the peer's `Row::incarnation`; a restarted peer starts a new `MsgIds` with its
    /// new incarnation.
    pub fn new(origin: PeerId, incarnation: u64) -> Self {
        MsgIds { origin, incarnation, next_seq: 1 }
    }

    /// An ID no earlier call returned. `seq` starts at 1.
    pub fn fresh(&mut self) -> MsgId {
        let id = MsgId { origin: self.origin, incarnation: self.incarnation, seq: self.next_seq };
        self.next_seq += 1;
        id
    }
}

/// One message on one hop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub id: MsgId,
    /// This hop's sender and receiver. Several peers can share one address, so `to` routes.
    pub from: PeerId,
    pub to: PeerId,
    /// 0 when sent by its origin; each forward adds 1.
    pub hops: u8,
    /// The origin's wall clock when it created the message, kept when forwarded. For measurement only
    /// (delivery latency); never used to decide anything.
    pub created_ms: u64,
    pub body: Body,
}

impl Envelope {
    /// Envelopes come from other clients, so they are checked as servers check rows (design log D26,
    /// D36). The link runs this on every envelope it receives and drops one that fails (`PeerLink`,
    /// promise 7), so a core only ever sees checked envelopes: a forwarder's `hops + 1` cannot overflow.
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
        if let Body::ResourceOffer(row) = &self.body {
            row.check()?;
            if row.id != self.from || self.id.origin != row.id || self.id.incarnation != row.incarnation || self.hops != 0 || row.addr.is_empty() {
                return Err("a resource offer must come directly from its owner");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Body {
    /// An incident as the sender knows it. The same type `changes_since` returns, so the cloud and the
    /// peers hand the incident view one kind of update. `changed_at` is its version: a higher one is
    /// newer. 0 means the cloud has not confirmed it yet (a speculative entry).
    Summary(IncidentChange),
    /// A peer saw, or is responding to, an incident.
    IncidentAck(IncidentAck),
    /// A summary spread through a zone by splitting its listener list (student 2, design log D110).
    /// The receiver keeps the summary, acknowledges it to `origin`, and forwards it to `part`.
    Disseminate(Dissem),
    /// One owner's current resource catalogue. A zone subscriber may use it to contact the owner
    /// directly. Only the owner's claim reply grants a reservation.
    ResourceOffer(Row),
}

/// One listener of a zone, as a dissemination carries it: its peer ID and its P2P address
/// (`Row::addr`).
pub type Member = (PeerId, String);

/// A summary on its way through a zone (`Body::Disseminate`, student 2, D110).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dissem {
    /// The summary itself, the same type as `Body::Summary`.
    pub summary: IncidentChange,
    /// The peer that started this dissemination (the incident's reporter), and where it listens, so
    /// that each listener can acknowledge to it.
    pub origin: PeerId,
    pub origin_addr: String,
    /// The listeners this receiver is responsible for: it forwards the summary to them. Empty for a
    /// leaf, a repair, or the random-push comparison mode.
    pub part: Vec<Member>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentAck {
    pub incident: RequestId,
    pub by: PeerId,
    /// The version (`changed_at`) of the incident the peer acknowledged.
    pub version: Index,
}

/// What a peer's listener reads and writes, inside `types::Frame::P2p`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum P2pFrame {
    Deliver(Envelope),
    /// The receipt for one `Deliver`, sent for every copy, a duplicate included, so the sender stops
    /// resending. `from` is the receiver that acknowledges, `to` the original sender. A peer acknowledging
    /// an incident sends a `Body::IncidentAck` in an envelope of its own instead.
    Ack { from: PeerId, to: PeerId, id: MsgId },
}

/// What a claim is on (shared by offline support and reconciliation, students 3 and 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ClaimTarget {
    Resource(ResourceRef),
    /// A response task: one action of the plan taken for an incident (design log D134, D139).
    Task(TaskRef),
}

/// A claim made while offline. Offline support keeps it in the local log and hands it to
/// `reconcile::on_reconnect` when the peer is back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineClaim {
    pub target: ClaimTarget,
    pub claimer: PeerId,
    /// The version of the item the claimer saw, as a directory `Key` (`(incarnation, version)`, compared
    /// as a pair). For a resource it is the owner's row key: the incarnation matters, because an owner's
    /// version starts again at 1 when it restarts. For a task it is `(0, changed_at)`: a log index never
    /// starts again.
    pub seen: Key,
    /// The claimer's own clock when it claimed: for the report and the reconciliation delay, and, with
    /// `lease_ms`, when the claimer stops counting on the item (on its own clock only).
    pub made_ms: u64,
    /// Added for reconciliation (design log D138). The request the claim is made under, kept in the
    /// local log so that a send after a restart is the same claim to the owner, not a second claimer.
    pub request: RequestId,
    /// How long the claimer may count on the item. A contest whose loser never comes back ends when
    /// this runs out.
    pub lease_ms: u64,
    /// The claimer already acted on the claim (sent a volunteer, used the item). Written to the local
    /// log before the action is shown. The owner refuses a claim not acted on quietly, and makes one
    /// acted on `Reconciling` (D131).
    pub acted: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::{ClaimMsg, Claimer, ResourceRef};
    use crate::net::encode;
    use crate::types::{AdminReq, Category, ClientMsg, Frame, Incident, IncidentChange, IncidentSpec, IncidentStatus, Index, NodeReply, PeerMsg, RequestId};

    fn summary(changed_at: Index) -> Body {
        let id = RequestId { client: 7, seq: 1 };
        let spec = IncidentSpec { reporter: 7, category: Category::Flooding, zone: 3, severity: 4, created_ms: 1_000, ttl_ms: 600_000 };
        Body::Summary(IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Open }, changed_at, outcome: None })
    }

    fn good() -> Envelope {
        Envelope { id: MsgId { origin: 7, incarnation: 1_700_000_000_000, seq: 1 }, from: 7, to: 9, hops: 0, created_ms: 1_000, body: summary(42) }
    }

    #[test]
    fn check_accepts_a_good_envelope() {
        assert_eq!(good().check(), Ok(()));
        let edge = Envelope { hops: MAX_HOPS, ..good() };
        assert_eq!(edge.check(), Ok(()), "exactly MAX_HOPS is allowed");
    }

    #[test]
    fn check_refuses_a_zero_incarnation() {
        let mut e = good();
        e.id.incarnation = 0;
        assert!(e.check().is_err());
    }

    #[test]
    fn check_refuses_a_zero_seq() {
        let mut e = good();
        e.id.seq = 0;
        assert!(e.check().is_err());
    }

    #[test]
    fn check_refuses_a_send_to_itself() {
        let e = Envelope { to: 7, ..good() };
        assert!(e.check().is_err());
    }

    #[test]
    fn check_refuses_too_many_hops() {
        let e = Envelope { hops: MAX_HOPS + 1, ..good() };
        assert!(e.check().is_err());
    }

    fn offer() -> Envelope {
        use crate::directory::msg::{Caps, ResourceItem, Role};
        let item = ResourceItem { item: 0, kind: crate::types::ResourceKind::Pump, quantity: 1, available: true };
        let row = Row { id: 7, incarnation: 5, version: 3, role: Role::Resource, zone: 3, caps: Caps::NONE, addr: "h:1".into(), resources: vec![item], subscribed: Vec::new() };
        Envelope { id: MsgId { origin: 7, incarnation: 5, seq: 1 }, from: 7, to: 9, hops: 0, created_ms: 1_000, body: Body::ResourceOffer(row) }
    }

    /// A resource offer comes straight from its owner, with the owner's address, and its row is checked
    /// like a directory row's (design log D160).
    #[test]
    fn check_refuses_an_offer_that_is_not_its_owners() {
        assert_eq!(offer().check(), Ok(()));
        let row = |f: fn(&mut Row)| {
            let mut e = offer();
            if let Body::ResourceOffer(r) = &mut e.body {
                f(r);
            }
            e
        };
        for (what, bad) in [
            ("another owner's row", row(|r| r.id = 8)),
            ("another incarnation's row", row(|r| r.incarnation = 6)),
            ("no address to claim at", row(|r| r.addr.clear())),
            ("a row the directory refuses", row(|r| r.version = 0)),
            ("forwarded", Envelope { hops: 1, ..offer() }),
            ("sent by another peer", Envelope { from: 8, ..offer() }),
            ("another origin's message", Envelope { id: MsgId { origin: 8, incarnation: 5, seq: 1 }, ..offer() }),
        ] {
            assert!(bad.check().is_err(), "{what}");
        }
        let bytes = bincode::serialize(&P2pFrame::Deliver(offer())).unwrap();
        assert!(matches!(bincode::deserialize::<P2pFrame>(&bytes).unwrap(), P2pFrame::Deliver(e) if e == offer()));
    }

    #[test]
    fn every_new_frame_survives_encoding() {
        let ack = Envelope {
            id: MsgId { origin: 9, incarnation: 5, seq: 2 },
            from: 9,
            to: 7,
            body: Body::IncidentAck(IncidentAck { incident: RequestId { client: 7, seq: 1 }, by: 9, version: 42 }),
            ..good()
        };
        let frames = [P2pFrame::Deliver(good()), P2pFrame::Deliver(ack), P2pFrame::Ack { from: 9, to: 7, id: good().id }];
        for original in frames {
            let bytes = encode(&Frame::P2p(original.clone()));
            match bincode::deserialize::<Frame>(&bytes).expect("decodes") {
                Frame::P2p(back) => assert_eq!(back, original),
                other => panic!("decoded as another frame: {other:?}"),
            }
        }
    }

    #[test]
    fn an_offline_claim_survives_encoding() {
        for target in [ClaimTarget::Resource(ResourceRef { owner: 5, item: 2 }), ClaimTarget::Task(TaskRef { incident: RequestId { client: 7, seq: 3 }, index: 1 })] {
            let claim = OfflineClaim { target, claimer: 9, seen: (3, 11), made_ms: 1_234, request: RequestId { client: 9, seq: 4 }, lease_ms: 30_000, acted: true };
            let back: OfflineClaim = bincode::deserialize(&bincode::serialize(&claim).unwrap()).unwrap();
            assert_eq!(back, claim);
        }
    }

    #[test]
    fn one_allocator_gives_each_message_its_own_id() {
        let mut ids = MsgIds::new(7, 1_700_000_000_000);
        let first = ids.fresh();
        assert_eq!(first, MsgId { origin: 7, incarnation: 1_700_000_000_000, seq: 1 }, "seq starts at 1, which check() accepts");
        let rest: std::collections::BTreeSet<MsgId> = (0..1_000).map(|_| ids.fresh()).collect();
        assert_eq!(rest.len(), 1_000, "no ID repeats");
        assert!(!rest.contains(&first));
    }

    /// Bincode 1 writes an enum's variant number first, as a little-endian u32.
    fn tag(bytes: &[u8]) -> u32 {
        u32::from_le_bytes(bytes[..4].try_into().unwrap())
    }

    #[test]
    fn existing_frame_variants_keep_their_numbers() {
        let request = RequestId { client: 1, seq: 1 };
        let claim = ClaimMsg::Claim { item: ResourceRef { owner: 5, item: 2 }, request, attempt: 1, plan: 1, claimer: Claimer::Client(1) };
        assert_eq!(tag(&encode(&Frame::Peer { from: 1, msg: PeerMsg::Ping { seq: 1, sent_us: 1 } })), 0);
        assert_eq!(tag(&encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)))), 1);
        assert_eq!(tag(&encode(&Frame::Reply(NodeReply::TakeAck { request }))), 2);
        assert_eq!(tag(&encode(&Frame::Claim(claim))), 3);
        assert_eq!(tag(&encode(&Frame::P2p(P2pFrame::Ack { from: 9, to: 7, id: good().id }))), 4);
    }

    #[test]
    fn incident_status_keeps_its_numbers() {
        assert_eq!(bincode::serialize(&IncidentStatus::Open).unwrap(), [0, 0, 0, 0]);
        assert_eq!(bincode::serialize(&IncidentStatus::Planned).unwrap(), [1, 0, 0, 0]);
        assert_eq!(bincode::serialize(&IncidentStatus::Reconciling).unwrap(), [2, 0, 0, 0]);
    }
}
