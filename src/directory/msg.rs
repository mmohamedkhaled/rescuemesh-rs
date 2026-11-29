//! What crosses the network for the directory and for claims.
//!
//! Directory messages go from clients to all three cloud servers, back from a server to the client
//! that asked, and between servers when one copies another's table. Claim messages go straight to
//! the resource being claimed; no server is in between.

use serde::{Deserialize, Serialize};

use crate::planner::ZONES;
use crate::types::{NodeId, RequestId, ResourceKind, ZoneId};

/// A client's ID: the same number as `RequestId::client` in the requests it sends.
pub type ClientId = u64;

/// `(incarnation, version)`, compared as a pair: the incarnation first, then the version.
pub type Key = (u64, u64);

/// Longest contact address a server stores (`host:port`).
pub const MAX_ADDR: usize = 64;
/// Most resources one client may list in its row.
pub const MAX_ITEMS: usize = 32;
pub const MAX_QUANTITY: u32 = 1_000;
/// Most zones one client may subscribe to (design log D141).
pub const MAX_SUB_ZONES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Role {
    /// Reports incidents and may request resources.
    User,
    /// Owns one or more resources and decides who may use them.
    Resource,
}

/// What a client can do or provide, as a set of bits. Bits 0 to 9 are the resource kinds, in the
/// order of `ResourceKind::ALL`; bits 10 to 63 are free for users' skills.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Caps(pub u64);

impl Caps {
    pub const NONE: Caps = Caps(0);

    pub fn kind(kind: ResourceKind) -> Caps {
        let bit = ResourceKind::ALL.iter().position(|k| *k == kind).expect("every kind is in ALL");
        Caps(1 << bit)
    }

    pub fn bit(n: u8) -> Caps {
        Caps(1 << (n % 64))
    }

    pub fn with(self, other: Caps) -> Caps {
        Caps(self.0 | other.0)
    }

    /// True if every capability in `wanted` is here (so `Caps::NONE` is in every set).
    pub fn has(self, wanted: Caps) -> bool {
        self.0 & wanted.0 == wanted.0
    }
}

/// One resource a resource client owns.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceItem {
    /// The owner's own number for it. `ResourceRef { owner, item }` names it everywhere else.
    pub item: u32,
    pub kind: ResourceKind,
    pub quantity: u32,
    /// False while a claim holds it.
    pub available: bool,
}

/// One client's row, exactly as the client publishes it. Only that client writes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub id: ClientId,
    /// Changes each time the client process starts (its start time in ms), so that a restarted client,
    /// whose version starts at 1 again, is not taken for old news.
    pub incarnation: u64,
    /// The client adds 1 on every change.
    pub version: u64,
    pub role: Role,
    pub zone: ZoneId,
    pub caps: Caps,
    /// Where claims and direct messages go: `host:port`. Several simulated clients may share one
    /// listener, which routes by client ID.
    pub addr: String,
    /// Empty for users.
    pub resources: Vec<ResourceItem>,
    /// The zones whose incident updates this client wants (design log D141). Peers find a zone's
    /// subscribers with `Query::Listening`; the updates themselves go peer to peer, not through a server.
    pub subscribed: Vec<ZoneId>,
}

impl Row {
    pub fn key(&self) -> Key {
        (self.incarnation, self.version)
    }

    /// Rows come from clients, so a server checks sizes and ranges before it stores one
    /// (design log D26, D36).
    pub fn check(&self) -> Result<(), &'static str> {
        if self.incarnation == 0 || self.version == 0 {
            return Err("incarnation and version start at 1");
        }
        if self.zone >= ZONES {
            return Err("zone out of range");
        }
        if self.addr.len() > MAX_ADDR {
            return Err("address too long");
        }
        if self.resources.len() > MAX_ITEMS {
            return Err("too many resources");
        }
        if self.resources.iter().any(|r| r.quantity == 0 || r.quantity > MAX_QUANTITY) {
            return Err("quantity out of range");
        }
        for (i, r) in self.resources.iter().enumerate() {
            if self.resources[..i].iter().any(|o| o.item == r.item) {
                return Err("an item number appears twice");
            }
        }
        if self.subscribed.len() > MAX_SUB_ZONES {
            return Err("too many subscribed zones");
        }
        for (i, z) in self.subscribed.iter().enumerate() {
            if *z >= ZONES {
                return Err("subscribed zone out of range");
            }
            if self.subscribed[..i].contains(z) {
                return Err("a subscribed zone appears twice");
            }
        }
        Ok(())
    }
}

/// What a client sends about its own row, to all three servers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Update {
    /// The full current row: after a change (higher version) or as a heartbeat (same version).
    Publish(Row),
    /// The client is going offline. Carries a higher version than its last row.
    Leave { id: ClientId, incarnation: u64, version: u64 },
}

impl Update {
    pub fn id(&self) -> ClientId {
        match self {
            Update::Publish(row) => row.id,
            Update::Leave { id, .. } => *id,
        }
    }

    pub fn key(&self) -> Key {
        match self {
            Update::Publish(row) => row.key(),
            Update::Leave { incarnation, version, .. } => (*incarnation, *version),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Query {
    /// Everyone online.
    Online,
    InZone(ZoneId),
    /// Clients with every capability in `caps`, in `zone` if one is given.
    WithCaps {
        caps: Caps,
        zone: Option<ZoneId>,
    },
    /// Clients subscribed to updates for this zone (design log D141). Added last, so older encodings
    /// still read.
    Listening(ZoneId),
}

/// Which rows a subscriber or a query wants. The default matches everyone. A row matches when every
/// field that is set matches.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filter {
    pub zone: Option<ZoneId>,
    pub caps: Caps,
    /// Only clients subscribed to this zone.
    pub listening: Option<ZoneId>,
}

impl Filter {
    pub fn of(query: &Query) -> Filter {
        match query {
            Query::Online => Filter::default(),
            Query::InZone(z) => Filter { zone: Some(*z), ..Filter::default() },
            Query::WithCaps { caps, zone } => Filter { zone: *zone, caps: *caps, listening: None },
            Query::Listening(z) => Filter { listening: Some(*z), ..Filter::default() },
        }
    }

    pub fn matches(&self, row: &Row) -> bool {
        self.zone.map_or(true, |z| row.zone == z) && row.caps.has(self.caps) && self.listening.map_or(true, |z| row.subscribed.contains(&z))
    }
}

/// A row change, as subscribers receive it: inside a server, and pushed to clients (design log D140).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    Added(Row),
    Changed { old: Row, new: Row },
    Expired(Row),
    Left(Row),
}

impl Change {
    /// The row after the change (or the row that went), and the row before it for `Changed`.
    pub fn rows(&self) -> (&Row, Option<&Row>) {
        match self {
            Change::Added(r) | Change::Expired(r) | Change::Left(r) => (r, None),
            Change::Changed { old, new } => (new, Some(old)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarkKind {
    /// The client said it was leaving. Only a higher key brings the row back.
    Left,
    /// The row expired. The same key brings it back: a client that was cut off for a while still
    /// sends the version it had.
    Expired,
}

/// What a server remembers for a while about a row it no longer holds, so that a delayed older
/// update cannot bring the row back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    pub kind: MarkKind,
    pub key: Key,
}

/// A server's copy, as it sends it to another server. Times are ages on the sender's clock, never
/// timestamps, so only the receiver's clock is used for expiry (design log D44).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirSnapshot {
    /// Each row, and how long ago the sender last heard from its client.
    pub rows: Vec<(Row, u64)>,
    /// Each mark, and how much longer the sender would have kept it.
    pub marks: Vec<(ClientId, Mark, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DirMsg {
    /// Client to server.
    Update(Update),
    /// Client to server. Any server answers from its own copy.
    Query {
        qid: u64,
        query: Query,
    },
    /// Server to the client that asked.
    QueryResult {
        qid: u64,
        server: NodeId,
        rows: Vec<Row>,
    },
    /// A server that returns after being silent asks a peer for its table.
    SnapshotReq,
    SnapshotReply(DirSnapshot),
    // ----- client subscriptions (design log D140); added last, so older encodings still read -----
    /// Client to every server: send me the rows that match `filter`, then every change to them.
    /// `sid` is the client's own number for the subscription. Sent again on the same connection with
    /// the same filter, it is a repeat and changes nothing; with another filter it replaces the old
    /// one. A client re-sends its subscriptions on every new connection.
    Subscribe {
        sid: u64,
        filter: Filter,
    },
    /// Client to server. A closed connection ends every subscription made on it as well.
    Unsubscribe {
        sid: u64,
    },
    /// Server to client: every matching row in this server's copy. Sent first, once the copy is
    /// settled, and again whenever the server cannot vouch for the changes in between: after its
    /// queue for the subscriber overflowed, or after the server was silent.
    Subscribed {
        sid: u64,
        server: NodeId,
        rows: Vec<Row>,
    },
    /// Server to client: changes since the last `Subscribed` or `Notify`, oldest first.
    Notify {
        sid: u64,
        server: NodeId,
        changes: Vec<Change>,
    },
}

// ---------------------------------------------------------------------------
// Claims: sent to the resource itself
// ---------------------------------------------------------------------------

/// Names one resource: its owner and the owner's number for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ResourceRef {
    pub owner: ClientId,
    pub item: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Claimer {
    /// A cloud server claiming for the plan of a request it was assigned.
    Server(NodeId),
    /// A user client claiming directly.
    Client(ClientId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefuseReason {
    /// Another request holds it, or an older attempt of this request does (design log D89).
    Held,
    /// This request has a newer attempt, so this one has been superseded.
    Superseded,
    /// The owner has no such item.
    NoSuchItem,
    /// A claim made offline (`ClaimMsg::Speculative`) that lost: another party holds the item, and the
    /// claimer had not acted on its claim, so it simply drops it (design log D130, D131).
    Stale,
    /// The item is in a contest (`Reconciling`, D131): a claim made offline that the claimer had already
    /// acted on, while another party held the item. The claimer must undo what it did and `Withdraw`.
    /// A new claim on a contested item gets the same answer until the contest is closed.
    Contested,
}

/// `plan` numbers the claimer's plans within one attempt (a refused claim means a new plan). It does
/// not change who may hold a resource; it only stops a release from an earlier plan from undoing a
/// later plan's claim of the same item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaimMsg {
    Claim {
        item: ResourceRef,
        request: RequestId,
        attempt: u32,
        plan: u32,
        claimer: Claimer,
    },
    /// Counts only if it names the holder: request, attempt and claimer (design log D93), and a plan not
    /// older than the holder's.
    Release {
        item: ResourceRef,
        request: RequestId,
        attempt: u32,
        plan: u32,
        claimer: Claimer,
    },
    /// `lease_ms` is how much of the lease is left when the resource answers, on its own clock.
    /// `version` is the owner's row version that first showed this grant; a repeated claim gets the same one.
    Granted {
        item: ResourceRef,
        request: RequestId,
        attempt: u32,
        plan: u32,
        lease_ms: u64,
        version: u64,
    },
    /// `version` is the owner's current row version, and `held_for_ms` how long the current holder has
    /// had the item (0 if none). With the claimer's own records they tell a refusal caused by a stale
    /// directory from a real contest between two claimers.
    Refused {
        item: ResourceRef,
        request: RequestId,
        attempt: u32,
        plan: u32,
        reason: RefuseReason,
        version: u64,
        held_for_ms: u64,
    },
    /// A claim made while the claimer could not reach the owner (design log D131), sent on reconnect.
    /// `seen` is the owner's row key `(incarnation, version)` the claimer last saw showing the item free.
    /// `acted` says the claimer already did something it cannot simply take back (sent a responder);
    /// `left_ms` is how much of its own offline lease is left, on its own clock, when this is sent. The
    /// answer is `Granted` or `Refused` (`Stale`, `Contested`), with attempt and plan 0. Added last, so
    /// older encodings still read.
    Speculative {
        item: ResourceRef,
        request: RequestId,
        claimer: Claimer,
        seen: Key,
        acted: bool,
        left_ms: u64,
    },
    /// The loser of a contest has undone what it did on its claim: it no longer counts on the item (D131).
    Withdraw {
        item: ResourceRef,
        request: RequestId,
        claimer: Claimer,
    },
}

impl ClaimMsg {
    pub fn item(&self) -> ResourceRef {
        match self {
            ClaimMsg::Claim { item, .. }
            | ClaimMsg::Release { item, .. }
            | ClaimMsg::Granted { item, .. }
            | ClaimMsg::Refused { item, .. }
            | ClaimMsg::Speculative { item, .. }
            | ClaimMsg::Withdraw { item, .. } => *item,
        }
    }
}
