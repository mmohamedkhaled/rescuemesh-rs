//! `PeerHost` (design log D103): many simulated peers behind one address. One `rm-load` process on a
//! client machine hosts hundreds of users. Each one's directory row (`Row::addr`) must take both claims
//! on its resources and P2P envelopes (D141), so one listener takes both:
//! - a connection whose first frame is a claim is served by `ClientHost`, as before;
//! - one whose first frame is P2P is handed to the TCP peer link (`ClientHost::start_with_p2p`).
//!
//! Each lifecycle call changes the peer's row and its place on the link together, so the two never
//! disagree. Driving is unchanged: `PeerHost` is a `PeerLink`, polled on the wall clock like
//! `TcpLinks` (poll once before the first send, then wait on `wake()` or until `next_due()`).
//!
//! | Call | Row (`ClientHost`) | P2P link (`TcpLinks`) |
//! |---|---|---|
//! | `add` | a new incarnation | served; online |
//! | `add` of a hosted peer, `restart` | a new incarnation | forgotten (its process started again); online |
//! | `set_online(false)` | disconnected: kept, but no heartbeats, so the servers expire it | offline: nothing in or out, memory kept |
//! | `set_online(true)` | reconnected | online |
//! | `stop` | stopped: no word, the servers expire it | no longer served |
//! | `leave` | gone at once | no longer served |
//!
//! A call for a peer this host does not hold does nothing.

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use tokio::sync::Notify;

use super::msg::PeerId;
use super::net::{TcpConfig, TcpLinks};
use super::{LinkEvent, Outgoing, PeerLink};
use crate::client::Client;
use crate::directory::msg::Row;
use crate::directory::net::{ClientHost, HostConfig};

/// One address, many peers: their rows and their P2P link.
pub struct PeerHost {
    /// `None` only while shutting down: `ClientHost::shutdown` takes it by value.
    host: Option<ClientHost>,
    links: TcpLinks,
    addr: String,
    hosted: BTreeSet<PeerId>,
    offline: BTreeSet<PeerId>,
}

const _: fn() = || {
    fn send<T: Send>() {}
    send::<PeerHost>();
};

impl PeerHost {
    /// Listens on `listen`; rows carry `advertise`, or the address bound. Rows go to the servers
    /// `servers` is connected to. Must run inside a tokio runtime, like `TcpLinks::start`.
    pub async fn start(listen: &str, advertise: Option<&str>, servers: Client, host: HostConfig, link: TcpConfig) -> io::Result<PeerHost> {
        let links = TcpLinks::start(None, link).await?;
        let host = ClientHost::start_with_p2p(listen, advertise, servers, host, links.acceptor()).await?;
        let addr = host.addr().to_string();
        Ok(PeerHost { host: Some(host), links, addr, hosted: BTreeSet::new(), offline: BTreeSet::new() })
    }

    /// Every hosted peer's `Row::addr`.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Hosts the peer of `row`, its row at this address. A peer already hosted came back without a
    /// word: a restart, so that its row and its link both start again.
    pub fn add(&mut self, row: Row) -> PeerId {
        let id = self.host().add(row);
        if self.hosted.insert(id) {
            self.links.add_peer(id);
        } else {
            self.links.restart(id);
        }
        // A process that starts is in coverage: `ClientHost::add` sends its row again.
        self.offline.remove(&id);
        self.links.set_online(id, true);
        id
    }

    /// The peer's process stopped and started again: a new incarnation of its row, and the link
    /// forgets it (its pending sends end with no event, what it received is forgotten).
    pub fn restart(&mut self, row: Row) -> PeerId {
        self.add(row)
    }

    pub fn change(&self, id: PeerId, f: impl FnOnce(&mut Row)) {
        if self.hosted.contains(&id) {
            self.host().change(id, f);
        }
    }

    /// Out of coverage (`false`) while its process keeps running, or back (`true`). Setting the state
    /// it is already in does nothing.
    pub fn set_online(&mut self, id: PeerId, online: bool) {
        if !self.hosted.contains(&id) || self.offline.contains(&id) != online {
            return;
        }
        if online {
            self.offline.remove(&id);
            self.host().reconnect(id);
        } else {
            self.offline.insert(id);
            self.host().disconnect(id);
        }
        self.links.set_online(id, online);
    }

    /// The peer's process stops without a word: the servers expire its row.
    pub fn stop(&mut self, id: PeerId) {
        if self.hosted.remove(&id) {
            self.offline.remove(&id);
            self.host().stop(id);
            self.links.remove_peer(id);
        }
    }

    /// The peer says goodbye: its row is gone at once.
    pub fn leave(&mut self, id: PeerId) {
        if self.hosted.remove(&id) {
            self.offline.remove(&id);
            self.host().leave(id);
            self.links.remove_peer(id);
        }
    }

    /// The rows, claims and their statistics.
    pub fn host(&self) -> &ClientHost {
        self.host.as_ref().expect("the host runs until shutdown")
    }

    /// The P2P link and its counters.
    pub fn links(&self) -> &TcpLinks {
        &self.links
    }

    pub fn next_due(&self) -> Option<u64> {
        self.links.next_due()
    }

    pub fn wake(&self) -> Arc<Notify> {
        self.links.wake()
    }

    /// Every hosted peer says goodbye, then the listener and the link stop. Dropping a `PeerHost`
    /// stops them too, without the goodbyes, as dropping a `ClientHost` does.
    pub fn shutdown(mut self) {
        if let Some(host) = self.host.take() {
            host.shutdown();
        }
    }
}

impl PeerLink for PeerHost {
    fn send(&mut self, out: Outgoing) {
        self.links.send(out);
    }

    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        self.links.poll(now_ms)
    }
}
