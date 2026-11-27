//! updates held for a peer that is offline (design log d121).
//!
//! when a peer cannot reach another peer, it may keep the update and hand it over when that peer
//! comes back. this is best effort: the store is bounded, and an update that is no longer worth
//! delivering is dropped. for anything the cloud knows, the cloud's `changes_since` is the backstop
//! (d124), so a dropped update costs time, not correctness.
//!
//! the rules:
//! - one update per (recipient, key). a newer version replaces the held one (superseded). an equal
//!   version is a duplicate and an older one is stale; both are refused.
//! - an update whose own ttl has ended is obsolete: refused when offered, dropped when held.
//! - an update held longer than `max_age_ms` is dropped (aged). after that long the recipient is
//!   better served by the cloud.
//! - per recipient at most `max_per_peer` updates and `max_bytes_per_peer` bytes, and over all
//!   recipients at most `max_bytes`. when a limit is passed the lowest priority update goes first,
//!   and among equal priorities the one held longest (evicted).
//! - handing over takes two steps. `collect` gives the held updates with their sequence numbers and
//!   keeps them. `ack(upto)` removes them once the recipient has them on disk. so a lost answer is
//!   just collected again, and the recipient drops the duplicate by its version.
//!
//! no i/o and no clock in the store itself: time comes in as an argument. it is wall clock ms, the
//! same clock as `IncidentSpec::created_ms`, because an update's expiry is measured against it.
//! the `net` part at the end is a small tcp stand-in until the peer transport (student 1) is merged.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use serde::{Deserialize, Serialize};

use crate::directory::msg::ClientId;

/// what the store needs to know about an update. the peer update type implements it
/// (`offline::PeerUpdate`), and so will the transport's envelope once it exists.
pub trait Held: Clone {
    /// what the update is about. a newer version of the same key replaces an older one.
    type Key: Ord + Clone + Debug;
    fn key(&self) -> Self::Key;
    /// higher wins. must not change for the same update.
    fn version(&self) -> u64;
    /// wall clock ms after which the update is obsolete (the incident's ttl).
    fn expires_ms(&self) -> u64;
    /// bytes it costs to keep, roughly its encoded size.
    fn size(&self) -> usize;
    /// when space runs out the lowest priority goes first.
    fn priority(&self) -> u8;
}

/// the retention limits. see the module comment for what each one does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retention {
    pub max_per_peer: usize,
    pub max_bytes_per_peer: usize,
    pub max_bytes: usize,
    /// 0 means no age limit.
    pub max_age_ms: u64,
}

impl Default for Retention {
    /// 256 updates or 64 kib per peer, 4 mib in all, two minutes. the numbers and why: d121.
    fn default() -> Self {
        Retention { max_per_peer: 256, max_bytes_per_peer: 64 * 1024, max_bytes: 4 << 20, max_age_ms: 120_000 }
    }
}

/// what happened to an offered update.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Offered {
    /// kept, nothing held for this key before.
    Held,
    /// kept, and it replaced an older version.
    Replaced,
    /// the same version is held already.
    Duplicate,
    /// a newer version is held already.
    Stale,
    /// its ttl has ended.
    Obsolete,
    /// bigger than a limit by itself.
    TooBig,
    /// kept for a moment, then pushed out by a limit (it had the lowest priority).
    Evicted,
}

impl Offered {
    /// the update is in the store now.
    pub fn kept(self) -> bool {
        matches!(self, Offered::Held | Offered::Replaced)
    }
}

/// why a held update left the store without being delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DropWhy {
    Superseded,
    TtlEnded,
    Aged,
    Evicted,
}

/// one drop, recorded when `record_drops` is on (for tests and measurements).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dropped<K> {
    pub peer: ClientId,
    pub key: K,
    pub version: u64,
    pub why: DropWhy,
}

/// counters. every update that was kept ends up in exactly one of delivered, superseded, ttl_ended,
/// aged, evicted, or is still held (`items_now`); the tests check that.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingStats {
    pub offered: u64,
    /// offers that were kept (held or replaced), including those evicted right away.
    pub held: u64,
    pub duplicates: u64,
    pub stale: u64,
    pub refused_obsolete: u64,
    pub refused_too_big: u64,
    /// removed by the recipient's ack.
    pub delivered: u64,
    pub superseded: u64,
    pub ttl_ended: u64,
    pub aged: u64,
    pub evicted: u64,
    pub items_now: u64,
    pub bytes_now: u64,
    pub peers_now: u64,
}

impl PendingStats {
    /// kept updates that left without being delivered.
    pub fn dropped(&self) -> u64 {
        self.superseded + self.ttl_ended + self.aged + self.evicted
    }
}

struct Item<U> {
    seq: u64,
    held_ms: u64,
    size: usize,
    update: U,
}

struct Peer<U: Held> {
    items: BTreeMap<U::Key, Item<U>>,
    by_seq: BTreeMap<u64, U::Key>,
    bytes: usize,
}

/// the updates one peer holds for others.
pub struct PendingStore<U: Held> {
    cfg: Retention,
    /// changes when the store is made again (a restarted holder). an ack carries the epoch of the
    /// collect it answers, so an ack meant for an old store cannot remove updates of a new one.
    epoch: u64,
    peers: BTreeMap<ClientId, Peer<U>>,
    next_seq: u64,
    // three orders over every held update, as (value, seq, recipient):
    // which to evict first (lowest priority, then oldest), which aged first, which expires first.
    by_priority: BTreeSet<(u8, u64, ClientId)>,
    by_age: BTreeSet<(u64, u64, ClientId)>,
    by_expiry: BTreeSet<(u64, u64, ClientId)>,
    bytes: usize,
    items: usize,
    stats: PendingStats,
    record: bool,
    dropped: Vec<Dropped<U::Key>>,
}

impl<U: Held> PendingStore<U> {
    /// an empty store. `epoch` must differ from any earlier store of the same holder; the wall
    /// clock at start is a good choice.
    pub fn new(cfg: Retention, epoch: u64) -> Self {
        PendingStore {
            cfg,
            epoch,
            peers: BTreeMap::new(),
            next_seq: 1,
            by_priority: BTreeSet::new(),
            by_age: BTreeSet::new(),
            by_expiry: BTreeSet::new(),
            bytes: 0,
            items: 0,
            stats: PendingStats::default(),
            record: false,
            dropped: Vec::new(),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn config(&self) -> Retention {
        self.cfg
    }

    /// keep a list of every drop, read with `take_dropped`.
    pub fn record_drops(&mut self, on: bool) {
        self.record = on;
    }

    pub fn take_dropped(&mut self) -> Vec<Dropped<U::Key>> {
        std::mem::take(&mut self.dropped)
    }

    pub fn stats(&self) -> PendingStats {
        let mut s = self.stats;
        s.items_now = self.items as u64;
        s.bytes_now = self.bytes as u64;
        s.peers_now = self.peers.len() as u64;
        s
    }

    /// how many updates are held for `peer`.
    pub fn held_for(&self, peer: ClientId) -> usize {
        self.peers.get(&peer).map_or(0, |p| p.items.len())
    }

    /// the peers something is held for.
    pub fn peers(&self) -> Vec<ClientId> {
        self.peers.keys().copied().collect()
    }

    /// the update held for `peer` under `key`, if any.
    pub fn get(&self, peer: ClientId, key: &U::Key) -> Option<&U> {
        self.peers.get(&peer).and_then(|p| p.items.get(key)).map(|it| &it.update)
    }

    /// keep `update` for `peer`, who could not be reached.
    pub fn offer(&mut self, peer: ClientId, update: U, now_ms: u64) -> Offered {
        self.stats.offered += 1;
        self.expire(now_ms);
        if update.expires_ms() <= now_ms {
            self.stats.refused_obsolete += 1;
            return Offered::Obsolete;
        }
        let size = update.size();
        if size > self.cfg.max_bytes_per_peer || size > self.cfg.max_bytes {
            self.stats.refused_too_big += 1;
            return Offered::TooBig;
        }
        let key = update.key();
        let mut replaced = false;
        if let Some(old) = self.peers.get(&peer).and_then(|p| p.items.get(&key)) {
            let (have, old_seq) = (old.update.version(), old.seq);
            if update.version() == have {
                self.stats.duplicates += 1;
                return Offered::Duplicate;
            }
            if update.version() < have {
                self.stats.stale += 1;
                return Offered::Stale;
            }
            // the held one is obsolete now: the newer version takes its place
            self.remove(peer, old_seq, Some(DropWhy::Superseded));
            replaced = true;
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        let (prio, expires) = (update.priority(), update.expires_ms());
        let p = self.peers.entry(peer).or_insert_with(|| Peer { items: BTreeMap::new(), by_seq: BTreeMap::new(), bytes: 0 });
        p.items.insert(key.clone(), Item { seq, held_ms: now_ms, size, update });
        p.by_seq.insert(seq, key);
        p.bytes += size;
        self.bytes += size;
        self.items += 1;
        self.by_priority.insert((prio, seq, peer));
        self.by_age.insert((now_ms, seq, peer));
        self.by_expiry.insert((expires, seq, peer));
        self.stats.held += 1;
        self.enforce_limits(peer);
        // the new update itself may have been the one with the lowest priority
        if !self.peers.get(&peer).is_some_and(|p| p.by_seq.contains_key(&seq)) {
            return Offered::Evicted;
        }
        if replaced {
            Offered::Replaced
        } else {
            Offered::Held
        }
    }

    /// every update held for `peer`, oldest first, with its sequence number. they stay held until
    /// `ack`. obsolete ones are dropped first, so none is handed out after its ttl.
    pub fn collect(&mut self, peer: ClientId, now_ms: u64) -> Vec<(u64, U)> {
        self.expire(now_ms);
        match self.peers.get(&peer) {
            Some(p) => p.by_seq.iter().map(|(seq, key)| (*seq, p.items[key].update.clone())).collect(),
            None => Vec::new(),
        }
    }

    /// `peer` has every update up to `upto` from a collect of this store (`epoch`) on its disk.
    /// returns how many were removed. sequence numbers only grow, and a replacement gets a new one,
    /// so an update that arrived after the collect is never removed by its ack.
    pub fn ack(&mut self, peer: ClientId, epoch: u64, upto: u64) -> usize {
        if epoch != self.epoch {
            return 0;
        }
        let seqs: Vec<u64> = match self.peers.get(&peer) {
            Some(p) => p.by_seq.range(..=upto).map(|(s, _)| *s).collect(),
            None => return 0,
        };
        for s in &seqs {
            self.remove(peer, *s, None);
        }
        seqs.len()
    }

    /// drop what has become obsolete (ttl ended) or was held too long. returns how many.
    pub fn expire(&mut self, now_ms: u64) -> usize {
        let mut n = 0;
        while let Some(&(expires, seq, peer)) = self.by_expiry.first() {
            if expires > now_ms {
                break;
            }
            self.remove(peer, seq, Some(DropWhy::TtlEnded));
            n += 1;
        }
        if self.cfg.max_age_ms > 0 {
            while let Some(&(held, seq, peer)) = self.by_age.first() {
                if held.saturating_add(self.cfg.max_age_ms) > now_ms {
                    break;
                }
                self.remove(peer, seq, Some(DropWhy::Aged));
                n += 1;
            }
        }
        n
    }

    /// push out updates until every limit holds again: first `peer`'s own limits, then the total.
    fn enforce_limits(&mut self, peer: ClientId) {
        loop {
            let Some(p) = self.peers.get(&peer) else { break };
            if p.items.len() <= self.cfg.max_per_peer && p.bytes <= self.cfg.max_bytes_per_peer {
                break;
            }
            // this peer's lowest priority update, and among those the oldest
            let seq = p.items.values().min_by_key(|it| (it.update.priority(), it.seq)).map(|it| it.seq).expect("a peer over a limit holds something");
            self.remove(peer, seq, Some(DropWhy::Evicted));
        }
        while self.bytes > self.cfg.max_bytes {
            let Some(&(_, seq, victim)) = self.by_priority.first() else { break };
            self.remove(victim, seq, Some(DropWhy::Evicted));
        }
    }

    /// take one update out of every index. `why` is none when it was delivered.
    fn remove(&mut self, peer: ClientId, seq: u64, why: Option<DropWhy>) -> Option<U> {
        let p = self.peers.get_mut(&peer)?;
        let key = p.by_seq.remove(&seq)?;
        let item = p.items.remove(&key).expect("by_seq and items name the same updates");
        p.bytes -= item.size;
        if p.items.is_empty() {
            self.peers.remove(&peer);
        }
        self.bytes -= item.size;
        self.items -= 1;
        self.by_priority.remove(&(item.update.priority(), seq, peer));
        self.by_age.remove(&(item.held_ms, seq, peer));
        self.by_expiry.remove(&(item.update.expires_ms(), seq, peer));
        match why {
            None => self.stats.delivered += 1,
            Some(w) => {
                match w {
                    DropWhy::Superseded => self.stats.superseded += 1,
                    DropWhy::TtlEnded => self.stats.ttl_ended += 1,
                    DropWhy::Aged => self.stats.aged += 1,
                    DropWhy::Evicted => self.stats.evicted += 1,
                }
                if self.record {
                    self.dropped.push(Dropped { peer, key, version: item.update.version(), why: w });
                }
            }
        }
        Some(item.update)
    }
}

/// a small tcp service so a reconnecting peer can collect what a holder kept for it. this is a
/// stand-in: when the peer transport (student 1's `PeerLink`) is merged, these three messages ride
/// on it instead, and the store above does not change.
pub mod net {
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde::de::DeserializeOwned;
    use serde::{Deserialize, Serialize};
    use tokio::net::{TcpListener, TcpStream};

    use super::{Held, Offered, PendingStore, Retention};
    use crate::directory::msg::ClientId;
    use crate::net::{read_frame, write_frame};
    use crate::util::now_ms;

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub enum HoldMsg<U> {
        /// keep this update for `to`, who could not be reached.
        Hold { to: ClientId, update: U },
        /// i am back: what do you hold for me?
        Collect { me: ClientId },
        /// i have everything up to `upto` of that collect on disk.
        Ack { me: ClientId, epoch: u64, upto: u64 },
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub enum HoldReply<U> {
        Offered(Offered),
        Items { epoch: u64, items: Vec<(u64, U)> },
        Acked(u64),
    }

    /// a holder: one pending store behind a listener.
    pub struct HoldServer<U: Held> {
        store: Arc<Mutex<PendingStore<U>>>,
        addr: String,
        cut: Arc<AtomicBool>,
        task: tokio::task::JoinHandle<()>,
    }

    impl<U> HoldServer<U>
    where
        U: Held + Serialize + DeserializeOwned + Send + 'static,
        U::Key: Send,
    {
        pub async fn start(listen: &str, cfg: Retention) -> io::Result<Self> {
            let listener = TcpListener::bind(listen).await?;
            let addr = listener.local_addr()?.to_string();
            let store = Arc::new(Mutex::new(PendingStore::new(cfg, now_ms())));
            let cut = Arc::new(AtomicBool::new(false));
            let (st, c) = (store.clone(), cut.clone());
            let task = tokio::spawn(async move {
                let mut sessions = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            let Ok((stream, _)) = accepted else {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            sessions.spawn(serve(stream, st.clone(), c.clone()));
                        }
                        _ = sessions.join_next(), if !sessions.is_empty() => {}
                    }
                }
            });
            Ok(HoldServer { store, addr, cut, task })
        }

        pub fn addr(&self) -> &str {
            &self.addr
        }

        /// the store itself, to offer updates locally or read its counters.
        pub fn store(&self) -> Arc<Mutex<PendingStore<U>>> {
            self.store.clone()
        }

        /// make the holder unreachable (it closes every request without an answer), or reachable again.
        pub fn set_cut(&self, cut: bool) {
            self.cut.store(cut, Ordering::SeqCst);
        }
    }

    impl<U: Held> Drop for HoldServer<U> {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// answer each request on the connection until the other side closes it.
    async fn serve<U>(mut stream: TcpStream, store: Arc<Mutex<PendingStore<U>>>, cut: Arc<AtomicBool>)
    where
        U: Held + Serialize + DeserializeOwned,
    {
        loop {
            let Ok(bytes) = read_frame(&mut stream).await else { return };
            if cut.load(Ordering::SeqCst) {
                return;
            }
            let Ok(msg) = bincode::deserialize::<HoldMsg<U>>(&bytes) else { return };
            let reply = {
                let mut s = store.lock().unwrap();
                let now = now_ms();
                match msg {
                    HoldMsg::Hold { to, update } => HoldReply::Offered(s.offer(to, update, now)),
                    HoldMsg::Collect { me } => HoldReply::Items { epoch: s.epoch(), items: s.collect(me, now) },
                    HoldMsg::Ack { me, epoch, upto } => HoldReply::Acked(s.ack(me, epoch, upto) as u64),
                }
            };
            let out = bincode::serialize(&reply).expect("a hold reply serializes");
            if write_frame(&mut stream, &out).await.is_err() {
                return;
            }
        }
    }

    /// one request to a holder and its answer, or an error after `timeout_ms`.
    pub async fn hold_call<U>(addr: &str, msg: &HoldMsg<U>, timeout_ms: u64) -> io::Result<HoldReply<U>>
    where
        U: Serialize + DeserializeOwned,
    {
        let bad = |e: bincode::Error| io::Error::new(io::ErrorKind::InvalidData, e);
        let call = async {
            let mut s = TcpStream::connect(addr).await?;
            s.set_nodelay(true)?;
            write_frame(&mut s, &bincode::serialize(msg).map_err(bad)?).await?;
            let bytes = read_frame(&mut s).await?;
            bincode::deserialize(&bytes).map_err(bad)
        };
        match tokio::time::timeout(Duration::from_millis(timeout_ms), call).await {
            Ok(r) => r,
            Err(_) => Err(io::ErrorKind::TimedOut.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::SplitMix64;

    /// a test update: everything the store looks at, set by hand.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct T {
        key: u32,
        version: u64,
        expires: u64,
        size: usize,
        prio: u8,
    }

    impl Held for T {
        type Key = u32;
        fn key(&self) -> u32 {
            self.key
        }
        fn version(&self) -> u64 {
            self.version
        }
        fn expires_ms(&self) -> u64 {
            self.expires
        }
        fn size(&self) -> usize {
            self.size
        }
        fn priority(&self) -> u8 {
            self.prio
        }
    }

    fn t(key: u32, version: u64) -> T {
        T { key, version, expires: 1_000_000, size: 100, prio: 3 }
    }

    fn store(cfg: Retention) -> PendingStore<T> {
        let mut s = PendingStore::new(cfg, 7);
        s.record_drops(true);
        s
    }

    fn roomy() -> Retention {
        Retention { max_per_peer: 1_000, max_bytes_per_peer: 1 << 20, max_bytes: 1 << 24, max_age_ms: 0 }
    }

    /// every kept update is accounted for exactly once.
    fn accounted(s: &PendingStore<T>) -> bool {
        let st = s.stats();
        st.held == st.delivered + st.dropped() + st.items_now
    }

    #[test]
    fn a_newer_version_replaces_the_held_one_and_older_or_equal_ones_are_refused() {
        let mut s = store(roomy());
        assert_eq!(s.offer(1, t(10, 5), 0), Offered::Held);
        assert_eq!(s.offer(1, t(10, 5), 1), Offered::Duplicate);
        assert_eq!(s.offer(1, t(10, 4), 2), Offered::Stale);
        assert_eq!(s.offer(1, t(10, 6), 3), Offered::Replaced);
        assert_eq!(s.get(1, &10).unwrap().version, 6);
        assert_eq!(s.held_for(1), 1);
        // the same key for another peer is a separate update
        assert_eq!(s.offer(2, t(10, 1), 4), Offered::Held);
        let st = s.stats();
        assert_eq!((st.held, st.duplicates, st.stale, st.superseded, st.items_now), (3, 1, 1, 1, 2));
        assert_eq!(s.take_dropped(), vec![Dropped { peer: 1, key: 10, version: 5, why: DropWhy::Superseded }]);
        assert!(accounted(&s));
    }

    #[test]
    fn an_update_whose_ttl_ended_is_refused_and_a_held_one_is_dropped() {
        let mut s = store(roomy());
        assert_eq!(s.offer(1, T { expires: 50, ..t(1, 1) }, 50), Offered::Obsolete);
        assert_eq!(s.offer(1, T { expires: 100, ..t(2, 1) }, 50), Offered::Held);
        assert_eq!(s.offer(1, T { expires: 500, ..t(3, 1) }, 50), Offered::Held);
        // at 100 the first held one has ended: it is not handed out
        let got = s.collect(1, 100);
        assert_eq!(got.iter().map(|(_, u)| u.key).collect::<Vec<_>>(), vec![3]);
        let st = s.stats();
        assert_eq!((st.refused_obsolete, st.ttl_ended), (1, 1));
        assert!(accounted(&s));
    }

    #[test]
    fn updates_held_too_long_are_dropped() {
        let mut s = store(Retention { max_age_ms: 1_000, ..roomy() });
        s.offer(1, t(1, 1), 0);
        s.offer(1, t(2, 1), 600);
        assert_eq!(s.expire(999), 0);
        assert_eq!(s.expire(1_000), 1);
        assert_eq!(s.collect(1, 1_100).len(), 1);
        assert_eq!(s.collect(1, 1_600).len(), 0);
        assert_eq!(s.stats().aged, 2);
        // a replacement starts its own age
        s.offer(2, t(5, 1), 2_000);
        s.offer(2, t(5, 2), 2_900);
        assert_eq!(s.collect(2, 3_500).len(), 1);
        assert!(accounted(&s));
    }

    #[test]
    fn the_per_peer_limits_evict_the_lowest_priority_then_the_oldest() {
        let mut s = store(Retention { max_per_peer: 3, ..roomy() });
        s.offer(1, T { prio: 5, ..t(1, 1) }, 0);
        s.offer(1, T { prio: 1, ..t(2, 1) }, 1);
        s.offer(1, T { prio: 1, ..t(3, 1) }, 2);
        // a fourth: the oldest of the two lowest priority ones goes
        assert_eq!(s.offer(1, T { prio: 4, ..t(4, 1) }, 3), Offered::Held);
        let keys: Vec<u32> = s.collect(1, 4).into_iter().map(|(_, u)| u.key).collect();
        assert_eq!(keys, vec![1, 3, 4]);
        // a new update of the lowest priority is itself the one pushed out
        assert_eq!(s.offer(1, T { prio: 0, ..t(9, 1) }, 5), Offered::Evicted);
        assert_eq!(s.held_for(1), 3);
        // the byte limit works the same way
        let mut b = store(Retention { max_bytes_per_peer: 250, ..roomy() });
        b.offer(1, t(1, 1), 0);
        b.offer(1, t(2, 1), 1);
        assert_eq!(b.offer(1, t(3, 1), 2), Offered::Held);
        assert_eq!(b.collect(1, 3).into_iter().map(|(_, u)| u.key).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(b.offer(1, T { size: 251, ..t(4, 1) }, 4), Offered::TooBig);
        assert!(accounted(&s) && accounted(&b));
    }

    #[test]
    fn the_total_byte_limit_evicts_across_peers() {
        let mut s = store(Retention { max_bytes: 300, ..roomy() });
        s.offer(1, T { prio: 2, ..t(1, 1) }, 0);
        s.offer(2, T { prio: 1, ..t(1, 1) }, 1);
        s.offer(3, T { prio: 2, ..t(1, 1) }, 2);
        // over 300 bytes: peer 2's update has the lowest priority anywhere
        s.offer(4, T { prio: 3, ..t(1, 1) }, 3);
        assert_eq!(s.held_for(2), 0);
        assert_eq!(s.peers(), vec![1, 3, 4]);
        assert!(s.stats().bytes_now <= 300);
        assert!(accounted(&s));
    }

    #[test]
    fn collect_keeps_and_ack_removes_only_what_was_collected() {
        let mut s = store(roomy());
        s.offer(1, t(1, 1), 0);
        s.offer(1, t(2, 1), 0);
        let first = s.collect(1, 1);
        assert_eq!(first.len(), 2);
        // collecting again (a lost answer) gives the same updates
        assert_eq!(s.collect(1, 2), first);
        // after the collect: a new key, and a newer version of one already collected
        s.offer(1, t(3, 1), 3);
        s.offer(1, t(1, 2), 3);
        let upto = first.iter().map(|(seq, _)| *seq).max().unwrap();
        assert_eq!(s.ack(1, s.epoch(), upto), 1, "only key 2 is still the collected version");
        let left: Vec<(u32, u64)> = s.collect(1, 4).into_iter().map(|(_, u)| (u.key, u.version)).collect();
        assert_eq!(left, vec![(3, 1), (1, 2)]);
        assert_eq!(s.stats().delivered, 1);
        assert!(accounted(&s));
    }

    #[test]
    fn an_ack_for_another_epoch_removes_nothing() {
        let mut s = store(roomy());
        s.offer(1, t(1, 1), 0);
        let got = s.collect(1, 0);
        // a holder restarted: a new store, numbered from 1 again
        let mut again = PendingStore::<T>::new(roomy(), 8);
        again.offer(1, t(5, 1), 0);
        assert_eq!(again.ack(1, s.epoch(), got[0].0), 0);
        assert_eq!(again.held_for(1), 1);
        assert_eq!(s.ack(1, s.epoch(), got[0].0), 1);
    }

    /// random offers, collects, acks and time steps under tight limits. after every step: the limits
    /// hold, nothing expired is held, every kept update is accounted for once, the held version of a
    /// key is the newest offered since it was last removed, and collect lists in sequence order.
    #[test]
    fn under_random_operations_the_limits_and_the_accounting_always_hold() {
        for seed in 1..=60u64 {
            let mut rng = SplitMix64::new(seed);
            let cfg = Retention { max_per_peer: 1 + rng.below(8) as usize, max_bytes_per_peer: 200 + rng.below(800) as usize, max_bytes: 500 + rng.below(3_000) as usize, max_age_ms: rng.below(3) * 2_000 };
            let mut s = store(cfg);
            let mut now = 0u64;
            // the version last kept per (peer, key), while the store still holds that key. the
            // store forgets a key once it is gone (delivered or dropped), so the model does too.
            let mut newest: BTreeMap<(ClientId, u32), u64> = BTreeMap::new();
            let mut last_collect: BTreeMap<ClientId, u64> = BTreeMap::new();
            for _ in 0..800 {
                now += rng.below(150);
                let peer = 1 + rng.below(5);
                match rng.below(10) {
                    0..=5 => {
                        let key = rng.below(6) as u32;
                        let version = rng.below(20);
                        let u = T { key, version, expires: now + rng.below(5_000), size: 20 + rng.below(200) as usize, prio: rng.below(4) as u8 };
                        // offer expires first, so look at what is held after that
                        s.expire(now);
                        let held_before = s.get(peer, &key).map(|h| h.version);
                        let r = s.offer(peer, u, now);
                        if r.kept() {
                            assert!(held_before.map_or(true, |h| version > h), "seed {seed}: kept a version not newer than the held one");
                            newest.insert((peer, key), version);
                        }
                    }
                    6 | 7 => {
                        let got = s.collect(peer, now);
                        assert!(got.windows(2).all(|w| w[0].0 < w[1].0), "seed {seed}: collect out of order");
                        assert!(got.iter().all(|(_, u)| u.expires > now), "seed {seed}: handed out an obsolete update");
                        if let Some((seq, _)) = got.last() {
                            last_collect.insert(peer, *seq);
                        }
                    }
                    8 => {
                        if let Some(upto) = last_collect.remove(&peer) {
                            s.ack(peer, s.epoch(), upto);
                        }
                    }
                    _ => {
                        s.expire(now);
                    }
                }
                let st = s.stats();
                assert!(accounted(&s), "seed {seed}: {st:?}");
                assert!(st.bytes_now as usize <= cfg.max_bytes, "seed {seed}: total bytes");
                newest.retain(|(p, k), _| s.get(*p, k).is_some());
                for p in s.peers() {
                    let items = s.collect_view(p);
                    assert!(items.len() <= cfg.max_per_peer, "seed {seed}: per peer count");
                    assert!(items.iter().map(|u| u.size).sum::<usize>() <= cfg.max_bytes_per_peer, "seed {seed}: per peer bytes");
                    for u in items {
                        assert_eq!(Some(&u.version), newest.get(&(p, u.key)), "seed {seed}: the held version is not the last one kept");
                    }
                }
            }
            // the drops recorded match the counters
            let d = s.take_dropped();
            let st = s.stats();
            assert_eq!(d.len() as u64, st.dropped(), "seed {seed}");
        }
    }

    impl PendingStore<T> {
        /// what is held for `peer`, without expiring anything (only for the checks above).
        fn collect_view(&self, peer: ClientId) -> Vec<T> {
            self.peers.get(&peer).map(|p| p.items.values().map(|it| it.update.clone()).collect()).unwrap_or_default()
        }
    }

    /// the tcp stand-in: hold, collect and ack across a real socket; a cut holder answers nothing.
    #[tokio::test]
    async fn a_holder_answers_over_tcp_and_a_cut_one_does_not() {
        use super::net::{hold_call, HoldMsg, HoldReply, HoldServer};
        use crate::peer::offline::{sample_update, PeerUpdate};
        let h: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
        let r = hold_call(h.addr(), &HoldMsg::Hold { to: 9, update: sample_update(1, 3) }, 2_000).await.unwrap();
        assert!(matches!(r, HoldReply::Offered(Offered::Held)));
        let HoldReply::Items { epoch, items } = hold_call(h.addr(), &HoldMsg::<PeerUpdate>::Collect { me: 9 }, 2_000).await.unwrap() else { panic!("not items") };
        assert_eq!(items.len(), 1);
        h.set_cut(true);
        assert!(hold_call(h.addr(), &HoldMsg::<PeerUpdate>::Collect { me: 9 }, 500).await.is_err());
        h.set_cut(false);
        let r = hold_call(h.addr(), &HoldMsg::<PeerUpdate>::Ack { me: 9, epoch, upto: items[0].0 }, 2_000).await.unwrap();
        assert!(matches!(r, HoldReply::Acked(1)));
        assert_eq!(h.store().lock().unwrap().held_for(9), 0);
    }
}
