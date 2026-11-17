//! A client's view of one subscription (design log D140). The client subscribes on all three
//! servers, so every change arrives up to three times, and the servers may report it at slightly
//! different moments. This core merges the three streams into one view and turns them into events
//! the application can act on: a row came into the view or changed (`Up`), or left it (`Down`).
//!
//! The rule is the servers' own rule (D77): a row's `(incarnation, version)` only goes up. A change
//! that does not move a row forward is a duplicate and is counted, not passed on. A row that left the
//! view is remembered for a while (`forget_ms`), so that a late copy from a slower server does not
//! bring it back:
//!
//! - after `Left` or a move out of the filter, only a higher key brings it back;
//! - after `Expired`, the same key brings it back too, as on the servers: the client was cut off and
//!   is heard again. A server that has not yet expired the row can also bring it back this way, with
//!   its list; it then sends its own `Expired` within the servers' expiry skew, and the row goes
//!   again. That brief flap is the price of the alternative's failure, found by the randomized test
//!   below: if a list could not bring a row back, a row whose fresh `Added` was replaced by a list
//!   (after an overflow or a silence) would stay out of the view for good, though every server holds it.
//!
//! A full list (`Subscribed`) is the "list" of list-then-watch. A server's first list only adds rows.
//! A later one from the same server is a resynchronisation (its queue overflowed, or it was silent):
//! it is complete for that server, so a row the view holds and the list does not is gone.
//!
//! Like the other cores it does no I/O and takes time as an argument.

use std::collections::{BTreeMap, BTreeSet};

use super::msg::{Change, ClientId, Filter, Key, Row};
use crate::types::NodeId;

/// Why a row left the view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownWhy {
    /// A server stopped hearing from the client.
    Expired,
    /// The client said it was leaving.
    Left,
    /// The row changed so that it no longer matches the filter (for example, a zone move).
    MovedOut,
    /// A server's resynchronisation list did not have it.
    Gone,
}

/// What the application is told.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubEvent {
    /// A row came into the view, or a newer version of a row in it arrived.
    Up(Row),
    Down { id: ClientId, key: Key, why: DownWhy },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WatchStats {
    /// Full lists received.
    pub lists: u64,
    /// Rows and changes received (a list counts each of its rows).
    pub received: u64,
    /// Received but not newer than what the view held: copies from the other servers, or late ones.
    pub duplicates: u64,
    pub ups: u64,
    pub downs: u64,
}

struct Gone {
    key: Key,
    /// After an expiry: a server's `Added` with this same key brings the row back.
    same_key_back: bool,
    until_ms: u64,
}

pub struct Watch {
    filter: Filter,
    forget_ms: u64,
    view: BTreeMap<ClientId, Row>,
    gone: BTreeMap<ClientId, Gone>,
    /// Servers that have sent a full list.
    listed: BTreeSet<NodeId>,
    pub stats: WatchStats,
}

impl Watch {
    /// `forget_ms` should be at least the servers' (`DirConfig::forget_ms`, 30 s).
    pub fn new(filter: Filter, forget_ms: u64) -> Self {
        Watch { filter, forget_ms, view: BTreeMap::new(), gone: BTreeMap::new(), listed: BTreeSet::new(), stats: WatchStats::default() }
    }

    pub fn filter(&self) -> Filter {
        self.filter
    }

    pub fn rows(&self) -> impl Iterator<Item = &Row> {
        self.view.values()
    }

    pub fn get(&self, id: ClientId) -> Option<&Row> {
        self.view.get(&id)
    }

    pub fn len(&self) -> usize {
        self.view.len()
    }

    pub fn is_empty(&self) -> bool {
        self.view.is_empty()
    }

    /// A server's full list of matching rows.
    pub fn on_list(&mut self, server: NodeId, rows: &[Row], now_ms: u64) -> Vec<SubEvent> {
        self.forget(now_ms);
        self.stats.lists += 1;
        let resync = !self.listed.insert(server);
        let mut out = Vec::new();
        for row in rows {
            self.stats.received += 1;
            self.offer(row, now_ms, &mut out);
        }
        if resync {
            let have: BTreeSet<ClientId> = rows.iter().map(|r| r.id).collect();
            let missing: Vec<ClientId> = self.view.keys().filter(|id| !have.contains(id)).copied().collect();
            for id in missing {
                let row = self.view.remove(&id).expect("listed from the view");
                self.down(row.id, row.key(), true, DownWhy::Gone, now_ms, &mut out);
            }
        }
        out
    }

    /// A server's changes, oldest first.
    pub fn on_changes(&mut self, _server: NodeId, changes: &[Change], now_ms: u64) -> Vec<SubEvent> {
        self.forget(now_ms);
        let mut out = Vec::new();
        for change in changes {
            self.stats.received += 1;
            match change {
                Change::Added(row) | Change::Changed { new: row, .. } => self.offer(row, now_ms, &mut out),
                Change::Expired(row) => self.gone_from_server(row, true, DownWhy::Expired, now_ms, &mut out),
                Change::Left(row) => self.gone_from_server(row, false, DownWhy::Left, now_ms, &mut out),
            }
        }
        out
    }

    /// A row as a server holds it now, from a change or a list.
    fn offer(&mut self, row: &Row, now_ms: u64, out: &mut Vec<SubEvent>) {
        let key = row.key();
        if !self.filter.matches(row) {
            // Newer than the row in the view: it has moved out of what this subscription wants.
            if self.view.get(&row.id).is_some_and(|have| have.key() < key) {
                self.view.remove(&row.id);
                self.down(row.id, key, false, DownWhy::MovedOut, now_ms, out);
            } else {
                self.stats.duplicates += 1;
            }
            return;
        }
        if let Some(have) = self.view.get_mut(&row.id) {
            if key > have.key() {
                *have = row.clone();
                self.stats.ups += 1;
                out.push(SubEvent::Up(row.clone()));
            } else {
                self.stats.duplicates += 1;
            }
            return;
        }
        if let Some(g) = self.gone.get(&row.id) {
            let back = key > g.key || (g.same_key_back && key == g.key);
            if !back {
                self.stats.duplicates += 1;
                return;
            }
            self.gone.remove(&row.id);
        }
        self.view.insert(row.id, row.clone());
        self.stats.ups += 1;
        out.push(SubEvent::Up(row.clone()));
    }

    /// A server deleted a row (expiry or leave). The first server to report it takes it out of the
    /// view; the others' reports are duplicates.
    fn gone_from_server(&mut self, row: &Row, same_key_back: bool, why: DownWhy, now_ms: u64, out: &mut Vec<SubEvent>) {
        let key = row.key();
        match self.view.get(&row.id) {
            // The view already holds a newer version: this report is about an older one.
            Some(have) if have.key() > key => self.stats.duplicates += 1,
            Some(_) => {
                self.view.remove(&row.id);
                self.down(row.id, key, same_key_back, why, now_ms, out);
            }
            None => {
                // Not in the view (already gone, or never matched): remember the newest key, so a late
                // list does not bring it back.
                self.stats.duplicates += 1;
                let newer = self.gone.get(&row.id).map_or(true, |g| key > g.key);
                if newer {
                    self.gone.insert(row.id, Gone { key, same_key_back, until_ms: now_ms + self.forget_ms });
                }
            }
        }
    }

    fn down(&mut self, id: ClientId, key: Key, same_key_back: bool, why: DownWhy, now_ms: u64, out: &mut Vec<SubEvent>) {
        self.gone.insert(id, Gone { key, same_key_back, until_ms: now_ms + self.forget_ms });
        self.stats.downs += 1;
        out.push(SubEvent::Down { id, key, why });
    }

    fn forget(&mut self, now_ms: u64) {
        self.gone.retain(|_, g| g.until_ms > now_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::{Caps, Role};

    fn row(id: ClientId, inc: u64, ver: u64, zone: u16) -> Row {
        Row { id, incarnation: inc, version: ver, role: Role::User, zone, caps: Caps::NONE, addr: format!("10.0.0.{id}:7000"), resources: vec![], subscribed: vec![] }
    }

    fn zone(z: u16) -> Filter {
        Filter { zone: Some(z), ..Filter::default() }
    }

    fn ups(ev: &[SubEvent]) -> usize {
        ev.iter().filter(|e| matches!(e, SubEvent::Up(_))).count()
    }

    #[test]
    fn the_same_change_from_three_servers_is_one_event() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 1, 3);
        let mut events = Vec::new();
        for s in 1..=3 {
            events.extend(w.on_changes(s, &[Change::Added(r.clone())], 10));
        }
        assert_eq!(events, vec![SubEvent::Up(r)]);
        assert_eq!(w.stats.duplicates, 2);
    }

    #[test]
    fn three_lists_give_each_row_once() {
        let mut w = Watch::new(zone(3), 30_000);
        let rows = vec![row(1, 1, 1, 3), row(2, 1, 4, 3)];
        let n: usize = (1..=3).map(|s| ups(&w.on_list(s, &rows, 10))).sum();
        assert_eq!(n, 2);
        assert_eq!(w.len(), 2);
    }

    #[test]
    fn a_newer_version_is_up_and_an_older_one_is_a_duplicate() {
        let mut w = Watch::new(zone(3), 30_000);
        w.on_list(1, &[row(7, 1, 5, 3)], 0);
        assert_eq!(ups(&w.on_changes(2, &[Change::Changed { old: row(7, 1, 5, 3), new: row(7, 1, 6, 3) }], 1)), 1);
        // A server that is behind reports version 5 late.
        assert!(w.on_changes(3, &[Change::Added(row(7, 1, 5, 3))], 2).is_empty());
        assert_eq!(w.get(7).unwrap().version, 6);
    }

    #[test]
    fn a_zone_move_is_down_for_the_old_zone_and_up_for_the_new_one() {
        let mut old_zone = Watch::new(zone(3), 30_000);
        let mut new_zone = Watch::new(zone(4), 30_000);
        old_zone.on_list(1, &[row(7, 1, 5, 3)], 0);
        new_zone.on_list(1, &[], 0);
        let moved = Change::Changed { old: row(7, 1, 5, 3), new: row(7, 1, 6, 4) };
        assert_eq!(old_zone.on_changes(1, &[moved.clone()], 1), vec![SubEvent::Down { id: 7, key: (1, 6), why: DownWhy::MovedOut }]);
        assert_eq!(new_zone.on_changes(1, &[moved.clone()], 1), vec![SubEvent::Up(row(7, 1, 6, 4))]);
        // The same move from the other servers changes nothing; the old version cannot come back.
        assert!(old_zone.on_changes(2, &[moved], 2).is_empty());
        assert!(old_zone.on_changes(3, &[Change::Added(row(7, 1, 5, 3))], 3).is_empty());
        assert!(old_zone.is_empty());
    }

    #[test]
    fn an_expiry_is_down_once_and_the_same_key_brings_the_row_back() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 5, 3);
        for s in 1..=3 {
            w.on_list(s, &[r.clone()], 0);
        }
        let down = SubEvent::Down { id: 7, key: (1, 5), why: DownWhy::Expired };
        assert_eq!(w.on_changes(1, &[Change::Expired(r.clone())], 6_000), vec![down.clone()]);
        assert!(w.on_changes(2, &[Change::Expired(r.clone())], 6_010).is_empty(), "the same expiry from another server");
        assert!(w.is_empty());
        // The client is heard again with the same key (it was cut off): a server adds it, and so does the view.
        assert_eq!(w.on_changes(3, &[Change::Added(r.clone())], 9_000), vec![SubEvent::Up(r.clone())]);
        // A server that is slower to expire it lists it again: a flap, ended by that server's own expiry.
        w.on_changes(1, &[Change::Expired(r.clone())], 15_000);
        assert_eq!(w.on_list(3, &[r.clone()], 15_010), vec![SubEvent::Up(r.clone())]);
        assert_eq!(w.on_changes(3, &[Change::Expired(r)], 15_200), vec![down]);
    }

    #[test]
    fn after_a_leave_only_a_higher_key_brings_the_row_back() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 5, 3);
        w.on_list(1, &[r.clone()], 0);
        assert_eq!(w.on_changes(1, &[Change::Left(r.clone())], 10), vec![SubEvent::Down { id: 7, key: (1, 5), why: DownWhy::Left }]);
        assert!(w.on_changes(2, &[Change::Added(r.clone())], 20).is_empty(), "a heartbeat sent before the leave");
        let restarted = row(7, 2, 1, 3);
        assert_eq!(w.on_changes(2, &[Change::Added(restarted.clone())], 30), vec![SubEvent::Up(restarted)]);
    }

    #[test]
    fn a_report_about_an_older_version_does_not_remove_a_newer_one() {
        let mut w = Watch::new(zone(3), 30_000);
        w.on_list(1, &[row(7, 2, 1, 3)], 0);
        // Server 2 expires the client's previous run.
        assert!(w.on_changes(2, &[Change::Expired(row(7, 1, 9, 3))], 10).is_empty());
        assert_eq!(w.len(), 1);
    }

    #[test]
    fn a_first_list_only_adds_and_a_resynchronisation_removes_what_it_lacks() {
        let mut w = Watch::new(zone(3), 30_000);
        w.on_list(1, &[row(1, 1, 1, 3), row(2, 1, 1, 3)], 0);
        // Server 2's first list lacks row 2 (the update has not reached it yet): nothing is removed.
        assert!(w.on_list(2, &[row(1, 1, 1, 3)], 1).is_empty());
        assert_eq!(w.len(), 2);
        // Server 1 resynchronises after a silence, and row 2 is no longer there.
        assert_eq!(w.on_list(1, &[row(1, 1, 1, 3)], 5_000), vec![SubEvent::Down { id: 2, key: (1, 1), why: DownWhy::Gone }]);
        // Server 3 still holds it: its list brings it back (if it is really gone, server 3 expires it soon).
        assert_eq!(ups(&w.on_list(3, &[row(1, 1, 1, 3), row(2, 1, 1, 3)], 5_001)), 1);
        assert!(w.on_changes(3, &[Change::Added(row(2, 1, 1, 3))], 5_002).is_empty());
    }

    #[test]
    fn a_remembered_row_is_forgotten_after_forget_ms() {
        let mut w = Watch::new(zone(3), 1_000);
        let r = row(7, 1, 5, 3);
        w.on_list(1, &[r.clone()], 0);
        w.on_changes(1, &[Change::Left(r.clone())], 10);
        assert!(w.on_list(2, &[r.clone()], 500).is_empty());
        // Past forget_ms the view takes the row again; the servers forget at the same pace (D77).
        assert_eq!(ups(&w.on_list(3, &[r], 1_100)), 1);
    }

    #[test]
    fn a_listening_filter_follows_the_subscribed_zones() {
        let f = Filter { listening: Some(5), ..Filter::default() };
        let mut w = Watch::new(f, 30_000);
        let mut r = row(7, 1, 1, 0);
        r.subscribed = vec![5, 9];
        assert_eq!(ups(&w.on_changes(1, &[Change::Added(r.clone())], 0)), 1);
        let mut unsub = r.clone();
        unsub.version = 2;
        unsub.subscribed = vec![9];
        assert_eq!(w.on_changes(1, &[Change::Changed { old: r, new: unsub }], 1), vec![SubEvent::Down { id: 7, key: (1, 2), why: DownWhy::MovedOut }]);
    }

    /// Random interleavings of three servers' streams, with losses repaired by resynchronisation: at
    /// the end the view always equals the rows the servers hold, and no row's key ever goes down.
    #[test]
    fn the_view_matches_the_servers_after_any_interleaving() {
        use crate::directory::{DirConfig, Directory};
        use crate::directory::msg::Update;
        for seed in 0..1_000u64 {
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };
            let f = zone(1);
            let cfg = DirConfig { heartbeat_ms: 100, expiry_ms: 300, forget_ms: 3_000 };
            let mut servers: Vec<Directory> = (0..3).map(|_| Directory::new(cfg.clone(), 0)).collect();
            let subs: Vec<_> = servers.iter_mut().map(|d| d.subscribe(f)).collect();
            let mut w = Watch::new(f, 3_000);
            for (s, d) in servers.iter().enumerate() {
                w.on_list(s as NodeId + 1, &d.matching(&f), 0);
            }
            let mut rows: Vec<Row> = (0..6).map(|i| row(i, 1, 1, (i % 2) as u16)).collect();
            let mut seen_key: BTreeMap<ClientId, Key> = BTreeMap::new();
            let mut now = 0;
            for _ in 0..200 {
                now += 1 + next() % 40;
                let i = (next() % 6) as usize;
                match next() % 4 {
                    0 => {
                        rows[i].version += 1;
                        rows[i].zone = (next() % 2) as u16;
                    }
                    1 => {
                        rows[i].incarnation += 1;
                        rows[i].version = 1;
                    }
                    _ => {}
                }
                for d in servers.iter_mut() {
                    if next() % 5 != 0 {
                        d.apply(&Update::Publish(rows[i].clone()), now);
                    }
                    d.expire(now);
                }
                // Deliver some servers' queued changes, in a random order; a server whose changes are
                // dropped resynchronises with a list.
                for _ in 0..2 {
                    let s = (next() % 3) as usize;
                    let (changes, _) = servers[s].take(subs[s]);
                    if next() % 8 == 0 {
                        w.on_list(s as NodeId + 1, &servers[s].matching(&f), now);
                    } else {
                        w.on_changes(s as NodeId + 1, &changes, now);
                    }
                }
                for r in w.rows() {
                    let k = seen_key.entry(r.id).or_insert(r.key());
                    assert!(r.key() >= *k, "seed {seed}: a key went down");
                    *k = r.key();
                }
            }
            // Every client publishes to every server once more (a heartbeat round), then each server's
            // changes are delivered in full.
            now += 1;
            for d in servers.iter_mut() {
                for r in &rows {
                    d.apply(&Update::Publish(r.clone()), now);
                }
            }
            for (s, d) in servers.iter_mut().enumerate() {
                let (changes, _) = d.take(subs[s]);
                w.on_changes(s as NodeId + 1, &changes, now);
            }
            let want: Vec<&Row> = rows.iter().filter(|r| f.matches(r)).collect();
            let got: Vec<&Row> = w.rows().collect();
            assert_eq!(got, want, "seed {seed}");
        }
    }
}
