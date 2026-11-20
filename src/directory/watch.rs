//! A client's view of one subscription (design log D140, D145). The client subscribes on all three
//! servers, so every change arrives up to three times, and the servers may report it at slightly
//! different moments. This core merges the three streams into one view and turns them into events
//! the application can act on: a row came into the view or changed (`Up`), or left it (`Down`).
//!
//! The rules (D145):
//!
//! - **A row is in the view while at least one server holds it.** The view records which servers
//!   hold each row. A server's expiry is that server's opinion only: the row goes when the last server
//!   that held it expires it, lists without it, or is lost (its connection closed, `on_server_lost`).
//!   So the view is the union of the copies of the servers the client is connected to.
//! - **The row shown is the newest seen.** A row's `(incarnation, version)` only goes up (D77). A
//!   change that does not move the row forward is a duplicate: counted, not passed on.
//! - **A leave, or a move out of the filter, is final for that key.** It retires the key and every
//!   older one, for every server, for `forget_ms`: a late copy from a server that has not seen the
//!   leave or the move does not bring the row back. Only a higher key does.
//! - **After the row left the view by expiry,** the same key may come back (the client was cut off
//!   and is heard again, as on the servers), an older one may not.
//!
//! A full list (`Subscribed`) is the "list" of list-then-watch. It is complete for its server: it
//! replaces what that server holds in the view.
//!
//! Like the other cores it does no I/O and takes time as an argument.

use std::collections::{BTreeMap, BTreeSet};

use super::msg::{Change, ClientId, Filter, Key, Row};
use crate::types::NodeId;

/// Why a row left the view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownWhy {
    /// Every server that held it stopped hearing from the client.
    Expired,
    /// The client said it was leaving.
    Left,
    /// The row changed so that it no longer matches the filter (for example, a zone move).
    MovedOut,
    /// The last server that held it listed again without it, or was lost.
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
    /// Received but passed on as no event: copies from the other servers, or late ones.
    pub duplicates: u64,
    pub ups: u64,
    pub downs: u64,
}

/// A row that is not in the view, or a key that may not come back.
struct Gone {
    key: Key,
    /// Left or moved out: `key` and every older key are dead. Otherwise (it left the view by expiry,
    /// or because no server held it any more) `key` itself may come back, an older one may not.
    retired: bool,
    until_ms: u64,
}

pub struct Watch {
    filter: Filter,
    forget_ms: u64,
    view: BTreeMap<ClientId, Row>,
    /// For each row in the view, the servers that hold it, at the key each holds. Never empty.
    held: BTreeMap<ClientId, BTreeMap<NodeId, Key>>,
    gone: BTreeMap<ClientId, Gone>,
    pub stats: WatchStats,
}

impl Watch {
    /// `forget_ms` should be at least the servers' (`DirConfig::forget_ms`, 30 s).
    pub fn new(filter: Filter, forget_ms: u64) -> Self {
        Watch { filter, forget_ms, view: BTreeMap::new(), held: BTreeMap::new(), gone: BTreeMap::new(), stats: WatchStats::default() }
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

    /// The servers that hold row `id` now, as far as this view knows.
    pub fn holders(&self, id: ClientId) -> Vec<NodeId> {
        self.held.get(&id).map_or_else(Vec::new, |h| h.keys().copied().collect())
    }

    /// Rows and keys remembered after they left the view (bounded by `forget_ms`).
    pub fn remembered(&self) -> usize {
        self.gone.len()
    }

    /// A server's full list of matching rows. It replaces what that server holds in the view.
    pub fn on_list(&mut self, server: NodeId, rows: &[Row], now_ms: u64) -> Vec<SubEvent> {
        self.forget(now_ms);
        self.stats.lists += 1;
        let mut out = Vec::new();
        for row in rows {
            self.stats.received += 1;
            let before = out.len();
            self.offer(server, row, now_ms, &mut out);
            if out.len() == before {
                self.stats.duplicates += 1;
            }
        }
        let listed: BTreeSet<ClientId> = rows.iter().map(|r| r.id).collect();
        let dropped: Vec<ClientId> = self.held.iter().filter(|(id, h)| h.contains_key(&server) && !listed.contains(id)).map(|(id, _)| *id).collect();
        for id in dropped {
            self.let_go(server, id, DownWhy::Gone, now_ms, &mut out);
        }
        out
    }

    /// A server's changes, oldest first.
    pub fn on_changes(&mut self, server: NodeId, changes: &[Change], now_ms: u64) -> Vec<SubEvent> {
        self.forget(now_ms);
        let mut out = Vec::new();
        for change in changes {
            self.stats.received += 1;
            let before = out.len();
            match change {
                Change::Added(row) | Change::Changed { new: row, .. } => self.offer(server, row, now_ms, &mut out),
                Change::Expired(row) => self.let_go(server, row.id, DownWhy::Expired, now_ms, &mut out),
                Change::Left(row) => self.retire(row.id, row.key(), DownWhy::Left, now_ms, &mut out),
            }
            if out.len() == before {
                self.stats.duplicates += 1;
            }
        }
        out
    }

    /// The connection to `server` closed: what only it held leaves the view. When it is back, the
    /// client subscribes again and its list fills its part in.
    pub fn on_server_lost(&mut self, server: NodeId, now_ms: u64) -> Vec<SubEvent> {
        self.forget(now_ms);
        let mut out = Vec::new();
        let ids: Vec<ClientId> = self.held.iter().filter(|(_, h)| h.contains_key(&server)).map(|(id, _)| *id).collect();
        for id in ids {
            self.let_go(server, id, DownWhy::Gone, now_ms, &mut out);
        }
        out
    }

    /// A row as `server` holds it now, from a change or a list.
    fn offer(&mut self, server: NodeId, row: &Row, now_ms: u64, out: &mut Vec<SubEvent>) {
        let key = row.key();
        if !self.filter.matches(row) {
            // This version no longer matches: it and every older one are out of this view.
            self.retire(row.id, key, DownWhy::MovedOut, now_ms, out);
            return;
        }
        if let Some(g) = self.gone.get(&row.id) {
            if key < g.key || (g.retired && key == g.key) {
                return;
            }
        }
        if let Some(have) = self.view.get_mut(&row.id) {
            let held = self.held.get_mut(&row.id).expect("a row in the view has a holder");
            let k = held.entry(server).or_insert(key);
            *k = (*k).max(key);
            if key > have.key() {
                *have = row.clone();
                self.stats.ups += 1;
                out.push(SubEvent::Up(row.clone()));
            }
            return;
        }
        self.gone.remove(&row.id);
        self.view.insert(row.id, row.clone());
        self.held.insert(row.id, BTreeMap::from([(server, key)]));
        self.stats.ups += 1;
        out.push(SubEvent::Up(row.clone()));
    }

    /// `key` and every older key of row `id` are dead, for every server: the client left, or the row
    /// moved out of the filter. Remembered even when the view does not hold the row.
    fn retire(&mut self, id: ClientId, key: Key, why: DownWhy, now_ms: u64, out: &mut Vec<SubEvent>) {
        let until_ms = now_ms + self.forget_ms;
        match self.gone.get_mut(&id) {
            Some(g) if g.key > key || (g.key == key && g.retired) => {}
            Some(g) => *g = Gone { key, retired: true, until_ms },
            None => {
                self.gone.insert(id, Gone { key, retired: true, until_ms });
            }
        }
        let Some(held) = self.held.get_mut(&id) else { return };
        held.retain(|_, k| *k > key);
        if held.is_empty() {
            self.held.remove(&id);
            let row = self.view.remove(&id).expect("held rows are in the view");
            self.stats.downs += 1;
            out.push(SubEvent::Down { id, key: row.key().max(key), why });
        }
    }

    /// `server` no longer holds row `id` (it expired it, listed without it, or was lost). The row
    /// leaves the view if no other server holds it.
    fn let_go(&mut self, server: NodeId, id: ClientId, why: DownWhy, now_ms: u64, out: &mut Vec<SubEvent>) {
        let Some(held) = self.held.get_mut(&id) else { return };
        if held.remove(&server).is_none() || !held.is_empty() {
            return;
        }
        self.held.remove(&id);
        let row = self.view.remove(&id).expect("held rows are in the view");
        let key = row.key();
        // The same key may come back (the client is heard again), an older one may not.
        self.gone.insert(id, Gone { key, retired: false, until_ms: now_ms + self.forget_ms });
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
        // Each server expires it on its own clock; it leaves the view with the last one (D145).
        assert!(w.on_changes(1, &[Change::Expired(r.clone())], 6_000).is_empty());
        assert!(w.on_changes(2, &[Change::Expired(r.clone())], 6_010).is_empty());
        assert_eq!(w.on_changes(3, &[Change::Expired(r.clone())], 6_020), vec![down.clone()]);
        assert!(w.is_empty());
        assert!(w.on_changes(3, &[Change::Expired(r.clone())], 6_030).is_empty(), "a repeated expiry");
        // An older version (from a server that is behind) does not come back.
        assert!(w.on_list(2, &[row(7, 1, 4, 3)], 7_000).is_empty());
        // The client is heard again with the same key (it was cut off): a server adds it, and so does the view.
        assert_eq!(w.on_changes(3, &[Change::Added(r.clone())], 9_000), vec![SubEvent::Up(r.clone())]);
        assert!(w.on_changes(1, &[Change::Added(r.clone())], 9_010).is_empty(), "another server's copy");
        assert_eq!(w.holders(7), vec![1, 3]);
        assert!(w.on_changes(1, &[Change::Expired(r.clone())], 15_000).is_empty());
        assert_eq!(w.on_changes(3, &[Change::Expired(r)], 15_200), vec![down]);
    }

    /// Review of 2026-11-17, problem 5: a row that only one server held leaves the view when the
    /// connection to that server closes. The server's next list, once it is back, puts it back.
    #[test]
    fn a_row_only_a_lost_server_held_leaves_the_view() {
        let mut w = Watch::new(zone(3), 30_000);
        let (a, b) = (row(7, 1, 5, 3), row(8, 1, 1, 3));
        w.on_list(1, &[a.clone(), b.clone()], 0);
        w.on_list(2, &[b.clone()], 0);
        w.on_list(3, &[], 0);
        assert_eq!(w.on_server_lost(1, 100), vec![SubEvent::Down { id: 7, key: (1, 5), why: DownWhy::Gone }]);
        assert_eq!(w.rows().map(|r| r.id).collect::<Vec<_>>(), vec![8], "row 8 is still held by server 2");
        assert_eq!(w.on_list(1, &[a.clone(), b], 500), vec![SubEvent::Up(a)]);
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
    fn a_list_replaces_what_its_server_holds_in_the_view() {
        let mut w = Watch::new(zone(3), 30_000);
        w.on_list(1, &[row(1, 1, 1, 3), row(2, 1, 1, 3)], 0);
        // Server 2's first list lacks row 2 (the update has not reached it yet): server 1 still holds it.
        assert!(w.on_list(2, &[row(1, 1, 1, 3)], 1).is_empty());
        assert_eq!(w.len(), 2);
        // Server 1 lists again after a silence, and row 2 is no longer there: nobody holds it now.
        assert_eq!(w.on_list(1, &[row(1, 1, 1, 3)], 5_000), vec![SubEvent::Down { id: 2, key: (1, 1), why: DownWhy::Gone }]);
        // Server 3 holds it: its list brings it back (if it is really gone, server 3 expires it soon).
        assert_eq!(ups(&w.on_list(3, &[row(1, 1, 1, 3), row(2, 1, 1, 3)], 5_001)), 1);
        assert!(w.on_changes(3, &[Change::Added(row(2, 1, 1, 3))], 5_002).is_empty());
        assert_eq!((w.holders(1), w.holders(2)), (vec![1, 2, 3], vec![3]));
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

    /// Review of 2026-11-17, problem 4: one server expires the row, another reports the leave, and a
    /// heartbeat sent before the leave reaches the first server late, which adds the row again. A
    /// client that left must not come back into the view.
    #[test]
    fn a_leave_is_final_even_after_another_servers_expiry() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 5, 3);
        for s in 1..=3 {
            w.on_list(s, &[r.clone()], 0);
        }
        w.on_changes(1, &[Change::Expired(r.clone())], 6_000);
        w.on_changes(2, &[Change::Left(r.clone())], 6_010);
        let ev = w.on_changes(1, &[Change::Added(r.clone())], 6_020);
        assert!(!ev.iter().any(|e| matches!(e, SubEvent::Up(_))), "a departed client came back: {ev:?}");
        assert!(w.is_empty());
    }

    /// Review problem 6: one server's expiry must not hide a row that the other two still hold. The
    /// row goes when the last server that held it lets it go.
    #[test]
    fn one_servers_expiry_does_not_hide_a_row_the_others_hold() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 5, 3);
        for s in 1..=3 {
            w.on_list(s, &[r.clone()], 0);
        }
        assert!(w.on_changes(1, &[Change::Expired(r.clone())], 6_000).is_empty(), "servers 2 and 3 still hold it");
        assert_eq!(w.len(), 1);
        assert!(w.on_changes(2, &[Change::Expired(r.clone())], 6_100).is_empty());
        assert_eq!(w.on_changes(3, &[Change::Expired(r)], 6_200), vec![SubEvent::Down { id: 7, key: (1, 5), why: DownWhy::Expired }]);
    }

    /// Review problem 7: after a newer version moved out of the filter, an older version (from a
    /// server that has not seen the move yet) must not come back.
    #[test]
    fn an_older_version_does_not_come_back_after_a_newer_one_moved_out() {
        let mut w = Watch::new(zone(3), 30_000);
        let r5 = row(7, 1, 5, 3);
        for s in 1..=3 {
            w.on_list(s, &[r5.clone()], 0);
        }
        w.on_changes(1, &[Change::Expired(r5.clone())], 6_000);
        w.on_changes(2, &[Change::Changed { old: r5.clone(), new: row(7, 1, 6, 4) }], 6_010);
        // Server 3 has not seen the move and lists again (after a silence) with version 5.
        let ev = w.on_list(3, &[r5], 6_020);
        assert!(!ev.iter().any(|e| matches!(e, SubEvent::Up(r) if r.version == 5)), "{ev:?}");
        assert!(w.is_empty(), "the row moved out of zone 3");
    }

    /// The view remembers a row it never got: a leave for it still stops a late copy from another
    /// server (an untested rule in the review of 2026-11-17).
    #[test]
    fn a_leave_for_a_row_the_view_never_got_stops_a_late_copy() {
        let mut w = Watch::new(zone(3), 30_000);
        let r = row(7, 1, 5, 3);
        w.on_list(1, &[], 0);
        // The row's `Added` was lost on this stream; server 1 reports the leave.
        assert!(w.on_changes(1, &[Change::Left(r.clone())], 10).is_empty());
        // Server 2's list, made before the leave reached it, still has the row.
        assert!(w.on_list(2, &[r], 20).is_empty());
        assert!(w.is_empty());
    }

    /// Random interleavings of three servers' streams (D145): joins, changes, zone moves, restarts,
    /// leaves, expiries, lost changes repaired by a list, and servers whose connection is lost and who
    /// list again after the client subscribes anew. Throughout, a row's key never goes down and every
    /// row in the view has a holder. At the end, once every server has heard every client's last word
    /// and its changes are delivered, the view equals the rows the servers hold.
    #[test]
    fn the_view_matches_the_servers_after_any_interleaving() {
        use crate::directory::msg::Update;
        use crate::directory::{DirConfig, Directory};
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
            let mut subs: Vec<_> = servers.iter_mut().map(|d| d.subscribe(f)).collect();
            let mut w = Watch::new(f, 3_000);
            for (s, d) in servers.iter().enumerate() {
                w.on_list(s as NodeId + 1, &d.matching(&f), 0);
            }
            let mut rows: Vec<Row> = (0..6).map(|i| row(i, 1, 1, (i % 2) as u16)).collect();
            let mut left = [false; 6];
            // The client lost its connection to this server and subscribed again: a list comes next.
            let mut relist = [false; 3];
            let last_word = |r: &Row, left: bool| if left { Update::Leave { id: r.id, incarnation: r.incarnation, version: r.version } } else { Update::Publish(r.clone()) };
            let mut seen_key: BTreeMap<ClientId, Key> = BTreeMap::new();
            let mut now = 0;
            for _ in 0..200 {
                now += 1 + next() % 40;
                let i = (next() % 6) as usize;
                match next() % 6 {
                    0 if left[i] => {
                        rows[i].incarnation += 1;
                        rows[i].version = 1;
                        left[i] = false;
                    }
                    0 => {
                        rows[i].version += 1;
                        rows[i].zone = (next() % 2) as u16;
                    }
                    1 => {
                        rows[i].incarnation += 1;
                        rows[i].version = 1;
                        left[i] = false;
                    }
                    2 if !left[i] => {
                        // A leave carries a key above the row's last one.
                        rows[i].version += 1;
                        left[i] = true;
                    }
                    _ => {}
                }
                let update = last_word(&rows[i], left[i]);
                for d in servers.iter_mut() {
                    if next() % 5 != 0 {
                        d.apply(&update, now);
                    }
                    d.expire(now);
                }
                if next() % 40 == 0 {
                    let s = (next() % 3) as usize;
                    w.on_server_lost(s as NodeId + 1, now);
                    servers[s].unsubscribe(subs[s]);
                    subs[s] = servers[s].subscribe(f);
                    relist[s] = true;
                }
                // Deliver some servers' queued changes, in a random order; a server whose changes are
                // dropped resynchronises with a list.
                for _ in 0..2 {
                    let s = (next() % 3) as usize;
                    let (changes, _) = servers[s].take(subs[s]);
                    if relist[s] || next() % 8 == 0 {
                        w.on_list(s as NodeId + 1, &servers[s].matching(&f), now);
                        relist[s] = false;
                    } else {
                        w.on_changes(s as NodeId + 1, &changes, now);
                    }
                }
                for r in w.rows() {
                    let k = seen_key.entry(r.id).or_insert(r.key());
                    assert!(r.key() >= *k, "seed {seed}: a key went down");
                    *k = r.key();
                    assert!(!w.holders(r.id).is_empty(), "seed {seed}: a row in the view with no holder");
                }
            }
            // Every client's last word (its row, or its leave) reaches every server, then each server's
            // changes are delivered in full.
            now += 1;
            for d in servers.iter_mut() {
                for (i, r) in rows.iter().enumerate() {
                    d.apply(&last_word(r, left[i]), now);
                }
            }
            for (s, d) in servers.iter_mut().enumerate() {
                let (changes, _) = d.take(subs[s]);
                if relist[s] {
                    w.on_list(s as NodeId + 1, &d.matching(&f), now);
                } else {
                    w.on_changes(s as NodeId + 1, &changes, now);
                }
            }
            let want: Vec<&Row> = rows.iter().enumerate().filter(|(i, r)| !left[*i] && f.matches(r)).map(|(_, r)| r).collect();
            let got: Vec<&Row> = w.rows().collect();
            assert_eq!(got, want, "seed {seed}");
            assert!(w.remembered() <= rows.len());
        }
    }
}
