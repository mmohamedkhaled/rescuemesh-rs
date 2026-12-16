//! After a lost contest: another item for the loser (design log D176).
//!
//! A peer that lost a contest after acting must undo its action (`Effect::Undo`) and withdraw. Its need is
//! still there: the responder it sent has no pump. Sending the responder home and asking again later
//! wastes the trip, so the application may ask for a replacement instead, while the responder holds its
//! position:
//!
//! 1. the item lost is given up first (`LiveReconciler::undone`, which sends `Withdraw`): looking for a
//!    replacement never keeps the loser counting on the item its holder won;
//! 2. the directory is asked for free items of the same kind, nearest to the incident first, by travel
//!    cost on the campus map (`planner::World`). The item lost is a candidate like any other: its owner
//!    shows it taken while its holder or the contest counts on it, and free again once its holder gives
//!    it back;
//! 3. each candidate is claimed with `claim_or_offline`: an ordinary claim if its owner answers, so a
//!    grant is certain before the responder moves; an offline claim, under the same rules as any other,
//!    if the owner cannot be reached;
//! 4. if none is granted, the search waits and tries again, 1 s, 2 s, 4 s and so on up to a limit, so
//!    that peers that find nothing free do not flood the servers and the owners while they wait, and stops
//!    as soon as the application says the item is no longer needed (the incident is closed, or was
//!    handled without it).
//!
//! The owner's rule (`directory::claim`) and the Reconciling state are unchanged: a replacement is an
//! ordinary claim, and one made offline that ends in another contest is shown and settled like the first.
//! [`candidates`] and [`Backoff`] are plain functions of their inputs; [`replace_lost`] does the I/O.

use std::io;
use std::time::Duration;

use crate::client::Client;
use crate::directory::claim::RoundConfig;
use crate::directory::msg::{Key, Query, ResourceRef, Row};
use crate::directory::net::DirectClaim;
use crate::peer::offline::{LogStore, OfflineClient};
use crate::peer::reconcile::{claim_or_offline, Claimed};
use crate::planner::World;
use crate::types::{RequestId, ResourceKind, ZoneId};

/// A free item that could replace the one lost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub item: ResourceRef,
    /// Where its owner takes claims.
    pub addr: String,
    /// The owner's row key that showed it free: what an offline claim on it carries.
    pub seen: Key,
    pub zone: ZoneId,
    /// Travel cost from the incident's zone; `u32::MAX` if unknown.
    pub cost: u32,
}

/// The free items of `kind` in `rows`, nearest to the incident first. `costs[z]` is the travel cost from
/// the incident's zone to zone `z` (`World::travel_costs`); if it is missing, the incident's own zone
/// comes first and the others after it. Ties are broken by owner and item, so the order is the same on
/// every run. An item with no address to claim it at is not a candidate.
pub fn candidates(rows: &[Row], kind: ResourceKind, zone: ZoneId, costs: &[u32]) -> Vec<Candidate> {
    let cost_of = |z: ZoneId| match costs.get(z as usize) {
        Some(c) => *c,
        None if z == zone => 0,
        None => u32::MAX,
    };
    let mut out: Vec<Candidate> = rows
        .iter()
        .filter(|r| !r.addr.is_empty())
        .flat_map(|r| {
            r.resources.iter().filter(move |it| it.available && it.kind == kind && it.quantity > 0).map(move |it| Candidate {
                item: ResourceRef { owner: r.id, item: it.item },
                addr: r.addr.clone(),
                seen: r.key(),
                zone: r.zone,
                cost: cost_of(r.zone),
            })
        })
        .collect();
    out.sort_by_key(|c| (c.cost, c.item.owner, c.item.item));
    out
}

/// Waits between searches that found nothing: `first_ms`, then twice as long each time, up to `max_ms`.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    next_ms: u64,
    max_ms: u64,
}

impl Backoff {
    pub fn new(first_ms: u64, max_ms: u64) -> Self {
        Backoff { next_ms: first_ms.max(1), max_ms: max_ms.max(first_ms.max(1)) }
    }

    /// How long to wait before the next search.
    pub fn next_wait(&mut self) -> u64 {
        let w = self.next_ms;
        self.next_ms = self.next_ms.saturating_mul(2).min(self.max_ms);
        w
    }
}

#[derive(Clone, Debug)]
pub struct ReplaceConfig {
    /// The first wait after a search that found nothing; it doubles after each.
    pub first_wait_ms: u64,
    pub max_wait_ms: u64,
    /// How long one directory query may take before the last answer is used again.
    pub query_timeout_ms: u64,
    /// Candidates claimed per search, nearest first.
    pub per_search: usize,
    /// The lease of an offline claim on a replacement.
    pub lease_ms: u64,
    /// Resends of one claim before its owner counts as unreachable.
    pub round: RoundConfig,
}

impl Default for ReplaceConfig {
    fn default() -> Self {
        ReplaceConfig { first_wait_ms: 1_000, max_wait_ms: 8_000, query_timeout_ms: 2_000, per_search: 3, lease_ms: 30_000, round: RoundConfig::default() }
    }
}

/// How a search for a replacement ended.
pub enum Replaced {
    /// Its owner granted it: an ordinary claim, not speculative. The responder may go.
    Held { item: ResourceRef, claim: Box<DirectClaim>, searches: u32 },
    /// Its owner could not be reached: claimed offline, speculative, as action `seq` of the offline log.
    /// The application may act on it as on any offline claim.
    Offline { item: ResourceRef, seq: u64, searches: u32 },
    /// The application no longer needed it.
    NotNeeded { searches: u32 },
}

impl std::fmt::Debug for Replaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Replaced::Held { item, searches, .. } => write!(f, "Held({item:?}, after {searches} searches)"),
            Replaced::Offline { item, seq, searches } => write!(f, "Offline({item:?}, seq {seq}, after {searches} searches)"),
            Replaced::NotNeeded { searches } => write!(f, "NotNeeded(after {searches} searches)"),
        }
    }
}

/// Find the loser of a contest another free item of `kind`, nearest to `zone` (the incident's) first,
/// and claim it under `request`, a request of its own (not the lost claim's). Call it after
/// `LiveReconciler::undone` of the item lost. `still_needed` is
/// asked before every search; the search ends when it says no, or when an item is granted or claimed
/// offline. If the directory cannot be reached, the last answer it gave is used, so a peer cut off again
/// during the search still claims, offline, an item it last saw free.
#[allow(clippy::too_many_arguments)]
pub async fn replace_lost<S: LogStore>(
    client: &mut OfflineClient<S>,
    cloud: &Client,
    kind: ResourceKind,
    zone: ZoneId,
    request: RequestId,
    cfg: &ReplaceConfig,
    mut still_needed: impl FnMut() -> bool,
) -> io::Result<Replaced> {
    let costs = World::new().travel_costs(zone);
    let mut rows: Vec<Row> = Vec::new();
    let mut wait = Backoff::new(cfg.first_wait_ms, cfg.max_wait_ms);
    let mut searches = 0u32;
    loop {
        if !still_needed() {
            return Ok(Replaced::NotNeeded { searches });
        }
        searches += 1;
        if let Ok(Ok(a)) = tokio::time::timeout(Duration::from_millis(cfg.query_timeout_ms), cloud.dir_query(Query::Online)).await {
            rows = a.rows;
        }
        for c in candidates(&rows, kind, zone, &costs).into_iter().take(cfg.per_search.max(1)) {
            match claim_or_offline(client, c.item, &c.addr, c.seen, request, cfg.lease_ms, cfg.round.clone()).await? {
                Claimed::Held(claim) => return Ok(Replaced::Held { item: c.item, claim, searches }),
                Claimed::Offline { seq } | Claimed::AlreadyOffline { seq } => return Ok(Replaced::Offline { item: c.item, seq, searches }),
                Claimed::Refused(_) => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(wait.next_wait())).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::{Caps, ResourceItem, Role};

    fn owner(id: u64, zone: ZoneId, items: &[(u32, ResourceKind, bool)]) -> Row {
        let resources = items.iter().map(|&(item, kind, available)| ResourceItem { item, kind, quantity: 1, available }).collect();
        Row { id, incarnation: 5, version: 9, role: Role::Resource, zone, caps: Caps::NONE, addr: format!("10.0.0.{id}:9000"), resources, subscribed: vec![] }
    }

    #[test]
    fn only_free_items_of_the_kind_with_the_key_that_showed_them_free() {
        let rows = vec![
            owner(40, 3, &[(0, ResourceKind::Pump, false), (1, ResourceKind::Pump, true)]),
            owner(41, 3, &[(0, ResourceKind::Pump, false), (1, ResourceKind::Generator, true)]),
        ];
        let c = candidates(&rows, ResourceKind::Pump, 3, &[]);
        assert_eq!(c.iter().map(|c| c.item).collect::<Vec<_>>(), vec![ResourceRef { owner: 40, item: 1 }]);
        assert_eq!(c[0].seen, (5, 9), "an offline claim carries the key that showed it free");
        assert_eq!(c[0].addr, "10.0.0.40:9000");
    }

    #[test]
    fn nearest_first_on_the_campus_map() {
        let costs = World::new().travel_costs(3);
        // Zone 3 itself, a neighbour, and the far corner of the 16 x 16 grid.
        let rows = vec![owner(50, 255, &[(0, ResourceKind::Pump, true)]), owner(51, 4, &[(0, ResourceKind::Pump, true)]), owner(52, 3, &[(0, ResourceKind::Pump, true)])];
        let c = candidates(&rows, ResourceKind::Pump, 3, &costs);
        assert_eq!(c.iter().map(|c| c.item.owner).collect::<Vec<_>>(), vec![52, 51, 50]);
        assert!(c[0].cost < c[1].cost && c[1].cost < c[2].cost);
    }

    #[test]
    fn with_no_map_the_incidents_zone_comes_first_and_ties_go_by_owner() {
        let rows = vec![owner(61, 9, &[(0, ResourceKind::Pump, true)]), owner(60, 9, &[(0, ResourceKind::Pump, true)]), owner(62, 3, &[(0, ResourceKind::Pump, true)])];
        let c = candidates(&rows, ResourceKind::Pump, 3, &[]);
        assert_eq!(c.iter().map(|c| c.item.owner).collect::<Vec<_>>(), vec![62, 60, 61]);
    }

    #[test]
    fn an_owner_with_no_address_is_skipped() {
        let mut r = owner(70, 3, &[(0, ResourceKind::Pump, true)]);
        r.addr.clear();
        assert!(candidates(&[r], ResourceKind::Pump, 3, &[]).is_empty());
    }

    #[test]
    fn waits_double_up_to_the_limit() {
        let mut b = Backoff::new(1_000, 8_000);
        let w: Vec<u64> = (0..6).map(|_| b.next_wait()).collect();
        assert_eq!(w, vec![1_000, 2_000, 4_000, 8_000, 8_000, 8_000]);
    }

    #[test]
    fn a_zone_off_the_map_has_no_costs() {
        assert!(World::new().travel_costs(u16::MAX).is_empty());
        assert_eq!(World::new().travel_costs(0)[0], 0);
    }
}
