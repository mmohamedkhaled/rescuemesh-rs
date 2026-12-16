//! tests of the offline client: the log on its own, the five steps of a reconnection, and a
//! randomized test on a fake network with loss, duplicates, delay and client crashes that checks the
//! two rules of this role (d125):
//! - after reconnecting, the client holds every update meant for it that is not obsolete;
//! - nothing is shown that is not on disk.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::*;
use crate::peer::pending::{DropWhy, PendingStore, Retention};
use crate::types::{Category, IncidentStatus};
use crate::util::SplitMix64;

const ME: ClientId = 500;
const REPORTER: u64 = 77_000;
const T0: u64 = 1_000_000_000;

fn spec(zone: ZoneId, severity: u8, created_ms: u64, ttl_ms: u64) -> IncidentSpec {
    IncidentSpec { reporter: 9, category: Category::Medical, zone, severity, created_ms, ttl_ms }
}

fn incident(client: u64, seq: u64, created_ms: u64, ttl_ms: u64) -> Incident {
    Incident { id: RequestId { client, seq }, spec: spec((seq % 8) as ZoneId, 1 + (seq % 5) as u8, created_ms, ttl_ms), status: IncidentStatus::Open }
}

fn summary(inc: &Incident, version: Index, from: ClientId) -> PeerUpdate {
    PeerUpdate { incident: inc.clone(), kind: UpdateKind::Summary, version, outcome: None, from }
}

fn change(inc: &Incident, at: Index) -> IncidentChange {
    IncidentChange { incident: inc.clone(), changed_at: at, outcome: None }
}

fn cfg() -> ReconnectConfig {
    ReconnectConfig { retry_ms: 500, holder_timeout_ms: 3_000, send_timeout_ms: 15_000 }
}

fn open(disk: &MemStore) -> OfflineClient<MemStore> {
    OfflineClient::open(ME, REPORTER, disk.clone(), cfg()).unwrap()
}

fn key(inc: &Incident) -> UpdateKey {
    UpdateKey { incident: inc.id, kind: UpdateKind::Summary }
}

// ---------------------------------------------------------------------------
// the log
// ---------------------------------------------------------------------------

#[test]
fn a_restart_shows_exactly_what_was_on_disk() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    let a = incident(1, 1, T0, 600_000);
    c.log_mut().receive(vec![summary(&a, 4, 0)], Some(4), T0).unwrap();
    c.go_offline(T0 + 1).unwrap();
    let rid = c.report(spec(2, 3, T0 + 2, 600_000), T0 + 2).unwrap();
    let ack = c.ack(a.clone(), 4, T0 + 3).unwrap();
    c.claim(ResourceRef { owner: 9, item: 1 }, (1, 2), rid, 60_000, T0 + 4).unwrap();
    c.log_mut().settle(&[(ack, Settle::Delivered)]).unwrap();
    let again = open(&disk);
    assert_eq!(again.log().upto(), 4);
    assert_eq!(again.log().offline_since(), Some(T0 + 1));
    assert_eq!(again.log().actions().cloned().collect::<Vec<_>>(), c.log().actions().cloned().collect::<Vec<_>>());
    assert_eq!(again.speculative().len(), 2);
    assert_eq!(again.log().update(&key(&a)), Some(&summary(&a, 4, 0)));
    // the request id counter goes on where it was
    assert_eq!(again.log().next_seq(), 4);
}

#[test]
fn a_torn_tail_at_any_byte_recovers_a_prefix_that_can_be_written_again() {
    let disk = MemStore::new();
    let mut log = OfflineLog::open(disk.clone()).unwrap();
    log.go_offline(T0).unwrap();
    for n in 1..=4 {
        log.log_action(T0 + n, |seq| SpecAction::Report { id: RequestId { client: REPORTER, seq }, spec: spec(1, 2, T0, 600_000) }).unwrap();
    }
    log.settle(&[(2, Settle::Confirmed)]).unwrap();
    let ups: Vec<PeerUpdate> = (1..=3).map(|n| summary(&incident(1, n, T0, 600_000), n, 0)).collect();
    log.receive(ups, Some(9), T0 + 10).unwrap();
    let full = disk.bytes();
    let size = |l: &OfflineLog<MemStore>| l.actions().count() + l.actions().filter(|a| a.settled.is_some()).count() + l.updates().count() + l.upto() as usize + usize::from(l.offline_since().is_some());
    let mut last = 0;
    for len in 0..=full.len() {
        let mut d = MemStore::new();
        d.append_sync(&full[..len]).unwrap();
        let mut l = OfflineLog::open(d.clone()).unwrap_or_else(|e| panic!("cut at {len}: {e}"));
        // a longer file never shows less
        let s = size(&l);
        assert!(s >= last, "cut at {len} shows less than a shorter cut");
        last = s;
        // the cut tail is gone, so the next write lands after the good prefix
        let seq = l.log_action(T0 + 99, |_| SpecAction::Claim(OfflineClaim { target: ClaimTarget::Resource(ResourceRef { owner: 1, item: 0 }), claimer: 1, seen: (1, 1), made_ms: 0, request: RequestId { client: 1, seq: 1 }, lease_ms: 60_000, acted: false })).unwrap();
        assert!(OfflineLog::open(d).unwrap().get(seq).is_some(), "cut at {len}: a write after recovery was lost");
    }
    let whole = OfflineLog::open(disk).unwrap();
    assert_eq!((whole.actions().count(), whole.updates().count(), whole.upto()), (4, 3, 9));
}

#[test]
fn nothing_is_shown_when_a_write_fails_and_the_log_then_refuses_writes() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    disk.fail_next_syncs(1);
    assert!(c.report(spec(1, 5, T0, 600_000), T0).is_err());
    assert!(c.speculative().is_empty(), "a report whose write failed is shown");
    // after a failed sync nobody knows what is on disk: no more writes
    assert!(c.log().failed().is_some());
    assert!(c.report(spec(1, 5, T0, 600_000), T0).is_err());
    assert!(c.receive(summary(&incident(1, 1, T0, 600_000), 3, 0), T0).is_err());
    assert!(c.view(T0).is_empty());
    assert!(c.start_reconnect(T0, 0).is_err());
    // a restart cuts the half record and works again
    let mut again = open(&disk);
    assert!(again.speculative().is_empty());
    assert!(again.is_offline());
    again.report(spec(1, 5, T0, 600_000), T0).unwrap();
    assert_eq!(open(&disk).speculative().len(), 1);
}

#[test]
fn compaction_keeps_what_is_shown_and_never_reuses_a_request_id() {
    let disk = MemStore::new();
    let mut log = OfflineLog::open(disk.clone()).unwrap();
    log.set_compact_at(20);
    log.go_offline(T0).unwrap();
    let a = incident(1, 1, T0, 600_000);
    log.receive(vec![summary(&a, 3, 0)], Some(3), T0).unwrap();
    let keep = log.log_action(T0, |seq| SpecAction::Report { id: RequestId { client: REPORTER, seq }, spec: spec(1, 1, T0, 600_000) }).unwrap();
    // go on until a compaction is the very last write, so the reopened log has only what the
    // compaction wrote: then the counter can come from nothing but the base record
    let mut n = 0;
    let mut upto = 3;
    loop {
        // every step writes two records; a one-record write now and then moves the point where
        // the log compacts, so that it can fall on a settle
        if n % 7 == 0 {
            upto += 1;
            log.receive(vec![], Some(upto), T0).unwrap();
        }
        let seq = log.log_action(T0 + n, |seq| SpecAction::Report { id: RequestId { client: REPORTER, seq }, spec: spec(1, 1, T0, 600_000) }).unwrap();
        // the settle must be the write that compacts: a compaction during log_action would copy
        // that action into the new file, and replaying it would put the counter right by itself
        let before = disk.bytes().len();
        log.settle(&[(seq, Settle::Confirmed)]).unwrap();
        n += 1;
        if n >= 300 && disk.bytes().len() < before {
            break;
        }
        assert!(n < 1_000, "the log never compacted");
    }
    // 600 records without compaction would be far bigger than this
    assert!(disk.bytes().len() < 4_000, "the log was not compacted: {} bytes", disk.bytes().len());
    let again = OfflineLog::open(disk).unwrap();
    assert_eq!(again.next_seq(), log.next_seq());
    assert_eq!(again.unsettled().map(|l| l.seq).collect::<Vec<_>>(), vec![keep]);
    assert_eq!((again.upto(), again.offline_since()), (upto, Some(T0)));
    assert_eq!(again.update(&key(&a)).map(|u| u.version), Some(3));
}

#[test]
fn a_newer_version_wins_and_expired_or_repeated_updates_are_not_kept() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    let a = incident(1, 1, T0, 600_000);
    let gone = incident(1, 2, T0, 100);
    assert!(c.receive(summary(&a, 3, 2), T0).unwrap().is_some());
    assert!(c.receive(summary(&a, 2, 3), T0).unwrap().is_none(), "an older version");
    assert!(c.receive(summary(&a, 3, 3), T0).unwrap().is_none(), "the same version");
    assert!(c.receive(summary(&a, 5, 3), T0).unwrap().is_some());
    assert!(c.receive(summary(&gone, 1, 3), T0 + 100).unwrap().is_none(), "an expired incident");
    // a peer's speculative summary of an incident the cloud has not confirmed
    let p = incident(88, 1, T0, 600_000);
    let shown = c.receive(summary(&p, 0, 4), T0).unwrap().unwrap();
    assert!(shown.is_speculative());
    // the cloud's version replaces it and is not speculative
    assert!(c.receive(summary(&p, 7, 0), T0).unwrap().is_some());
    assert!(!c.log().update(&key(&p)).unwrap().is_speculative());
    // an ack is a separate key from the summary
    assert!(c.receive(PeerUpdate::ack(a.clone(), 5, 4), T0).unwrap().is_some());
    assert_eq!(c.view(T0).len(), 3);
    // the view drops an incident once its ttl has ended
    let short = incident(1, 3, T0, 1_000);
    c.receive(summary(&short, 1, 0), T0).unwrap();
    assert_eq!(c.view(T0 + 999).len(), 4);
    assert_eq!(c.view(T0 + 1_000).len(), 3);
}

#[test]
fn a_second_process_cannot_open_the_same_log_and_a_file_log_survives_a_restart() {
    let dir = std::env::temp_dir().join(format!("rescuemesh-offline-file-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let mut c = OfflineClient::open(ME, REPORTER, FileStore::open(&dir, true).unwrap(), cfg()).unwrap();
        c.go_offline(T0).unwrap();
        c.report(spec(1, 2, T0, 600_000), T0).unwrap();
        assert!(FileStore::open(&dir, true).is_err(), "two processes would write one log");
    }
    let mut c = OfflineClient::open(ME, REPORTER, FileStore::open(&dir, true).unwrap(), cfg()).unwrap();
    assert!(c.is_offline());
    assert_eq!(c.speculative().len(), 1);
    // compaction on a real file (rename over the open log)
    c.log_mut().set_compact_at(10);
    for n in 0..50 {
        let seq = c.ack(incident(1, n, T0, 600_000), 1, T0).unwrap();
        c.log_mut().settle(&[(seq, Settle::Delivered)]).unwrap();
    }
    drop(c);
    let c = OfflineClient::open(ME, REPORTER, FileStore::open(&dir, true).unwrap(), cfg()).unwrap();
    assert_eq!(c.speculative().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// the default retention (256 updates, 64 kib per peer, d121) assumes an update is at most 256
/// bytes, even a summary that carries a plan for a few resources.
#[test]
fn an_update_fits_the_default_retention() {
    use crate::types::{Action, Plan, PlanItem, ResourceKind};
    let a = incident(1, 1, T0, 600_000);
    let bare = summary(&a, 9, 3);
    let items = (0..3).map(|i| PlanItem { resource: i, version: 4, kind: ResourceKind::Medic, zone: 7, eta: 12 }).collect();
    let plan = Plan { priority: 40, items, route: vec![7, 8, 9], actions: vec![Action::Dispatch, Action::Treat], unmet: vec![], rounds: 64 };
    let planned = PeerUpdate { outcome: Some(IncidentOutcome { worker: 2, attempt: 1, plan }), ..bare.clone() };
    let ack = PeerUpdate::ack(a, 9, 4);
    let sizes = (Held::size(&bare), Held::size(&planned), Held::size(&ack));
    println!("summary {} bytes, with a plan {} bytes, ack {} bytes", sizes.0, sizes.1, sizes.2);
    let r = Retention::default();
    assert!(sizes.1 * r.max_per_peer <= r.max_bytes_per_peer, "{sizes:?}");
}

// ---------------------------------------------------------------------------
// the five steps
// ---------------------------------------------------------------------------

#[test]
fn the_reconnection_runs_its_five_steps_in_order() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    let a = incident(1, 1, T0, 600_000);
    let b = incident(1, 2, T0, 600_000);
    let d = incident(1, 3, T0, 600_000);
    c.log_mut().receive(vec![summary(&a, 10, 0)], Some(10), T0).unwrap();
    c.go_offline(T0).unwrap();
    let mine = spec(3, 4, T0 + 10, 600_000);
    let rid = c.report(mine.clone(), T0 + 10).unwrap();
    let ack = c.ack(a.clone(), 10, T0 + 20).unwrap();
    let claim = c.claim(ResourceRef { owner: 1_000, item: 0 }, (1, 7), rid, 60_000, T0 + 30).unwrap();
    assert_eq!(c.speculative().len(), 3, "all three are labelled speculative");

    let t = T0 + 5_000;
    // 1. register
    assert_eq!(c.start_reconnect(t, 2).unwrap(), vec![Out::Register]);
    assert_eq!(c.phase(), Some(Phase::Register));
    // 2. collect from both holders
    assert_eq!(c.on_event(t + 5, Event::Registered).unwrap(), vec![Out::Collect { holder: 0 }, Out::Collect { holder: 1 }]);
    let out = c.on_event(t + 10, Event::Held { holder: 0, epoch: 1, items: vec![(4, summary(&a, 12, 2))] }).unwrap();
    assert_eq!(out, vec![Out::Show(summary(&a, 12, 2)), Out::AckHeld { holder: 0, epoch: 1, upto: 4 }]);
    let out = c.on_event(t + 12, Event::Held { holder: 1, epoch: 9, items: vec![(1, summary(&b, 11, 3))] }).unwrap();
    // 3. once both answered: changes since the saved upto
    assert_eq!(out, vec![Out::Show(summary(&b, 11, 3)), Out::AckHeld { holder: 1, epoch: 9, upto: 1 }, Out::ChangesSince { since: 10 }]);
    let out = c.on_event(t + 20, Event::Changes { since: 10, changes: vec![change(&b, 11), change(&d, 14), change(&a, 15)], upto: 15 }).unwrap();
    // b at 11 is not new (a holder gave it); a at 15 and d are. the new upto is on disk.
    assert_eq!(c.log().upto(), 15);
    // 4. then the logged report and ack go out
    assert_eq!(
        out,
        vec![Out::Show(summary(&a, 15, 0)), Out::Show(summary(&d, 14, 0)), Out::Submit { seq: 1, id: rid, spec: mine }, Out::Publish { seq: ack, update: PeerUpdate::ack(a.clone(), 10, ME) }]
    );
    assert_eq!(c.on_event(t + 30, Event::Published { seq: ack }).unwrap(), vec![]);
    // 5. the claims, once every report and ack is settled
    let out = c.on_event(t + 40, Event::Submitted { seq: 1 }).unwrap();
    assert!(matches!(&out[..], [Out::Reconcile { claims }] if claims.len() == 1 && claims[0].0 == claim && claims[0].1.seen == (1, 7)), "{out:?}");
    let out = c.on_event(t + 50, Event::Reconciled { results: vec![(claim, ClaimOutcome::Reconciling)] }).unwrap();
    let [Out::Done(r)] = &out[..] else { panic!("{out:?}") };
    assert_eq!((r.offline_ms, r.total_ms, r.register_ms, r.collect_ms, r.catchup_ms, r.send_ms, r.claims_ms), (5_000, 50, 5, 7, 8, 20, 10));
    assert_eq!((r.held_got, r.held_new, r.changes_got, r.changes_new), (2, 2, 3, 2));
    assert_eq!((r.reports_sent, r.acks_sent, r.claims, r.claims_reconciling, r.unsent, r.upto_before, r.upto_after), (1, 1, 1, 1, 0, 10, 15));
    assert!(!c.is_offline() && c.speculative().is_empty() && c.phase().is_none());
    // all of it is on disk
    let again = open(&disk);
    assert_eq!(again.log().upto(), 15);
    assert!(again.speculative().is_empty() && !again.is_offline());
    assert_eq!(again.log().update(&key(&a)).map(|u| u.version), Some(15));
    assert_eq!(again.log().get(claim).unwrap().settled, Some(Settle::Claim(ClaimOutcome::Reconciling)));
}

/// d139: a claim is acted on only before it is ever handed to reconciliation (it may reach its owner
/// as not acted on, d136). both facts are on disk, so a restart and a compaction keep them.
#[test]
fn a_claim_is_acted_on_only_before_it_is_handed_over_and_the_disk_keeps_both() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    let acted = c.claim(ResourceRef { owner: 1_000, item: 0 }, (1, 3), RequestId { client: ME, seq: 1 }, 60_000, T0 + 1).unwrap();
    let waiting = c.claim(ResourceRef { owner: 1_001, item: 0 }, (1, 3), RequestId { client: ME, seq: 2 }, 60_000, T0 + 2).unwrap();
    assert!(c.act(acted).unwrap());
    assert!(!c.act(acted).unwrap(), "once is enough");
    let mut c = open(&disk);
    assert!(matches!(&c.log().get(acted).unwrap().action, SpecAction::Claim(x) if x.acted && x.claimer == ME), "a restart keeps the action");

    // a reconnection with no holders and nothing to send hands both claims over, handed on disk first
    let t = T0 + 1_000;
    c.start_reconnect(t, 0).unwrap();
    assert_eq!(c.on_event(t + 1, Event::Registered).unwrap(), vec![Out::ChangesSince { since: 0 }]);
    let out = c.on_event(t + 2, Event::Changes { since: 0, changes: vec![], upto: 0 }).unwrap();
    assert!(matches!(&out[..], [Out::Reconcile { claims }] if claims.len() == 2), "{out:?}");
    assert!(c.log().get(waiting).unwrap().handed);
    assert!(!c.act(waiting).unwrap(), "handed: the owner may have it as not acted on");

    // no answer came: both stay logged and handed, after a restart and after a compaction
    c.go_offline(t + 100).unwrap();
    let mut c = open(&disk);
    assert!(c.log().get(waiting).unwrap().handed && !c.act(waiting).unwrap());
    c.log_mut().set_compact_at(1);
    let a = incident(1, 1, T0, 600_000);
    for v in 1..=30 {
        c.log_mut().receive(vec![summary(&a, v, 0)], None, t + 200).unwrap();
    }
    let (recs, _) = decode_records(&disk.bytes()[MAGIC.len()..]);
    assert!(matches!(recs.first(), Some(Record::Base { .. })), "the log was compacted");
    let mut c = open(&disk);
    assert!(c.log().get(waiting).unwrap().handed && !c.act(waiting).unwrap(), "handed survives a compaction");
    assert!(matches!(&c.log().get(acted).unwrap().action, SpecAction::Claim(x) if x.acted), "and so does acted");
}

#[test]
fn a_holder_that_never_answers_is_given_up_and_a_late_answer_still_counts() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    let t = T0 + 1_000;
    c.start_reconnect(t, 1).unwrap();
    assert_eq!(c.on_event(t, Event::Registered).unwrap(), vec![Out::Collect { holder: 0 }]);
    assert_eq!(c.tick(t + 499).unwrap(), vec![]);
    assert_eq!(c.tick(t + 500).unwrap(), vec![Out::Collect { holder: 0 }], "asked again");
    assert_eq!(c.tick(t + 2_999).unwrap(), vec![Out::Collect { holder: 0 }]);
    assert_eq!(c.tick(t + 3_000).unwrap(), vec![Out::ChangesSince { since: 0 }], "given up; the cloud read goes on");
    // the holder's answer arrives late: it is still written, shown and acknowledged
    let a = incident(1, 1, T0, 600_000);
    let out = c.on_event(t + 3_100, Event::Held { holder: 0, epoch: 2, items: vec![(7, summary(&a, 0, 5))] }).unwrap();
    assert_eq!(out, vec![Out::Show(summary(&a, 0, 5)), Out::AckHeld { holder: 0, epoch: 2, upto: 7 }]);
    // the cloud read is asked again until it is answered
    assert_eq!(c.tick(t + 3_500).unwrap(), vec![Out::ChangesSince { since: 0 }]);
    let out = c.on_event(t + 3_600, Event::Changes { since: 0, changes: vec![], upto: 3 }).unwrap();
    let [Out::Done(r)] = &out[..] else { panic!("{out:?}") };
    assert_eq!((r.holders, r.holders_unreachable, r.held_got, r.upto_after), (1, 1, 1, 3));
}

#[test]
fn speculative_actions_whose_incident_expired_are_not_sent() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    let short = c.report(spec(1, 3, T0, 1_000), T0).unwrap();
    let a = incident(1, 1, T0, 2_000);
    let ack = c.ack(a, 1, T0).unwrap();
    let t = T0 + 5_000;
    c.start_reconnect(t, 0).unwrap();
    assert_eq!(c.on_event(t, Event::Registered).unwrap(), vec![Out::ChangesSince { since: 0 }]);
    let out = c.on_event(t, Event::Changes { since: 0, changes: vec![], upto: 0 }).unwrap();
    let [Out::Done(r)] = &out[..] else { panic!("nothing should be sent: {out:?}") };
    assert_eq!((r.obsolete, r.reports_sent, r.acks_sent), (2, 0, 0));
    assert_eq!(c.log().get(short.seq).unwrap().settled, Some(Settle::Obsolete));
    assert_eq!(c.log().get(ack).unwrap().settled, Some(Settle::Obsolete));
}

#[test]
fn only_the_answer_to_the_read_from_the_saved_upto_counts() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.log_mut().receive(vec![], Some(10), T0).unwrap();
    c.go_offline(T0).unwrap();
    c.start_reconnect(T0, 0).unwrap();
    assert_eq!(c.on_event(T0, Event::Registered).unwrap(), vec![Out::ChangesSince { since: 10 }]);
    let a = incident(1, 1, T0, 600_000);
    assert_eq!(c.on_event(T0, Event::Changes { since: 4, changes: vec![change(&a, 5)], upto: 12 }).unwrap(), vec![]);
    assert_eq!((c.phase(), c.log().upto()), (Some(Phase::Catchup), 10));
    // a registration answer outside step 1 does nothing either
    assert_eq!(c.on_event(T0, Event::Registered).unwrap(), vec![]);
}

#[test]
fn reports_and_acks_not_settled_in_time_stay_logged_for_next_time() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    let rid = c.report(spec(1, 3, T0, 600_000), T0).unwrap();
    c.start_reconnect(T0, 0).unwrap();
    c.on_event(T0, Event::Registered).unwrap();
    let out = c.on_event(T0, Event::Changes { since: 0, changes: vec![], upto: 0 }).unwrap();
    assert!(matches!(&out[..], [Out::Submit { id, .. }] if *id == rid));
    // resent with the same id while unanswered
    assert!(matches!(&c.tick(T0 + 500).unwrap()[..], [Out::Submit { id, .. }] if *id == rid));
    let out = c.tick(T0 + 15_000).unwrap();
    let [Out::Done(r)] = &out[..] else { panic!("{out:?}") };
    assert_eq!((r.unsent, r.reports_sent), (1, 0));
    assert_eq!(c.speculative().len(), 1, "still speculative, sent again at the next reconnection");
    // a late answer still settles it
    c.on_event(T0 + 16_000, Event::Submitted { seq: rid.seq }).unwrap();
    assert!(c.speculative().is_empty());
}

#[test]
fn a_crash_during_reconnection_starts_over_and_shows_nothing_twice() {
    let disk = MemStore::new();
    let mut c = open(&disk);
    c.go_offline(T0).unwrap();
    let rid = c.report(spec(1, 3, T0, 600_000), T0).unwrap();
    let a = incident(1, 1, T0, 600_000);
    c.start_reconnect(T0 + 10, 1).unwrap();
    c.on_event(T0 + 10, Event::Registered).unwrap();
    let out = c.on_event(T0 + 20, Event::Held { holder: 0, epoch: 3, items: vec![(1, summary(&a, 6, 2))] }).unwrap();
    assert_eq!(out[0], Out::Show(summary(&a, 6, 2)));
    // the process dies before the ack reached the holder
    drop(c);
    let mut c = open(&disk);
    assert!(c.is_offline() && c.phase().is_none());
    assert_eq!(c.log().update(&key(&a)).map(|u| u.version), Some(6), "what was shown is on disk");
    c.start_reconnect(T0 + 30, 1).unwrap();
    c.on_event(T0 + 30, Event::Registered).unwrap();
    // the holder hands the same update over again: not shown again, but acknowledged
    let out = c.on_event(T0 + 40, Event::Held { holder: 0, epoch: 3, items: vec![(1, summary(&a, 6, 2))] }).unwrap();
    assert_eq!(out, vec![Out::AckHeld { holder: 0, epoch: 3, upto: 1 }, Out::ChangesSince { since: 0 }]);
    // the report goes out with the same request id as before the crash
    let out = c.on_event(T0 + 50, Event::Changes { since: 0, changes: vec![], upto: 0 }).unwrap();
    assert!(matches!(&out[..], [Out::Submit { id, .. }] if *id == rid));
}

// ---------------------------------------------------------------------------
// the randomized test
// ---------------------------------------------------------------------------

/// a message on the fake network.
#[derive(Clone, Debug)]
enum Wire {
    Cloud(Out),
    Holder(usize, Out),
    Client(Event),
}

/// virtual time, a cloud, holders and a network that loses, repeats and delays.
struct Fake {
    rng: SplitMix64,
    now: u64,
    loss: u64,
    dup: u64,
    max_delay: u64,
    /// every incident the cloud keeps, with the index where it last changed.
    cloud: BTreeMap<RequestId, (Incident, Index)>,
    index: Index,
    holders: Vec<PendingStore<PeerUpdate>>,
    cut: Vec<bool>,
    flight: Vec<(u64, u64, Wire)>,
    order: u64,
}

impl Fake {
    fn send(&mut self, w: Wire) {
        if self.rng.below(1_000) < self.loss {
            return;
        }
        let copies = if self.rng.below(1_000) < self.dup { 2 } else { 1 };
        for _ in 0..copies {
            let at = self.now + 1 + self.rng.below(self.max_delay);
            self.order += 1;
            self.flight.push((at, self.order, w.clone()));
        }
    }

    /// the messages due now, in the order they arrive.
    fn due(&mut self) -> Vec<Wire> {
        let now = self.now;
        let mut due: Vec<(u64, u64, Wire)> = Vec::new();
        let mut keep = Vec::new();
        for m in self.flight.drain(..) {
            if m.0 <= now {
                due.push(m);
            } else {
                keep.push(m);
            }
        }
        self.flight = keep;
        due.sort_by_key(|m| (m.0, m.1));
        due.into_iter().map(|m| m.2).collect()
    }

    /// the cloud's side: answer what reached it. answers go back on the network.
    fn cloud_gets(&mut self, out: Out) {
        match out {
            Out::Register => self.send(Wire::Client(Event::Registered)),
            Out::ChangesSince { since } => {
                let now = self.now;
                // a collected (expired) incident is simply not listed
                let mut changes: Vec<IncidentChange> = self.cloud.values().filter(|(inc, at)| *at > since && expiry(&inc.spec) > now).map(|(inc, at)| change(inc, *at)).collect();
                changes.sort_by_key(|c| c.changed_at);
                let upto = self.index.max(since);
                self.send(Wire::Client(Event::Changes { since, changes, upto }));
            }
            Out::Submit { seq, id, spec } => {
                // a repeated request id is the same request
                if !self.cloud.contains_key(&id) {
                    self.index += 1;
                    self.cloud.insert(id, (Incident { id, spec, status: IncidentStatus::Planned }, self.index));
                }
                self.send(Wire::Client(Event::Submitted { seq }));
            }
            other => panic!("the cloud got {other:?}"),
        }
    }

    fn new_cloud_incident(&mut self, seq: u64, ttl_ms: u64) {
        self.index += 1;
        let inc = incident(1, seq, self.now, ttl_ms);
        self.cloud.insert(inc.id, (inc, self.index));
    }

    fn random_cloud_incident(&mut self) -> Option<(Incident, Index)> {
        if self.cloud.is_empty() {
            return None;
        }
        let n = self.rng.below(self.cloud.len() as u64) as usize;
        self.cloud.values().nth(n).cloned()
    }
}

/// what one test run of the client has seen.
#[derive(Default)]
struct Seen {
    /// (key, version) shown since the last crash: none may be shown twice.
    this_life: BTreeSet<(UpdateKey, Index)>,
    /// (key, version, expires) shown in any life: all must be on disk after a crash.
    ever: Vec<(UpdateKey, Index, u64)>,
    claims_handed: Vec<u64>,
    published: Vec<PeerUpdate>,
    done: Option<ReconnectReport>,
}

/// do what the client asked. local hand-offs answer at once; the rest goes on the network.
fn run_outs(seed: u64, fake: &mut Fake, c: &mut OfflineClient<MemStore>, seen: &mut Seen, outs: Vec<Out>) {
    let mut queue: VecDeque<Out> = outs.into();
    while let Some(out) = queue.pop_front() {
        let local = match out {
            Out::Register | Out::ChangesSince { .. } | Out::Submit { .. } => {
                fake.send(Wire::Cloud(out));
                None
            }
            Out::Collect { holder } | Out::AckHeld { holder, .. } => {
                fake.send(Wire::Holder(holder, out));
                None
            }
            Out::Show(u) => {
                // the rule: what is shown is on disk already
                let have = c.log().update(&u.key()).map(|h| h.version);
                assert!(have.is_some_and(|v| v >= u.version), "seed {seed}: shown before it was on disk: {u:?}");
                assert!(seen.this_life.insert((u.key(), u.version)), "seed {seed}: shown twice: {:?}", u.key());
                seen.ever.push((u.key(), u.version, u.expires_ms()));
                None
            }
            Out::Publish { seq, update } => {
                seen.published.push(update);
                Some(Event::Published { seq })
            }
            Out::Reconcile { claims } => {
                // student 4's stub: accept every claim
                seen.claims_handed.extend(claims.iter().map(|(s, _)| *s));
                Some(Event::Reconciled { results: claims.iter().map(|(s, _)| (*s, ClaimOutcome::Held)).collect() })
            }
            Out::Done(r) => {
                seen.done = Some(r);
                None
            }
        };
        if let Some(ev) = local {
            queue.extend(c.on_event(fake.now, ev).unwrap());
        }
    }
}

/// one offline period and one reconnection under loss, duplicates, delay and crashes.
fn one_run(seed: u64) -> (ReconnectReport, usize) {
    let mut rng = SplitMix64::new(seed);
    let holders = 1 + rng.below(3) as usize;
    let retention = Retention { max_per_peer: 4 + rng.below(40) as usize, max_bytes_per_peer: 4_000 + rng.below(20_000) as usize, max_bytes: 1 << 20, max_age_ms: if rng.below(2) == 0 { 0 } else { 30_000 } };
    let mut fake = Fake {
        loss: rng.below(300),
        dup: rng.below(150),
        max_delay: 1 + rng.below(400),
        now: T0,
        cloud: BTreeMap::new(),
        index: 0,
        holders: (0..holders)
            .map(|h| {
                let mut s = PendingStore::new(retention, 100 + h as u64);
                s.record_drops(true);
                s
            })
            .collect(),
        // at most one holder is cut off for the whole reconnection
        cut: (0..holders).map(|_| false).collect(),
        flight: Vec::new(),
        order: 0,
        rng: SplitMix64::new(seed ^ 0x5eed),
    };
    if holders > 1 && rng.below(3) == 0 {
        fake.cut[0] = true;
    }
    let cut_count = fake.cut.iter().filter(|c| **c).count();
    let disk = MemStore::new();
    let mut c = open(&disk);

    // online: the client knows the cloud's incidents when it leaves
    let mut seq = 0;
    for _ in 0..8 {
        seq += 1;
        fake.new_cloud_incident(seq, 600_000);
    }
    let all: Vec<PeerUpdate> = fake.cloud.values().map(|(inc, at)| summary(inc, *at, 0)).collect();
    c.log_mut().receive(all, Some(fake.index), fake.now).unwrap();
    c.go_offline(fake.now).unwrap();

    // offline: the cloud moves on, peers leave updates with the holders, the client acts
    let offline_for = 1_000 + rng.below(60_000);
    let end = fake.now + offline_for;
    let mut peer_seq = 0;
    while fake.now < end {
        fake.now += 1 + rng.below(500);
        let now = fake.now;
        match rng.below(10) {
            0 | 1 => {
                seq += 1;
                let ttl = if rng.below(4) == 0 { 500 + rng.below(offline_for) } else { 600_000 };
                fake.new_cloud_incident(seq, ttl);
            }
            2 => {
                if let Some((inc, _)) = fake.random_cloud_incident() {
                    fake.index += 1;
                    let at = fake.index;
                    fake.cloud.insert(inc.id, (Incident { status: IncidentStatus::Planned, ..inc }, at));
                }
            }
            3..=5 => {
                let h = rng.below(holders as u64) as usize;
                let u = if rng.below(3) == 0 {
                    // a summary only peers know about: speculative, never in the cloud
                    peer_seq += 1;
                    summary(&incident(88_000, peer_seq, now, if rng.below(4) == 0 { 500 + rng.below(offline_for) } else { 600_000 }), 0, 7)
                } else if let Some((inc, at)) = fake.random_cloud_incident() {
                    // a peer's copy of a cloud incident, sometimes one version behind
                    summary(&inc, at.saturating_sub(rng.below(2)), 7)
                } else {
                    continue;
                };
                fake.holders[h].offer(ME, u, now);
            }
            6 => {
                if let Some((inc, at)) = fake.random_cloud_incident() {
                    let h = rng.below(holders as u64) as usize;
                    fake.holders[h].offer(ME, PeerUpdate::ack(inc, at, 7 + rng.below(3)), now);
                }
            }
            7 => {
                let ttl = if rng.below(4) == 0 { 500 + rng.below(offline_for) } else { 600_000 };
                c.report(spec((rng.below(8)) as ZoneId, 1 + rng.below(5) as u8, now, ttl), now).unwrap();
            }
            8 => {
                let known: Vec<PeerUpdate> = c.view(now).into_iter().filter(|u| u.kind == UpdateKind::Summary).cloned().collect();
                if !known.is_empty() {
                    let u = &known[rng.below(known.len() as u64) as usize];
                    c.ack(u.incident.clone(), u.version, now).unwrap();
                }
            }
            _ => {
                c.claim(ResourceRef { owner: 2_000 + rng.below(5), item: rng.below(3) as u32 }, (1, rng.below(9)), RequestId { client: REPORTER, seq: 1 }, 600_000, now).unwrap();
            }
        }
    }

    // what must reach the client: the cloud's incidents now, and what each holder keeps now
    let cloud_at_start: Vec<(UpdateKey, Index, u64)> = fake.cloud.values().map(|(inc, at)| (key(inc), *at, expiry(&inc.spec))).collect();
    let held_at_start: Vec<Vec<PeerUpdate>> = (0..holders).map(|h| fake.holders[h].collect(ME, fake.now).into_iter().map(|(_, u)| u).collect()).collect();
    for h in &mut fake.holders {
        h.take_dropped();
    }
    let stored_reports: BTreeSet<RequestId> = c.log().actions().filter_map(|l| if let SpecAction::Report { id, .. } = l.action { Some(id) } else { None }).collect();

    // reconnect, in 10 ms steps, with a crash now and then
    let mut seen = Seen::default();
    let outs = c.start_reconnect(fake.now, holders).unwrap();
    run_outs(seed, &mut fake, &mut c, &mut seen, outs);
    let mut crashes = 0;
    for _ in 0..200_000 {
        if seen.done.is_some() {
            break;
        }
        fake.now += 10;
        for w in fake.due() {
            match w {
                Wire::Client(ev) => {
                    let outs = c.on_event(fake.now, ev).unwrap();
                    run_outs(seed, &mut fake, &mut c, &mut seen, outs);
                }
                Wire::Cloud(out) => fake.cloud_gets(out),
                Wire::Holder(h, Out::Collect { .. }) => {
                    if !fake.cut[h] {
                        let items = fake.holders[h].collect(ME, fake.now);
                        let epoch = fake.holders[h].epoch();
                        fake.send(Wire::Client(Event::Held { holder: h, epoch, items }));
                    }
                }
                Wire::Holder(h, Out::AckHeld { epoch, upto, .. }) => {
                    if !fake.cut[h] {
                        // an ack only ever names updates the client has on disk
                        for (s, u) in fake.holders[h].collect(ME, fake.now) {
                            if s <= upto && epoch == fake.holders[h].epoch() {
                                let have = c.log().update(&u.key()).map(|x| x.version);
                                assert!(have.is_some_and(|v| v >= u.version), "seed {seed}: acked before it was on disk: {u:?}");
                            }
                        }
                        fake.holders[h].ack(ME, epoch, upto);
                    }
                }
                Wire::Holder(_, other) => panic!("a holder got {other:?}"),
            }
            if seen.done.is_some() {
                break;
            }
        }
        if seen.done.is_some() {
            break;
        }
        let outs = c.tick(fake.now).unwrap();
        run_outs(seed, &mut fake, &mut c, &mut seen, outs);
        if seen.done.is_none() && crashes < 3 && rng.below(300) == 0 {
            crashes += 1;
            drop(c);
            c = open(&disk);
            // the rule: everything shown before the crash is on disk
            for (k, v, exp) in &seen.ever {
                if *exp > fake.now {
                    let have = c.log().update(k).map(|u| u.version);
                    assert!(have.is_some_and(|h| h >= *v), "seed {seed}: shown, then lost in a crash: {k:?} v{v}");
                }
            }
            seen.this_life.clear();
            let outs = c.start_reconnect(fake.now, holders).unwrap();
            run_outs(seed, &mut fake, &mut c, &mut seen, outs);
        }
    }
    let r = seen.done.clone().unwrap_or_else(|| panic!("seed {seed}: the reconnection never finished"));
    let now = fake.now;
    let has = |k: &UpdateKey, v: Index| c.log().update(k).is_some_and(|u| u.version >= v);

    // the rule: every cloud incident still alive is held, at least at the version the cloud had
    for (k, v, exp) in &cloud_at_start {
        if *exp > now {
            assert!(has(k, *v), "seed {seed}: missed the cloud's {k:?} v{v}");
        }
    }
    // the rule: everything a reachable holder kept and did not drop since is held. a holder that was
    // cut off is excused (its updates are best effort), and so is a reachable one the client gave up
    // on after too many losses in a row (counted, and checked to be rare)
    let gave_up_reachable = r.holders_unreachable > cut_count;
    let dropped: BTreeSet<(UpdateKey, Index)> = fake.holders.iter_mut().flat_map(|h| h.take_dropped()).filter(|d| d.why != DropWhy::Superseded).map(|d| (d.key, d.version)).collect();
    for (h, items) in held_at_start.iter().enumerate() {
        if fake.cut[h] || gave_up_reachable {
            continue;
        }
        for u in items {
            if u.expires_ms() > now && !dropped.contains(&(u.key(), u.version)) {
                assert!(has(&u.key(), u.version), "seed {seed}: missed holder {h}'s {:?} v{}", u.key(), u.version);
            }
        }
    }
    // the client's own actions: each report is in the cloud once or was obsolete; acks went to
    // dissemination; claims went to reconciliation; nothing is left speculative
    assert_eq!(r.unsent, 0, "seed {seed}: actions left unsent: {r:?}");
    for l in c.log().actions() {
        match (&l.action, l.settled) {
            (SpecAction::Report { id, .. }, Some(Settle::Confirmed)) => assert!(fake.cloud.contains_key(id), "seed {seed}: confirmed but not in the cloud"),
            (SpecAction::Report { spec, .. }, Some(Settle::Obsolete)) | (SpecAction::Ack { incident: Incident { spec, .. }, .. }, Some(Settle::Obsolete)) => assert!(expiry(spec) <= now),
            (SpecAction::Ack { incident, version }, Some(Settle::Delivered)) => {
                assert!(seen.published.iter().any(|p| p.incident.id == incident.id && p.version == *version && p.kind == UpdateKind::Ack { by: ME }))
            }
            (SpecAction::Claim(_), Some(Settle::Claim(ClaimOutcome::Held))) => assert!(seen.claims_handed.contains(&l.seq)),
            (a, s) => panic!("seed {seed}: {a:?} ended as {s:?}"),
        }
    }
    // a report is never in the cloud twice: the cloud is keyed by request id, so count the ids the
    // client made against the cloud's incidents from this reporter
    let in_cloud = fake.cloud.keys().filter(|id| id.client == REPORTER).count();
    assert!(in_cloud <= stored_reports.len());
    assert!(!c.is_offline());
    // the holders' counters add up
    for h in &fake.holders {
        let st = h.stats();
        assert_eq!(st.held, st.delivered + st.dropped() + st.items_now, "seed {seed}");
    }
    (r, usize::from(gave_up_reachable))
}

#[test]
fn after_reconnecting_under_loss_and_crashes_the_client_holds_every_update_meant_for_it() {
    let mut gave_up = 0;
    let mut held = 0;
    let mut dropped_obsolete = 0;
    for seed in 1..=150 {
        let (r, g) = one_run(seed);
        gave_up += g;
        held += r.held_new;
        dropped_obsolete += r.obsolete;
    }
    // the test means something only if held updates and obsolete actions actually happen
    assert!(held > 100 && dropped_obsolete > 10, "held {held}, obsolete {dropped_obsolete}");
    // a reachable holder given up on is rare (it needs every try to be lost for 3 s)
    assert!(gave_up <= 8, "{gave_up} runs gave up on a reachable holder");
}
