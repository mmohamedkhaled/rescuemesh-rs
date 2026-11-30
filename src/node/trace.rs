//! An optional record of what happens to each request on this server, for the live view
//! (`dashboard/live.py`). Off unless `--trace-every N` is given, and it changes no decision: it only
//! writes down bids, decisions, plans, `Take`s and log entries as they happen.
//!
//! A request is traced if `seq % N == 0`, so all three servers trace the same requests. Every other
//! record in the log is only counted, slot by slot, so that the view can draw the log around a traced
//! request. Only the newest `KEEP` events are kept; `AdminReq::Trace` reads them from a position.

use std::collections::VecDeque;

use super::*;

const KEEP: usize = 30_000;
/// One slot in this many has its Paxos messages recorded (`slot % PAXOS_EVERY == 0`), on every server alike.
/// More would flood the live view under load: each slot is a dozen messages on each server.
const PAXOS_EVERY: Index = 16;
const MAX_REPLY: usize = 6_000;

pub(super) struct Trace {
    every: u64,
    events: VecDeque<TraceEvent>,
    next: u64,
    /// The slot being applied now: its position and how many records of each kind it held.
    slot: Option<(Index, Vec<(&'static str, u32)>)>,
}

impl Trace {
    pub(super) fn new(every: u64) -> Self {
        Trace { every: every.max(1), events: VecDeque::new(), next: 1, slot: None }
    }

    fn push(&mut self, request: RequestId, kind: TraceKind) {
        self.events.push_back(TraceEvent { seq: self.next, t_ms: now_ms(), request, kind });
        self.next += 1;
        if self.events.len() > KEEP {
            self.events.pop_front();
        }
    }

    /// Count one applied record towards its slot.
    fn count(&mut self, position: Index, kind: &'static str) {
        if self.slot.as_ref().is_some_and(|s| s.0 != position) {
            self.flush();
        }
        let (_, kinds) = self.slot.get_or_insert((position, Vec::new()));
        match kinds.iter_mut().find(|k| k.0 == kind) {
            Some(k) => k.1 += 1,
            None => kinds.push((kind, 1)),
        }
    }

    fn flush(&mut self) {
        if let Some((position, kinds)) = self.slot.take() {
            let of = |name: &str| kinds.iter().find(|k| k.0 == name).map_or(0, |k| k.1);
            let (started, taken) = (of("Started"), of("Taken"));
            let other = kinds.iter().map(|k| k.1).sum::<u32>() - started - taken;
            let kinds = kinds.into_iter().map(|(k, n)| (k.to_string(), n)).collect();
            self.push(RequestId { client: 0, seq: 0 }, TraceKind::LogSlot { position, started, taken, other, kinds });
        }
    }

    /// The newest position given out so far.
    pub(super) fn newest(&self) -> u64 {
        self.next - 1
    }

    /// Events after position `after`, oldest first, and the position to ask from next.
    pub(super) fn read(&mut self, after: u64) -> (u64, Vec<TraceEvent>) {
        self.flush();
        let events: Vec<TraceEvent> = self.events.iter().filter(|e| e.seq > after).take(MAX_REPLY).cloned().collect();
        (events.last().map_or(after, |e| e.seq), events)
    }
}

/// The name of a log command, as the live view shows it.
pub(super) fn name(kind: &CmdKind) -> &'static str {
    match kind {
        CmdKind::Noop => "Noop",
        CmdKind::Assign { .. } => "Assign",
        CmdKind::Reassign { .. } => "Reassign",
        CmdKind::Complete { .. } => "Complete",
        CmdKind::ExpireLeases { .. } => "ExpireLeases",
        CmdKind::OfferResource { .. } => "OfferResource",
        CmdKind::MarkIneligible { .. } => "MarkIneligible",
        CmdKind::MarkEligible { .. } => "MarkEligible",
        CmdKind::FaultInject { .. } => "FaultInject",
        CmdKind::SetConfig(..) => "SetConfig",
        CmdKind::Gc { .. } => "Gc",
        CmdKind::CompleteClaimed { .. } => "CompleteClaimed",
        CmdKind::Started { .. } => "Started",
        CmdKind::Taken { .. } => "Taken",
        CmdKind::MarkReconciling { .. } => "MarkReconciling",
        CmdKind::ResolveReconciling { .. } => "ResolveReconciling",
        CmdKind::ClaimTask { .. } => "ClaimTask",
        CmdKind::ReleaseTask { .. } => "ReleaseTask",
        CmdKind::Aborted { .. } => "Aborted",
        CmdKind::MarkReconciling { .. } => "MarkReconciling",
        CmdKind::ResolveReconciling { .. } => "ResolveReconciling",
        CmdKind::ClaimTask { .. } => "ClaimTask",
        CmdKind::ReleaseTask { .. } => "ReleaseTask",
    }
}

/// The request a log command is about, and its name.
pub(super) fn about(kind: &CmdKind) -> Option<(RequestId, &'static str)> {
    match kind {
        CmdKind::Started { request, .. } => Some((*request, "Started")),
        CmdKind::Taken { request, .. } => Some((*request, "Taken")),
        CmdKind::Aborted { request, .. } => Some((*request, "Aborted")),
        CmdKind::CompleteClaimed { request, .. } => Some((*request, "CompleteClaimed")),
        CmdKind::Assign { request, .. } => Some((*request, "Assign")),
        CmdKind::Reassign { request, .. } => Some((*request, "Reassign")),
        CmdKind::Complete { request, .. } => Some((*request, "Complete")),
        CmdKind::OfferResource { request, .. } => Some((*request, "OfferResource")),
        // The request that carried the report or the claim (design log D132, D134).
        CmdKind::MarkReconciling { by, .. } => Some((*by, "MarkReconciling")),
        CmdKind::ResolveReconciling { by, .. } => Some((*by, "ResolveReconciling")),
        CmdKind::ClaimTask { party, .. } => Some((party.request, "ClaimTask")),
        CmdKind::ReleaseTask { by, .. } => Some((*by, "ReleaseTask")),
        _ => None,
    }
}

impl Node {
    pub(super) fn tracing(&self, request: RequestId) -> bool {
        self.trace.as_ref().is_some_and(|t| request.seq % t.every == 0)
    }

    pub(super) fn trace(&mut self, request: RequestId, kind: TraceKind) {
        if self.tracing(request) {
            self.trace.as_mut().unwrap().push(request, kind);
        }
    }

    /// An event about the servers rather than one request (a suspicion, a server heard again).
    pub(super) fn trace_system(&mut self, kind: TraceKind) {
        if let Some(t) = self.trace.as_mut() {
            t.push(RequestId { client: 0, seq: 0 }, kind);
        }
    }

    /// A Paxos message about a sampled slot, as it leaves (`out`) or arrives.
    pub(super) fn trace_paxos(&mut self, out: bool, peer: NodeId, m: &crate::paxos::PaxosMsg) {
        use crate::paxos::PaxosMsg as M;
        let Some(t) = self.trace.as_mut() else { return };
        let (phase, slot, ballot, value) = match m {
            M::Prepare { slot, ballot } => ("Prepare", *slot, *ballot, None),
            M::Promise { slot, ballot, accepted } => ("Promise", *slot, *ballot, accepted.as_ref().map(|a| &a.1)),
            M::Accept { slot, ballot, value } => ("Accept", *slot, *ballot, Some(value)),
            M::Accepted { slot, ballot } => ("Accepted", *slot, *ballot, None),
            M::Reject { slot, ballot, .. } => ("Reject", *slot, *ballot, None),
            M::Chosen { slot, ballot, value } => ("Chosen", *slot, *ballot, value.as_ref()),
            _ => return,
        };
        if slot % PAXOS_EVERY != 0 {
            return;
        }
        let value = value.map(|v| {
            let mut kinds: Vec<(String, u32)> = Vec::new();
            for c in v {
                match kinds.iter_mut().find(|k| k.0 == name(&c.kind)) {
                    Some(k) => k.1 += 1,
                    None => kinds.push((name(&c.kind).to_string(), 1)),
                }
            }
            kinds
        });
        t.push(RequestId { client: 0, seq: 0 }, TraceKind::Paxos { out, peer, phase: phase.into(), slot, round: ballot.round, by: ballot.node, value });
    }

    /// A command reached this server's log: counted, and recorded if its request is traced.
    pub(super) fn trace_applied(&mut self, position: Index, origin: NodeId, kind: &CmdKind) {
        let found = about(kind);
        if let Some(t) = self.trace.as_mut() {
            t.count(position, name(kind));
        }
        if let Some((request, what)) = found {
            self.trace(request, TraceKind::LogApplied { position, origin, what: what.to_string() });
        }
    }
}
