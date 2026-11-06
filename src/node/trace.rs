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
    }
}

/// The request a log command is about, and its name.
pub(super) fn about(kind: &CmdKind) -> Option<(RequestId, &'static str)> {
    match kind {
        CmdKind::Started { request, .. } => Some((*request, "Started")),
        CmdKind::Taken { request, .. } => Some((*request, "Taken")),
        CmdKind::CompleteClaimed { request, .. } => Some((*request, "CompleteClaimed")),
        CmdKind::Assign { request, .. } => Some((*request, "Assign")),
        CmdKind::Reassign { request, .. } => Some((*request, "Reassign")),
        CmdKind::Complete { request, .. } => Some((*request, "Complete")),
        CmdKind::OfferResource { request, .. } => Some((*request, "OfferResource")),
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
