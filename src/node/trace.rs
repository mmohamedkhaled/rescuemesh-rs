//! An optional record of what happens to each request on this server, for the live view
//! (`dashboard/live.py`). Off unless `--trace-every N` is given, and it changes no decision: it only
//! writes down bids, decisions, plans, `Take`s and log entries as they happen.
//!
//! A request is traced if `seq % N == 0`, so all three servers trace the same requests. Log entries are
//! recorded for every request, so that the view can draw the log around a traced one. Only the newest
//! `KEEP` events are kept; `AdminReq::Trace` reads them from a position.

use std::collections::VecDeque;

use super::*;

const KEEP: usize = 30_000;
const MAX_REPLY: usize = 6_000;

pub(super) struct Trace {
    every: u64,
    events: VecDeque<TraceEvent>,
    next: u64,
}

impl Trace {
    pub(super) fn new(every: u64) -> Self {
        Trace { every: every.max(1), events: VecDeque::new(), next: 1 }
    }

    fn push(&mut self, request: RequestId, kind: TraceKind) {
        self.events.push_back(TraceEvent { seq: self.next, t_ms: now_ms(), request, kind });
        self.next += 1;
        if self.events.len() > KEEP {
            self.events.pop_front();
        }
    }

    /// Events after position `after`, oldest first, and the position to ask from next.
    pub(super) fn read(&self, after: u64) -> (u64, Vec<TraceEvent>) {
        let events: Vec<TraceEvent> = self.events.iter().filter(|e| e.seq > after).take(MAX_REPLY).cloned().collect();
        (events.last().map_or(after, |e| e.seq), events)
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

    /// A command proposed or applied: recorded whichever request it is about.
    pub(super) fn trace_log(&mut self, request: RequestId, kind: TraceKind) {
        if let Some(t) = self.trace.as_mut() {
            t.push(request, kind);
        }
    }
}
