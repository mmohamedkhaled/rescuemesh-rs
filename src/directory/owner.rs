//! The client's side of the directory: its own row.
//!
//! Only the client writes its row. Every change adds 1 to the version and is sent at once; the full
//! row is sent again every heartbeat period even when nothing changed. No I/O: the caller sends what
//! `poll` returns to all three servers.

use super::msg::{ClientId, Row, Update};
use crate::types::ZoneId;

pub struct Owner {
    row: Row,
    heartbeat_ms: u64,
    /// When the row was last handed out for sending; `None` before the first time.
    sent_ms: Option<u64>,
    /// Changed since it was last handed out.
    changed: bool,
    left: bool,
}

impl Owner {
    /// A client process that has just started: version 1 of a new incarnation. Use the start time
    /// in ms as the incarnation, so that a restarted process has a higher one.
    pub fn new(mut row: Row, incarnation: u64, heartbeat_ms: u64) -> Self {
        row.incarnation = incarnation.max(1);
        row.version = 1;
        Owner { row, heartbeat_ms, sent_ms: None, changed: true, left: false }
    }

    pub fn id(&self) -> ClientId {
        self.row.id
    }

    pub fn row(&self) -> &Row {
        &self.row
    }

    /// Change the row and add 1 to its version. The ID and incarnation cannot be changed this way.
    /// Returns the new version.
    pub fn change(&mut self, f: impl FnOnce(&mut Row)) -> u64 {
        let (id, incarnation, version) = (self.row.id, self.row.incarnation, self.row.version);
        f(&mut self.row);
        self.row.id = id;
        self.row.incarnation = incarnation;
        self.row.version = version + 1;
        self.changed = true;
        self.row.version
    }

    pub fn move_to(&mut self, zone: ZoneId) -> u64 {
        self.change(|r| r.zone = zone)
    }

    /// Mark one of this client's resources as free or taken. The claim table calls this on every
    /// grant, release and expiry, so the directory shows the change.
    pub fn set_available(&mut self, item: u32, available: bool) -> u64 {
        self.change(|r| {
            if let Some(it) = r.resources.iter_mut().find(|it| it.item == item) {
                it.available = available;
            }
        })
    }

    /// The row to send to all three servers now, if any: right after a change, or when a heartbeat
    /// is due. Nothing after `leave`.
    pub fn poll(&mut self, now_ms: u64) -> Option<Update> {
        if self.left {
            return None;
        }
        let due = self.changed || self.sent_ms.map_or(true, |t| now_ms.saturating_sub(t) >= self.heartbeat_ms);
        if !due {
            return None;
        }
        self.changed = false;
        self.sent_ms = Some(now_ms);
        Some(Update::Publish(self.row.clone()))
    }

    /// When `poll` will next have something to send, if nothing changes before then.
    pub fn next_due_ms(&self) -> u64 {
        if self.changed {
            return 0;
        }
        self.sent_ms.map_or(0, |t| t + self.heartbeat_ms)
    }

    /// Going offline: a final version that tells the servers to drop the row. If it is lost, the row
    /// expires anyway.
    pub fn leave(&mut self) -> Update {
        self.row.version += 1;
        self.left = true;
        Update::Leave { id: self.row.id, incarnation: self.row.incarnation, version: self.row.version }
    }
}
