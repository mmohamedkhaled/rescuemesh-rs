//! Durable Raft state: current term, vote, log, and snapshot.
//!
//! `FileStorage` is what a cloud node uses. `MemStorage` backs the simulated
//! tests and can be shared across a simulated restart.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::Entry;
use crate::types::{Index, NodeId, Term};
use crate::util::fnv64;

/// Everything a node reads back when it starts.
#[derive(Clone, Debug, Default)]
pub struct Persisted {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    /// `(index, term, state-machine bytes)` of the latest snapshot.
    pub snapshot: Option<(Index, Term, Vec<u8>)>,
    /// The entry just before the first retained log entry.
    pub base_index: Index,
    pub base_term: Term,
    pub entries: Vec<Entry>,
}

pub trait Storage: Send {
    fn load(&mut self) -> io::Result<Persisted>;
    /// Durable before it returns: a vote must never be forgotten.
    fn save_meta(&mut self, term: Term, voted_for: Option<NodeId>);
    /// Asynchronous storage: queue the write and return `true`; its completion is
    /// reported through the same `ticket` sequence as `sync_async`. Synchronous
    /// storage writes before returning and returns `false`.
    fn save_meta_async(&mut self, term: Term, voted_for: Option<NodeId>, _ticket: u64) -> bool {
        self.save_meta(term, voted_for);
        false
    }
    /// Buffered; durable only after `sync`.
    fn append(&mut self, entries: &[Entry]);
    /// Remove every entry with index >= `index`.
    fn truncate_from(&mut self, index: Index);
    /// Replace the snapshot and rewrite the log so it holds exactly `rest`.
    fn save_snapshot(&mut self, snap: (Index, Term), base: (Index, Term), data: &[u8], rest: &[Entry]);
    /// Make appended entries durable. Returns the time spent, in microseconds.
    fn sync(&mut self) -> u64;
    /// Asynchronous storage: start a sync and return `true`; completion of
    /// `ticket` is reported later. Synchronous storage returns `false`.
    fn sync_async(&mut self, _ticket: u64) -> bool {
        false
    }
    /// Bytes currently held by the log.
    fn log_bytes(&self) -> u64;
}

// ---------------------------------------------------------------------------
// In-memory storage
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemState {
    term: Term,
    voted_for: Option<NodeId>,
    snapshot: Option<(Index, Term, Vec<u8>)>,
    base: (Index, Term),
    entries: Vec<Entry>,
    async_mode: bool,
    /// Highest entry that would survive a crash.
    synced_index: Index,
    /// Sync requests not yet completed: `(ticket, last index covered)`.
    tickets: Vec<(u64, Index)>,
    /// Term and vote writes not yet durable: `(ticket, term, voted_for)`.
    meta_tickets: Vec<(u64, Term, Option<NodeId>)>,
}

impl MemState {
    fn last_index(&self) -> Index {
        self.base.0 + self.entries.len() as u64
    }
}

/// Storage that lives in memory. Cloning shares the same state, so a test can
/// drop a node and start a new one on the "same disk".
///
/// In asynchronous mode it models a disk with a write cache: appended entries
/// are lost by `crash` unless their sync request was completed first.
#[derive(Clone, Default)]
pub struct MemStorage(Arc<Mutex<MemState>>);

impl MemStorage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_async() -> Self {
        let s = Self::default();
        s.0.lock().unwrap().async_mode = true;
        s
    }

    /// Tickets of sync requests that have not completed.
    pub fn pending_tickets(&self) -> Vec<u64> {
        let s = self.0.lock().unwrap();
        s.tickets.iter().map(|t| t.0).chain(s.meta_tickets.iter().map(|t| t.0)).collect()
    }

    /// The "disk" finishes every sync request up to `ticket`.
    pub fn complete(&self, ticket: u64) {
        let mut s = self.0.lock().unwrap();
        let done: Vec<Index> = s.tickets.iter().filter(|t| t.0 <= ticket).map(|t| t.1).collect();
        s.tickets.retain(|t| t.0 > ticket);
        for index in done {
            s.synced_index = s.synced_index.max(index);
        }
        // Writes complete in order, so the newest finished one is the durable state.
        if let Some(&(_, term, voted_for)) = s.meta_tickets.iter().filter(|t| t.0 <= ticket).last() {
            s.term = term;
            s.voted_for = voted_for;
        }
        s.meta_tickets.retain(|t| t.0 > ticket);
    }

    /// Damage the disk: entries after `index` vanish even though they were synced.
    pub fn lose_entries_after(&self, index: Index) {
        let mut s = self.0.lock().unwrap();
        s.entries.retain(|e| e.index <= index);
        s.synced_index = s.synced_index.min(index);
    }

    /// Power loss: everything not yet synced disappears.
    pub fn crash(&self) {
        let mut s = self.0.lock().unwrap();
        let keep = s.synced_index;
        s.entries.retain(|e| e.index <= keep);
        s.tickets.clear();
        s.meta_tickets.clear();
    }
}

impl Storage for MemStorage {
    fn load(&mut self) -> io::Result<Persisted> {
        let s = self.0.lock().unwrap();
        Ok(Persisted { term: s.term, voted_for: s.voted_for, snapshot: s.snapshot.clone(), base_index: s.base.0, base_term: s.base.1, entries: s.entries.clone() })
    }
    fn save_meta(&mut self, term: Term, voted_for: Option<NodeId>) {
        let mut s = self.0.lock().unwrap();
        s.term = term;
        s.voted_for = voted_for;
    }
    fn save_meta_async(&mut self, term: Term, voted_for: Option<NodeId>, ticket: u64) -> bool {
        let mut s = self.0.lock().unwrap();
        if !s.async_mode {
            s.term = term;
            s.voted_for = voted_for;
            return false;
        }
        s.meta_tickets.push((ticket, term, voted_for));
        true
    }
    fn append(&mut self, entries: &[Entry]) {
        self.0.lock().unwrap().entries.extend_from_slice(entries);
    }
    fn truncate_from(&mut self, index: Index) {
        let mut s = self.0.lock().unwrap();
        s.entries.retain(|e| e.index < index);
        s.synced_index = s.synced_index.min(index - 1);
        for t in &mut s.tickets {
            t.1 = t.1.min(index - 1);
        }
    }
    fn save_snapshot(&mut self, snap: (Index, Term), base: (Index, Term), data: &[u8], rest: &[Entry]) {
        let mut s = self.0.lock().unwrap();
        s.snapshot = Some((snap.0, snap.1, data.to_vec()));
        s.base = base;
        s.entries = rest.to_vec();
        // The snapshot and the rewritten log are written durably in one step.
        s.synced_index = s.last_index();
    }
    fn sync(&mut self) -> u64 {
        let mut s = self.0.lock().unwrap();
        s.synced_index = s.last_index();
        0
    }
    fn sync_async(&mut self, ticket: u64) -> bool {
        let mut s = self.0.lock().unwrap();
        if !s.async_mode {
            return false;
        }
        let last = s.last_index();
        s.tickets.push((ticket, last));
        true
    }
    fn log_bytes(&self) -> u64 {
        0
    }
}

// ---------------------------------------------------------------------------
// File storage
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct MetaFile {
    term: Term,
    voted_for: Option<NodeId>,
}

#[derive(Serialize, Deserialize)]
struct SnapFile {
    index: Index,
    term: Term,
    base_index: Index,
    base_term: Term,
    data: Vec<u8>,
}

/// Files in one directory:
/// - `meta.bin`     term and vote, replaced atomically
/// - `snapshot.bin` latest snapshot, replaced atomically
/// - `log.bin`      records of `[len u32][checksum u32][bincode Entry]`
pub struct FileStorage {
    dir: PathBuf,
    log: File,
    /// Byte offset of each retained entry; `offsets[i]` is entry `first_index + i`.
    offsets: Vec<u64>,
    first_index: Index,
    /// Length of the log including bytes still in `pending`.
    len: u64,
    pending: Vec<u8>,
    fsync: bool,
}

fn write_atomic(dir: &Path, name: &str, bytes: &[u8], fsync: bool) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    if fsync {
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    if fsync {
        // Make the rename itself durable.
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}

fn read_if_present(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn damaged(name: &str, e: bincode::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{name} is damaged: {e}"))
}

fn write_meta(dir: &Path, term: Term, voted_for: Option<NodeId>, fsync: bool) {
    let bytes = bincode::serialize(&MetaFile { term, voted_for }).expect("meta serializes");
    write_atomic(dir, "meta.bin", &bytes, fsync).expect("meta write");
}

fn encode_record(e: &Entry, out: &mut Vec<u8>) {
    let body = bincode::serialize(e).expect("entry serializes");
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&(fnv64(&body) as u32).to_le_bytes());
    out.extend_from_slice(&body);
}

impl FileStorage {
    pub fn open(dir: impl AsRef<Path>, fsync: bool) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let log = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("log.bin"))?;
        Ok(FileStorage { dir, log, offsets: Vec::new(), first_index: 1, len: 0, pending: Vec::new(), fsync })
    }

    fn flush_pending(&mut self) {
        if !self.pending.is_empty() {
            self.log.write_all(&self.pending).expect("log write");
            self.pending.clear();
        }
    }
}

impl Storage for FileStorage {
    fn load(&mut self) -> io::Result<Persisted> {
        let mut p = Persisted::default();
        // A file that is missing means a new node. A file that exists but cannot be read must stop
        // the node: starting without its vote could elect two leaders, and starting without its
        // snapshot would number the remaining log entries from 1.
        if let Some(bytes) = read_if_present(&self.dir.join("meta.bin"))? {
            let m: MetaFile = bincode::deserialize(&bytes).map_err(|e| damaged("meta.bin", e))?;
            p.term = m.term;
            p.voted_for = m.voted_for;
        }
        if let Some(bytes) = read_if_present(&self.dir.join("snapshot.bin"))? {
            let s: SnapFile = bincode::deserialize(&bytes).map_err(|e| damaged("snapshot.bin", e))?;
            p.base_index = s.base_index;
            p.base_term = s.base_term;
            p.snapshot = Some((s.index, s.term, s.data));
        }

        // Read records until the end or the first damaged record (a torn tail write).
        let mut bytes = Vec::new();
        self.log.seek(SeekFrom::Start(0))?;
        self.log.read_to_end(&mut bytes)?;
        let mut pos = 0usize;
        let mut kept: Vec<(u64, Entry)> = Vec::new();
        while pos + 8 <= bytes.len() {
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            let sum = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
            let end = pos + 8 + len;
            if end > bytes.len() || fnv64(&bytes[pos + 8..end]) as u32 != sum {
                break;
            }
            match bincode::deserialize::<Entry>(&bytes[pos + 8..end]) {
                Ok(e) => kept.push((pos as u64, e)),
                Err(_) => break,
            }
            pos = end;
        }
        let valid_len = pos as u64;
        // A crash between writing a snapshot and rewriting the log can leave
        // entries at or below the new base; they are already covered.
        let stale = kept.iter().take_while(|(_, e)| e.index <= p.base_index).count();
        if stale > 0 {
            let rest: Vec<Entry> = kept.into_iter().skip(stale).map(|(_, e)| e).collect();
            let mut buf = Vec::new();
            let mut offsets = Vec::new();
            for e in &rest {
                offsets.push(buf.len() as u64);
                encode_record(e, &mut buf);
            }
            write_atomic(&self.dir, "log.bin", &buf, self.fsync)?;
            self.log = OpenOptions::new().read(true).write(true).open(self.dir.join("log.bin"))?;
            self.len = buf.len() as u64;
            self.offsets = offsets;
            p.entries = rest;
        } else {
            self.log.set_len(valid_len)?;
            self.len = valid_len;
            self.offsets = kept.iter().map(|(o, _)| *o).collect();
            p.entries = kept.into_iter().map(|(_, e)| e).collect();
        }
        // The log must continue exactly where the snapshot ends.
        for (i, e) in p.entries.iter().enumerate() {
            if e.index != p.base_index + 1 + i as u64 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!("log.bin: entry {} found where {} was expected", e.index, p.base_index + 1 + i as u64)));
            }
        }
        self.log.seek(SeekFrom::End(0))?;
        self.first_index = p.base_index + 1;
        Ok(p)
    }

    fn save_meta(&mut self, term: Term, voted_for: Option<NodeId>) {
        write_meta(&self.dir, term, voted_for, self.fsync);
    }

    fn append(&mut self, entries: &[Entry]) {
        for e in entries {
            debug_assert_eq!(e.index, self.first_index + self.offsets.len() as u64);
            self.offsets.push(self.len);
            let before = self.pending.len();
            encode_record(e, &mut self.pending);
            self.len += (self.pending.len() - before) as u64;
        }
    }

    fn truncate_from(&mut self, index: Index) {
        if index < self.first_index {
            return;
        }
        let i = (index - self.first_index) as usize;
        if i >= self.offsets.len() {
            return;
        }
        self.flush_pending();
        let off = self.offsets[i];
        self.log.set_len(off).expect("log truncate");
        self.log.seek(SeekFrom::End(0)).expect("log seek");
        self.offsets.truncate(i);
        self.len = off;
    }

    fn save_snapshot(&mut self, snap: (Index, Term), base: (Index, Term), data: &[u8], rest: &[Entry]) {
        self.pending.clear();
        let file = SnapFile { index: snap.0, term: snap.1, base_index: base.0, base_term: base.1, data: data.to_vec() };
        let bytes = bincode::serialize(&file).expect("snapshot serializes");
        write_atomic(&self.dir, "snapshot.bin", &bytes, self.fsync).expect("snapshot write");

        let mut buf = Vec::new();
        let mut offsets = Vec::with_capacity(rest.len());
        for e in rest {
            offsets.push(buf.len() as u64);
            encode_record(e, &mut buf);
        }
        write_atomic(&self.dir, "log.bin", &buf, self.fsync).expect("log rewrite");
        self.log = OpenOptions::new().read(true).write(true).open(self.dir.join("log.bin")).expect("log reopen");
        self.log.seek(SeekFrom::End(0)).expect("log seek");
        self.len = buf.len() as u64;
        self.offsets = offsets;
        self.first_index = base.0 + 1;
    }

    fn sync(&mut self) -> u64 {
        let start = Instant::now();
        self.flush_pending();
        if self.fsync {
            self.log.sync_data().expect("log fsync");
        }
        start.elapsed().as_micros() as u64
    }

    fn log_bytes(&self) -> u64 {
        self.len
    }
}

// ---------------------------------------------------------------------------
// File storage behind a writer thread
// ---------------------------------------------------------------------------

enum WalOp {
    Append(Vec<Entry>),
    Truncate(Index),
    Snapshot { snap: (Index, Term), base: (Index, Term), data: Vec<u8>, rest: Vec<Entry> },
    Sync(u64),
    Meta { term: Term, voted_for: Option<NodeId>, ticket: u64 },
}

/// `FileStorage` driven by its own thread, so that a slow disk never blocks
/// the node's event loop (a blocked loop sends no heartbeats, which looks like
/// a failure to the other peers).
///
/// Log operations are queued and executed in order. A sync request carries a
/// ticket; when the data is on disk the thread calls `on_synced(ticket, micros)`.
/// The term and vote are small and rare; they are queued behind the log operations
/// and reported with a ticket like a sync (the Raft core holds back every message
/// that depends on them until then).
pub struct WalStorage {
    tx: std::sync::mpsc::Sender<WalOp>,
    dir: PathBuf,
    fsync: bool,
    loaded: Option<Persisted>,
    bytes: Arc<std::sync::atomic::AtomicU64>,
}

impl WalStorage {
    pub fn open(dir: impl AsRef<Path>, fsync: bool, on_synced: Box<dyn Fn(u64, u64) + Send>) -> io::Result<Self> {
        use std::sync::atomic::Ordering;
        let dir = dir.as_ref().to_path_buf();
        let mut file = FileStorage::open(&dir, fsync)?;
        let loaded = file.load()?;
        let bytes = Arc::new(std::sync::atomic::AtomicU64::new(file.log_bytes()));
        let (tx, rx) = std::sync::mpsc::channel::<WalOp>();
        let shared = bytes.clone();
        std::thread::Builder::new().name("wal-writer".into()).spawn(move || {
            // If the disk fails, this thread panics. The node must not keep running without a log
            // (it would look alive but never acknowledge anything), so the whole process stops.
            let _stop = AbortOnPanic;
            while let Ok(first) = rx.recv() {
                // Take everything queued so one fsync covers the whole batch (group commit).
                let mut ticket = None;
                let mut want_sync = false;
                let mut next = Some(first);
                while let Some(op) = next {
                    match op {
                        WalOp::Append(entries) => file.append(&entries),
                        WalOp::Truncate(index) => file.truncate_from(index),
                        WalOp::Snapshot { snap, base, data, rest } => file.save_snapshot(snap, base, &data, &rest),
                        WalOp::Sync(t) => {
                            ticket = Some(t);
                            want_sync = true;
                        }
                        WalOp::Meta { term, voted_for, ticket: t } => {
                            write_meta(&file.dir, term, voted_for, file.fsync);
                            ticket = Some(t);
                        }
                    }
                    next = rx.try_recv().ok();
                }
                shared.store(file.log_bytes(), Ordering::Relaxed);
                if let Some(t) = ticket {
                    // Zero means "no log sync happened"; the caller must not treat it as a fast disk.
                    let micros = if want_sync { file.sync().max(1) } else { 0 };
                    on_synced(t, micros);
                }
            }
        })?;
        Ok(WalStorage { tx, dir, fsync, loaded: Some(loaded), bytes })
    }
}

struct AbortOnPanic;

impl Drop for AbortOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("log writer failed; stopping the node");
            std::process::abort();
        }
    }
}

impl Storage for WalStorage {
    fn load(&mut self) -> io::Result<Persisted> {
        self.loaded.take().ok_or_else(|| io::Error::new(io::ErrorKind::Other, "storage already loaded"))
    }
    fn save_meta(&mut self, term: Term, voted_for: Option<NodeId>) {
        write_meta(&self.dir, term, voted_for, self.fsync);
    }
    fn save_meta_async(&mut self, term: Term, voted_for: Option<NodeId>, ticket: u64) -> bool {
        let _ = self.tx.send(WalOp::Meta { term, voted_for, ticket });
        true
    }
    fn append(&mut self, entries: &[Entry]) {
        let _ = self.tx.send(WalOp::Append(entries.to_vec()));
    }
    fn truncate_from(&mut self, index: Index) {
        let _ = self.tx.send(WalOp::Truncate(index));
    }
    fn save_snapshot(&mut self, snap: (Index, Term), base: (Index, Term), data: &[u8], rest: &[Entry]) {
        let _ = self.tx.send(WalOp::Snapshot { snap, base, data: data.to_vec(), rest: rest.to_vec() });
    }
    fn sync(&mut self) -> u64 {
        0
    }
    fn sync_async(&mut self, ticket: u64) -> bool {
        let _ = self.tx.send(WalOp::Sync(ticket));
        true
    }
    fn log_bytes(&self) -> u64 {
        self.bytes.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CmdKind, Command};

    fn entry(index: Index, term: Term) -> Entry {
        Entry { term, index, cmd: Command { origin: 1, seq: index, ts_ms: 0, kind: CmdKind::Gc { before_ms: index } } }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rescuemesh-{name}-{}-{}", std::process::id(), crate::util::now_us()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn file_storage_survives_reopen() {
        let dir = temp_dir("reopen");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            s.save_meta(7, Some(2));
            s.append(&[entry(1, 1), entry(2, 1), entry(3, 2)]);
            s.sync();
            s.truncate_from(3);
            s.append(&[entry(3, 3), entry(4, 3)]);
            s.sync();
        }
        let mut s = FileStorage::open(&dir, false).unwrap();
        let p = s.load().unwrap();
        assert_eq!((p.term, p.voted_for), (7, Some(2)));
        assert_eq!(p.entries.iter().map(|e| (e.index, e.term)).collect::<Vec<_>>(), vec![(1, 1), (2, 1), (3, 3), (4, 3)]);
        // Appending after a reload continues the same log.
        s.append(&[entry(5, 3)]);
        s.sync();
        let mut again = FileStorage::open(&dir, false).unwrap();
        assert_eq!(again.load().unwrap().entries.len(), 5);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn torn_tail_is_discarded() {
        let dir = temp_dir("torn");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            s.append(&[entry(1, 1), entry(2, 1)]);
            s.sync();
        }
        // Simulate a crash in the middle of writing a third record.
        let path = dir.join("log.bin");
        let mut bytes = fs::read(&path).unwrap();
        let good = bytes.len();
        bytes.extend_from_slice(&[40, 0, 0, 0, 1, 2, 3, 4, 9, 9, 9]);
        fs::write(&path, &bytes).unwrap();
        let mut s = FileStorage::open(&dir, false).unwrap();
        assert_eq!(s.load().unwrap().entries.len(), 2);
        assert_eq!(fs::metadata(&path).unwrap().len() as usize, good, "the damaged tail is cut off");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_replaces_the_log_prefix() {
        let dir = temp_dir("snap");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            let all: Vec<Entry> = (1..=10).map(|i| entry(i, 1)).collect();
            s.append(&all);
            s.sync();
            s.save_snapshot((8, 1), (6, 1), b"state", &all[6..]);
            s.append(&[entry(11, 2)]);
            s.sync();
        }
        let mut s = FileStorage::open(&dir, false).unwrap();
        let p = s.load().unwrap();
        assert_eq!(p.snapshot, Some((8, 1, b"state".to_vec())));
        assert_eq!((p.base_index, p.base_term), (6, 1));
        assert_eq!(p.entries.iter().map(|e| e.index).collect::<Vec<_>>(), vec![7, 8, 9, 10, 11]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_thread_reports_syncs_in_order() {
        let dir = temp_dir("wal");
        let (tx, rx) = std::sync::mpsc::channel();
        let mut s = WalStorage::open(&dir, false, Box::new(move |t, _| tx.send(t).unwrap())).unwrap();
        s.load().unwrap();
        s.append(&[entry(1, 1), entry(2, 1)]);
        assert!(s.sync_async(1));
        s.truncate_from(2);
        s.append(&[entry(2, 2)]);
        assert!(s.sync_async(2));
        let mut last = 0;
        while last < 2 {
            last = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        }
        drop(s);
        let mut f = FileStorage::open(&dir, false).unwrap();
        let p = f.load().unwrap();
        assert_eq!(p.entries.iter().map(|e| (e.index, e.term)).collect::<Vec<_>>(), vec![(1, 1), (2, 2)]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_damaged_vote_or_snapshot_stops_the_node() {
        for name in ["meta.bin", "snapshot.bin"] {
            let dir = temp_dir("damaged");
            {
                let mut s = FileStorage::open(&dir, false).unwrap();
                s.load().unwrap();
                s.save_meta(3, Some(1));
                let all: Vec<Entry> = (1..=6).map(|i| entry(i, 1)).collect();
                s.append(&all);
                s.sync();
                s.save_snapshot((4, 1), (4, 1), b"state", &all[4..]);
            }
            fs::write(dir.join(name), [1u8, 2, 3]).unwrap();
            let mut s = FileStorage::open(&dir, false).unwrap();
            assert!(s.load().is_err(), "{name}: starting with a default value would be silent data loss");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Every possible byte cut of a short WAL must yield exactly the complete
    /// records before that cut, then remain appendable. This tests recovery
    /// parsing; cutting previously fsynced bytes is not a supported disk fault.
    #[test]
    fn every_byte_boundary_of_a_torn_wal_recovers_an_appendable_prefix() {
        let dir = temp_dir("all-tail-cuts");
        let original = vec![entry(1, 1), entry(2, 1), entry(3, 2)];
        let mut boundaries = Vec::new();
        {
            let mut storage = FileStorage::open(&dir, false).unwrap();
            storage.load().unwrap();
            for record in &original {
                storage.append(std::slice::from_ref(record));
                storage.sync();
                boundaries.push(fs::metadata(dir.join("log.bin")).unwrap().len() as usize);
            }
        }
        let bytes = fs::read(dir.join("log.bin")).unwrap();
        for cut in 0..=bytes.len() {
            fs::write(dir.join("log.bin"), &bytes[..cut]).unwrap();
            let count = boundaries.iter().filter(|&&end| end <= cut).count();
            {
                let mut storage = FileStorage::open(&dir, false).unwrap();
                let restored = storage.load().unwrap();
                assert_eq!(restored.entries, original[..count], "cut at byte {cut}");
                assert_eq!(fs::metadata(dir.join("log.bin")).unwrap().len() as usize, if count == 0 { 0 } else { boundaries[count - 1] });
                storage.append(&[entry(count as u64 + 1, 3)]);
                storage.sync();
            }
            let mut storage = FileStorage::open(&dir, false).unwrap();
            assert_eq!(storage.load().unwrap().entries.len(), count + 1, "append after cut at {cut}");
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
