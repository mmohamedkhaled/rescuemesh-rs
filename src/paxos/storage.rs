//! Durable state of the shared log: what each acceptor promised and accepted, the slots known
//! to be chosen, and the latest snapshot.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::{Ballot, Slot, Value};
use crate::util::fnv64;

/// One record of the log file. Replaying them in order rebuilds the acceptor state and the
/// chosen slots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record {
    /// This acceptor promised not to accept ballots below `ballot` for `slot`.
    Promise { slot: Slot, ballot: Ballot },
    /// This acceptor accepted `value` at `ballot` for `slot` (which also promises `ballot`).
    Accept { slot: Slot, ballot: Ballot, value: Value },
    /// `slot` is known to be chosen with `value`.
    Chosen { slot: Slot, value: Value },
    /// After a lost disk: refuse every ballot whose round is below this one.
    Floor { round: u64 },
}

/// Everything a node reads back when it starts.
#[derive(Clone, Debug, Default)]
pub struct Persisted {
    /// `(index, state-machine bytes)` of the latest snapshot.
    pub snapshot: Option<(Slot, Vec<u8>)>,
    /// Slots at or below `base` have no records.
    pub base: Slot,
    pub records: Vec<Record>,
}

pub trait Storage: Send {
    fn load(&mut self) -> io::Result<Persisted>;
    /// Buffered; durable only after `sync`.
    fn append(&mut self, rec: &Record);
    /// Replace the snapshot and rewrite the log so it holds exactly `keep`. Durable in one step.
    fn save_snapshot(&mut self, index: Slot, base: Slot, data: &[u8], keep: &[Record]);
    /// Make appended records durable. Returns the time spent, in microseconds.
    fn sync(&mut self) -> u64;
    /// Asynchronous storage: start a sync and return `true`; completion of `ticket` is
    /// reported later. Synchronous storage returns `false`.
    fn sync_async(&mut self, _ticket: u64) -> bool {
        false
    }
    /// Bytes currently held by the log.
    fn log_bytes(&self) -> u64;
}

/// The slot a record is about, if any.
pub fn record_slot(r: &Record) -> Option<Slot> {
    match r {
        Record::Promise { slot, .. } | Record::Accept { slot, .. } | Record::Chosen { slot, .. } => Some(*slot),
        Record::Floor { .. } => None,
    }
}

// ---------------------------------------------------------------------------
// In-memory storage
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemState {
    snapshot: Option<(Slot, Vec<u8>)>,
    base: Slot,
    records: Vec<Record>,
    async_mode: bool,
    /// Records that would survive a crash.
    synced: usize,
    /// Sync requests not yet completed: `(ticket, records covered)`.
    tickets: Vec<(u64, usize)>,
}

/// Storage that lives in memory. Cloning shares the same state, so a test can drop a node and
/// start a new one on the "same disk".
///
/// In asynchronous mode it models a disk with a write cache: appended records are lost by
/// `crash` unless their sync request was completed first. A snapshot is durable at once.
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
        self.0.lock().unwrap().tickets.iter().map(|t| t.0).collect()
    }

    /// The "disk" finishes every sync request up to `ticket`.
    pub fn complete(&self, ticket: u64) {
        let mut s = self.0.lock().unwrap();
        let done = s.tickets.iter().filter(|t| t.0 <= ticket).map(|t| t.1).max();
        s.tickets.retain(|t| t.0 > ticket);
        if let Some(n) = done {
            s.synced = s.synced.max(n);
        }
    }

    /// Power loss: everything not yet synced disappears.
    pub fn crash(&self) {
        let mut s = self.0.lock().unwrap();
        let keep = s.synced.min(s.records.len());
        s.records.truncate(keep);
        s.tickets.clear();
    }
}

impl Storage for MemStorage {
    fn load(&mut self) -> io::Result<Persisted> {
        let s = self.0.lock().unwrap();
        Ok(Persisted { snapshot: s.snapshot.clone(), base: s.base, records: s.records.clone() })
    }
    fn append(&mut self, rec: &Record) {
        self.0.lock().unwrap().records.push(rec.clone());
    }
    fn save_snapshot(&mut self, index: Slot, base: Slot, data: &[u8], keep: &[Record]) {
        let mut s = self.0.lock().unwrap();
        s.snapshot = Some((index, data.to_vec()));
        s.base = base;
        s.records = keep.to_vec();
        // The snapshot and the rewritten log are written durably in one step.
        s.synced = s.records.len();
        let n = s.synced;
        for t in &mut s.tickets {
            t.1 = t.1.min(n);
        }
    }
    fn sync(&mut self) -> u64 {
        let mut s = self.0.lock().unwrap();
        s.synced = s.records.len();
        0
    }
    fn sync_async(&mut self, ticket: u64) -> bool {
        let mut s = self.0.lock().unwrap();
        if !s.async_mode {
            return false;
        }
        let n = s.records.len();
        s.tickets.push((ticket, n));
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
struct SnapFile {
    index: Slot,
    base: Slot,
    data: Vec<u8>,
}

/// Files in one directory:
/// - `snapshot.bin` latest snapshot, replaced atomically
/// - `log.bin`      records of `[len u32][checksum u32][bincode Record]`
pub struct FileStorage {
    dir: PathBuf,
    log: File,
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

/// Append one record in the on-disk format.
pub fn encode_record(r: &Record, out: &mut Vec<u8>) {
    let body = bincode::serialize(r).expect("record serializes");
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&(fnv64(&body) as u32).to_le_bytes());
    out.extend_from_slice(&body);
}

/// Read records until the end or the first damaged one (a torn tail write). Returns the
/// records and the length of the valid prefix in bytes.
pub fn decode_records(bytes: &[u8]) -> (Vec<Record>, usize) {
    let mut pos = 0usize;
    let mut out = Vec::new();
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let sum = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let end = pos + 8 + len;
        if end > bytes.len() || fnv64(&bytes[pos + 8..end]) as u32 != sum {
            break;
        }
        match bincode::deserialize::<Record>(&bytes[pos + 8..end]) {
            Ok(r) => out.push(r),
            Err(_) => break,
        }
        pos = end;
    }
    (out, pos)
}

/// The last `last` records of a log file, with where each starts and its raw header and first
/// bytes, for the live view. Reads the whole file; call it off the event loop.
pub fn tail_records(path: &Path, last: usize) -> io::Result<(u64, u64, Vec<(u64, u32, u32, Vec<u8>, Record)>)> {
    let bytes = fs::read(path)?;
    let mut pos = 0usize;
    let mut count = 0u64;
    let mut tail = std::collections::VecDeque::new();
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let sum = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
        let end = pos + 8 + len;
        if end > bytes.len() || fnv64(&bytes[pos + 8..end]) as u32 != sum {
            break;
        }
        let Ok(r) = bincode::deserialize::<Record>(&bytes[pos + 8..end]) else { break };
        count += 1;
        tail.push_back((pos as u64, len as u32, sum, bytes[pos..end.min(pos + 72)].to_vec(), r));
        if tail.len() > last {
            tail.pop_front();
        }
        pos = end;
    }
    Ok((bytes.len() as u64, count, tail.into()))
}

/// Read a snapshot file: `(index, base, state-machine bytes)`.
pub fn decode_snapshot(bytes: &[u8]) -> io::Result<(Slot, Slot, Vec<u8>)> {
    let s: SnapFile = bincode::deserialize(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("snapshot.bin is damaged: {e}")))?;
    Ok((s.index, s.base, s.data))
}

impl FileStorage {
    pub fn open(dir: impl AsRef<Path>, fsync: bool) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let log = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("log.bin"))?;
        Ok(FileStorage { dir, log, len: 0, pending: Vec::new(), fsync })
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
        // A snapshot file that exists but cannot be read must stop the node: starting without it
        // would leave the slots it covers unknown.
        if let Some(bytes) = read_if_present(&self.dir.join("snapshot.bin"))? {
            let (index, base, data) = decode_snapshot(&bytes)?;
            p.base = base;
            p.snapshot = Some((index, data));
        }
        let mut bytes = Vec::new();
        self.log.seek(SeekFrom::Start(0))?;
        self.log.read_to_end(&mut bytes)?;
        let (records, valid) = decode_records(&bytes);
        self.log.set_len(valid as u64)?;
        self.log.seek(SeekFrom::End(0))?;
        self.len = valid as u64;
        // A crash between writing a snapshot and rewriting the log can leave records at or below
        // the new base; the snapshot covers them.
        let base = p.base;
        p.records = records.into_iter().filter(|r| record_slot(r).map_or(true, |s| s > base)).collect();
        Ok(p)
    }

    fn append(&mut self, rec: &Record) {
        let before = self.pending.len();
        encode_record(rec, &mut self.pending);
        self.len += (self.pending.len() - before) as u64;
    }

    fn save_snapshot(&mut self, index: Slot, base: Slot, data: &[u8], keep: &[Record]) {
        self.pending.clear();
        let bytes = bincode::serialize(&SnapFile { index, base, data: data.to_vec() }).expect("snapshot serializes");
        write_atomic(&self.dir, "snapshot.bin", &bytes, self.fsync).expect("snapshot write");
        let mut buf = Vec::new();
        for r in keep {
            encode_record(r, &mut buf);
        }
        write_atomic(&self.dir, "log.bin", &buf, self.fsync).expect("log rewrite");
        self.log = OpenOptions::new().read(true).write(true).open(self.dir.join("log.bin")).expect("log reopen");
        self.log.seek(SeekFrom::End(0)).expect("log seek");
        self.len = buf.len() as u64;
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
    Append(Record),
    Snapshot { index: Slot, base: Slot, data: Vec<u8>, keep: Vec<Record> },
    Sync(u64),
}

/// `FileStorage` driven by its own thread, so that a slow disk never blocks the node's event
/// loop. Operations are queued and executed in order. A sync request carries a ticket; when the
/// data is on disk the thread calls `on_synced(ticket, micros)`.
pub struct WalStorage {
    tx: std::sync::mpsc::Sender<WalOp>,
    loaded: Option<Persisted>,
    bytes: Arc<std::sync::atomic::AtomicU64>,
}

impl WalStorage {
    pub fn open(dir: impl AsRef<Path>, fsync: bool, on_synced: Box<dyn Fn(u64, u64) + Send>) -> io::Result<Self> {
        use std::sync::atomic::Ordering;
        let mut file = FileStorage::open(dir, fsync)?;
        let loaded = file.load()?;
        let bytes = Arc::new(std::sync::atomic::AtomicU64::new(file.log_bytes()));
        let (tx, rx) = std::sync::mpsc::channel::<WalOp>();
        let shared = bytes.clone();
        std::thread::Builder::new().name("paxos-writer".into()).spawn(move || {
            // If the disk fails, this thread panics and the whole process stops: a node without
            // its log would look alive but never vote.
            let _stop = AbortOnPanic;
            while let Ok(first) = rx.recv() {
                // Take everything queued so one fsync covers the whole batch (group commit).
                let mut ticket = None;
                let mut next = Some(first);
                while let Some(op) = next {
                    match op {
                        WalOp::Append(r) => file.append(&r),
                        WalOp::Snapshot { index, base, data, keep } => file.save_snapshot(index, base, &data, &keep),
                        WalOp::Sync(t) => ticket = Some(t),
                    }
                    next = rx.try_recv().ok();
                }
                shared.store(file.log_bytes(), Ordering::Relaxed);
                if let Some(t) = ticket {
                    let micros = file.sync().max(1);
                    on_synced(t, micros);
                }
            }
        })?;
        Ok(WalStorage { tx, loaded: Some(loaded), bytes })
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
    fn append(&mut self, rec: &Record) {
        let _ = self.tx.send(WalOp::Append(rec.clone()));
    }
    fn save_snapshot(&mut self, index: Slot, base: Slot, data: &[u8], keep: &[Record]) {
        let _ = self.tx.send(WalOp::Snapshot { index, base, data: data.to_vec(), keep: keep.to_vec() });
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
    use std::fs;
    use std::path::PathBuf;

    fn value(v: u64) -> Value {
        vec![Command { origin: 1, seq: v, ts_ms: 0, kind: CmdKind::Gc { before_ms: v } }]
    }
    fn b(round: u64, node: u8) -> Ballot {
        Ballot { round, node }
    }
    fn chosen(slot: Slot) -> Record {
        Record::Chosen { slot, value: value(slot) }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rescuemesh-paxos-{name}-{}-{}", std::process::id(), crate::util::now_us()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn file_storage_survives_reopen() {
        let dir = temp_dir("reopen");
        let recs = vec![
            Record::Promise { slot: 1, ballot: b(1, 2) },
            Record::Accept { slot: 1, ballot: b(1, 2), value: value(7) },
            Record::Chosen { slot: 1, value: value(7) },
            Record::Floor { round: 9 },
        ];
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            for r in &recs {
                s.append(r);
            }
            s.sync();
        }
        let mut s = FileStorage::open(&dir, false).unwrap();
        let p = s.load().unwrap();
        assert_eq!(p.records, recs);
        assert_eq!((p.base, p.snapshot), (0, None));
        // Appending after a reload continues the same log.
        s.append(&chosen(2));
        s.sync();
        let mut again = FileStorage::open(&dir, false).unwrap();
        assert_eq!(again.load().unwrap().records.len(), 5);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn torn_tail_is_discarded() {
        let dir = temp_dir("torn");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            s.append(&chosen(1));
            s.append(&chosen(2));
            s.sync();
        }
        let path = dir.join("log.bin");
        let mut bytes = fs::read(&path).unwrap();
        let good = bytes.len();
        bytes.extend_from_slice(&[40, 0, 0, 0, 1, 2, 3, 4, 9, 9, 9]);
        fs::write(&path, &bytes).unwrap();
        let mut s = FileStorage::open(&dir, false).unwrap();
        assert_eq!(s.load().unwrap().records, vec![chosen(1), chosen(2)]);
        assert_eq!(fs::metadata(&path).unwrap().len() as usize, good, "the damaged tail is cut off");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_rewrite_keeps_only_later_records() {
        let dir = temp_dir("snap");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            let all: Vec<Record> = (1..=10).map(chosen).collect();
            for r in &all {
                s.append(r);
            }
            s.sync();
            s.save_snapshot(8, 6, b"state", &all[6..]);
            s.append(&chosen(11));
            s.sync();
        }
        let mut s = FileStorage::open(&dir, false).unwrap();
        let p = s.load().unwrap();
        assert_eq!(p.snapshot, Some((8, b"state".to_vec())));
        assert_eq!(p.base, 6);
        assert_eq!(p.records, (7..=11).map(chosen).collect::<Vec<_>>());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_thread_reports_syncs_in_order() {
        let dir = temp_dir("wal");
        let (tx, rx) = std::sync::mpsc::channel();
        let mut s = WalStorage::open(&dir, false, Box::new(move |t, _| tx.send(t).unwrap())).unwrap();
        s.load().unwrap();
        s.append(&chosen(1));
        assert!(s.sync_async(1));
        s.save_snapshot(1, 1, b"x", &[]);
        s.append(&chosen(2));
        assert!(s.sync_async(2));
        let mut last = 0;
        while last < 2 {
            last = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        }
        drop(s);
        let mut f = FileStorage::open(&dir, false).unwrap();
        let p = f.load().unwrap();
        assert_eq!(p.snapshot, Some((1, b"x".to_vec())));
        assert_eq!(p.records, vec![chosen(2)]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_damaged_snapshot_stops_the_node() {
        let dir = temp_dir("damaged");
        {
            let mut s = FileStorage::open(&dir, false).unwrap();
            s.load().unwrap();
            s.save_snapshot(4, 4, b"state", &[]);
        }
        fs::write(dir.join("snapshot.bin"), [1u8, 2, 3]).unwrap();
        let mut s = FileStorage::open(&dir, false).unwrap();
        assert!(s.load().is_err(), "starting without the snapshot would number the log from 1");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn mem_storage_crash_loses_only_unsynced_records() {
        let disk = MemStorage::new_async();
        let mut s = disk.clone();
        s.append(&chosen(1));
        assert!(s.sync_async(1));
        disk.complete(1);
        s.append(&chosen(2));
        assert!(s.sync_async(2));
        assert_eq!(disk.pending_tickets(), vec![2]);
        disk.crash();
        assert_eq!(s.load().unwrap().records, vec![chosen(1)]);
        // A snapshot is durable at once.
        s.save_snapshot(1, 1, b"s", &[]);
        s.append(&chosen(2));
        disk.crash();
        let p = s.load().unwrap();
        assert_eq!((p.snapshot, p.base, p.records), (Some((1, b"s".to_vec())), 1, vec![]));
    }

    /// Every possible byte cut of a short WAL must yield exactly the complete
    /// records before that cut, then remain appendable. This tests recovery
    /// parsing; cutting previously fsynced bytes is not a supported disk fault.
    #[test]
    fn every_byte_boundary_of_a_torn_wal_recovers_an_appendable_prefix() {
        let dir = temp_dir("all-tail-cuts");
        let original = vec![chosen(1), chosen(2), chosen(3)];
        let mut boundaries = Vec::new();
        {
            let mut storage = FileStorage::open(&dir, false).unwrap();
            storage.load().unwrap();
            for record in &original {
                storage.append(record);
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
                assert_eq!(restored.records, original[..count], "cut at byte {cut}");
                assert_eq!(fs::metadata(dir.join("log.bin")).unwrap().len() as usize, if count == 0 { 0 } else { boundaries[count - 1] });
                storage.append(&chosen(count as u64 + 1));
                storage.sync();
            }
            let mut storage = FileStorage::open(&dir, false).unwrap();
            assert_eq!(storage.load().unwrap().records.len(), count + 1, "append after cut at {cut}");
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
