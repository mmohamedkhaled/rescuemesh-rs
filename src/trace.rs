//! Optional request observations. No wire-format changes and no blocking protocol writes.
//! Enable with RM_TRACE_DIR; sampling is identical on every process for a RequestId.
use crate::types::{ClientMsg, Frame, NodeReply, RequestId};
use serde_json::{json, Value};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc, OnceLock,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

enum Message {
    Event(Value),
    Flush(mpsc::SyncSender<()>),
}
struct Trace {
    tx: mpsc::SyncSender<Message>,
    dropped: Arc<AtomicU64>,
    sequence: AtomicU64,
    start: Instant,
    clock: String,
    host: String,
    process: String,
    node: Option<String>,
    permille: u64,
    exact: Option<String>,
}
static TRACE: OnceLock<Option<Trace>> = OnceLock::new();

fn wall_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_micros() as u64
}
fn sampled(id: RequestId, permille: u64, exact: Option<&str>) -> bool {
    if let Some(key) = exact {
        return key == format!("{}:{}", id.client, id.seq);
    }
    crate::util::mix(id.client ^ id.seq.rotate_left(32)) % 1000 < permille
}
fn instance() -> Option<&'static Trace> {
    TRACE
        .get_or_init(|| {
            let dir = PathBuf::from(std::env::var_os("RM_TRACE_DIR")?);
            if let Err(e) = std::fs::create_dir_all(&dir) {
                eprintln!("request trace disabled: {e}");
                return None;
            }
            let clock = format!("{}-{}", std::process::id(), wall_us());
            let permille = std::env::var("RM_TRACE_SAMPLE_PERMILLE").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(1).min(1000);
            let exact = std::env::var("RM_TRACE_REQUEST").ok();
            let (tx, rx) = mpsc::sync_channel(2048);
            let dropped = Arc::new(AtomicU64::new(0));
            let status = json!({"schema":1,"clock":clock,"sample_permille":permille,"exact_request":exact,
            "queue_capacity":2048,"segment_bytes":2097152,"segments":4});
            let loss = dropped.clone();
            let writer_clock = clock.clone();
            if let Err(e) = std::thread::Builder::new().name("request-trace".into()).spawn(move || writer(dir, writer_clock, rx, loss, status)) {
                eprintln!("request trace disabled: {e}");
                return None;
            }
            Some(Trace {
                tx,
                dropped,
                sequence: AtomicU64::new(0),
                start: Instant::now(),
                clock,
                host: std::env::var("HOSTNAME")
                    .or_else(|_| std::env::var("COMPUTERNAME"))
                    .or_else(|_| std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_owned()))
                    .unwrap_or_else(|_| "unknown".into()),
                process: std::env::current_exe().ok().and_then(|p| p.file_name().map(|v| v.to_string_lossy().into_owned())).unwrap_or_default(),
                node: std::env::var("RM_TRACE_NODE").ok(),
                permille,
                exact,
            })
        })
        .as_ref()
}
pub fn enabled() -> bool {
    instance().is_some()
}

/// Details are constructed only for sampled requests. Full application payloads are never recorded.
pub fn event(id: RequestId, stage: &'static str, details: impl FnOnce() -> Value) {
    let Some(t) = instance() else { return };
    if !sampled(id, t.permille, t.exact.as_deref()) {
        return;
    }
    let seq = t.sequence.fetch_add(1, Ordering::Relaxed);
    let value = json!({"schema":1,"request":format!("{}:{}",id.client,id.seq),"clock":t.clock,
        "seq":seq,"wall_us":wall_us(),"mono_ns":t.start.elapsed().as_nanos() as u64,
        "host":t.host,"process":t.process,"node":t.node,"stage":stage,"details":details()});
    if t.tx.try_send(Message::Event(value)).is_err() {
        t.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

/// Observation at the framed TCP boundary, including Take and TakeAck.
pub fn frame(frame: &Frame, stage: &'static str, details: impl FnOnce() -> Value) {
    if !enabled() {
        return;
    }
    let id = match frame {
        Frame::Client(ClientMsg::Request { id, .. }) | Frame::Reply(NodeReply::Response { id, .. }) => *id,
        Frame::Client(ClientMsg::Take { request, .. } | ClientMsg::NotTaken { request, .. }) | Frame::Reply(NodeReply::TakeAck { request }) => *request,
        _ => return,
    };
    event(id, stage, details);
}
pub fn encoded(bytes: &[u8], stage: &'static str, details: impl FnOnce() -> Value) {
    if enabled() {
        if let Ok(f) = bincode::deserialize::<Frame>(bytes) {
            frame(&f, stage, details);
        }
    }
}
/// A bounded barrier for short-lived CLI callers; false means events may remain buffered.
pub fn flush(timeout: Duration) -> bool {
    let Some(t) = instance() else { return true };
    let (tx, rx) = mpsc::sync_channel(1);
    t.tx.try_send(Message::Flush(tx)).is_ok() && rx.recv_timeout(timeout).is_ok()
}

fn writer(dir: PathBuf, clock: String, rx: mpsc::Receiver<Message>, dropped: Arc<AtomicU64>, mut status: Value) {
    let path = |n| dir.join(format!("{clock}.{n}.jsonl"));
    let mut out = match std::fs::File::create(path(0)) {
        Ok(f) => BufWriter::new(f),
        Err(e) => {
            eprintln!("request trace writer failed: {e}");
            return;
        }
    };
    let (mut bytes, mut written, mut errors, mut rotations) = (0u64, 0u64, 0u64, 0u64);
    let mut last = Instant::now();
    loop {
        let message = rx.recv_timeout(Duration::from_millis(200));
        let mut ack = None;
        match message {
            Ok(Message::Event(v)) => {
                if bytes >= 2_097_152 {
                    if out.flush().is_err() {
                        errors += 1;
                    }
                    let _ = std::fs::remove_file(path(3));
                    for n in (0..3).rev() {
                        if path(n).exists() && std::fs::rename(path(n), path(n + 1)).is_err() {
                            errors += 1;
                        }
                    }
                    match std::fs::File::create(path(0)) {
                        Ok(f) => out = BufWriter::new(f),
                        Err(_) => return,
                    }
                    bytes = 0;
                    rotations += 1;
                }
                let line = v.to_string();
                if writeln!(out, "{line}").is_ok() {
                    written += 1;
                    bytes += line.len() as u64 + 1;
                } else {
                    errors += 1;
                }
            }
            Ok(Message::Flush(tx)) => ack = Some(tx),
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
            Err(mpsc::RecvTimeoutError::Timeout) => (),
        }
        if last.elapsed() >= Duration::from_millis(200) || ack.is_some() {
            if out.flush().is_err() {
                errors += 1;
            }
            status["written"] = written.into();
            status["dropped"] = dropped.load(Ordering::Relaxed).into();
            status["write_errors"] = errors.into();
            status["rotations"] = rotations.into();
            status["retention_evictions"] = rotations.saturating_sub(3).into();
            status["updated_wall_us"] = wall_us().into();
            let temp = dir.join(format!("{clock}.status.tmp"));
            if std::fs::write(&temp, status.to_string()).and_then(|_| std::fs::rename(temp, dir.join(format!("{clock}.status.json")))).is_err() {
                errors += 1;
            }
            last = Instant::now();
            if let Some(tx) = ack {
                let _ = tx.send(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn writer_rotates_with_bounded_retention_and_exposes_loss() {
        let dir = std::env::temp_dir().join(format!("rescuemesh-trace-writer-{}-{}", std::process::id(), wall_us()));
        std::fs::create_dir_all(&dir).unwrap();
        let (tx, rx) = mpsc::sync_channel(4);
        let path = dir.clone();
        let handle = std::thread::spawn(move || writer(path, "writer-test".into(), rx, Arc::new(AtomicU64::new(7)), json!({})));
        let text = "x".repeat(65536);
        for seq in 0..200 {
            tx.send(Message::Event(json!({"seq":seq,"data":text}))).unwrap();
        }
        let (ack, done) = mpsc::sync_channel(1);
        tx.send(Message::Flush(ack)).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        let status: Value = serde_json::from_str(&std::fs::read_to_string(dir.join("writer-test.status.json")).unwrap()).unwrap();
        assert_eq!(status["written"], 200);
        assert_eq!(status["dropped"], 7);
        assert_eq!(status["write_errors"], 0);
        assert!(status["retention_evictions"].as_u64().unwrap() > 0);
        let segments: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().filter(|f| f.path().extension().is_some_and(|e| e == "jsonl")).collect();
        assert_eq!(segments.len(), 4);
        assert!(segments.iter().all(|f| f.metadata().unwrap().len() < 2_097_152 + 66000));
        let latest = std::fs::read_to_string(dir.join("writer-test.0.jsonl")).unwrap();
        assert_eq!(serde_json::from_str::<Value>(latest.lines().last().unwrap()).unwrap()["seq"], 199);
        drop(tx);
        handle.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn deterministic_sampling_is_shared_by_all_stages_and_preserves_large_ids() {
        let id = RequestId { client: u64::MAX, seq: 23 };
        assert!(!sampled(id, 0, None));
        assert!(sampled(id, 1000, None));
        assert!(sampled(id, 0, Some("18446744073709551615:23")));
        assert!(!sampled(id, 1000, Some("1:23")));
        let n = (0..10000).filter(|s| sampled(RequestId { client: 4, seq: *s }, 100, None)).count();
        assert!((800..1200).contains(&n));
    }
}
