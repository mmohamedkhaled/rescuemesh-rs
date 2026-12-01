//! The TCP peer link (design log D102): the contract's promises over real sockets on 127.0.0.1, and
//! what the link does when a connection breaks, stalls or carries garbage.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rescuemesh::net::{encode, read_frame, write_frame};
use rescuemesh::peer::link::{deliver_len, LinkTimers};
use rescuemesh::peer::msg::{Body, Envelope, IncidentAck, MsgIds, P2pFrame, PeerId};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::{AdminReq, Category, ClientMsg, Frame, Incident, IncidentChange, IncidentOutcome, IncidentSpec, IncidentStatus, Plan, RequestId};
use rescuemesh::util::{Clock, SplitMix64};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type Log = Vec<(u64, LinkEvent)>;

/// Short times, so each test runs in about a second. The wire budget is 200 + 500 + 500 ms, inside
/// the 4 s between give-up and forgetting.
fn fast() -> TcpConfig {
    TcpConfig {
        timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 },
        connect_timeout_ms: 200,
        backoff_first_ms: 50,
        backoff_max_ms: 200,
        idle_ms: 300,
        stall_ms: 500,
        queue_age_ms: 200,
        inbox_age_ms: 500,
        ..TcpConfig::default()
    }
}

/// A link listening on a port of its own, polled once so that it is ready to send.
async fn bound(cfg: TcpConfig, clock: &Clock) -> TcpLinks {
    let mut link = TcpLinks::start(Some("127.0.0.1:0"), cfg).await.expect("bind a port");
    assert!(link.poll(clock.ms()).is_empty());
    link
}

fn env(ids: &mut MsgIds, from: PeerId, to: PeerId) -> Envelope {
    let ack = IncidentAck { incident: RequestId { client: from, seq: 1 }, by: from, version: 1 };
    Envelope { id: ids.fresh(), from, to, hops: 0, created_ms: 0, body: Body::IncidentAck(ack) }
}

/// An envelope of about 30 KiB, to fill socket buffers quickly.
fn big_env(ids: &mut MsgIds, from: PeerId, to: PeerId) -> Envelope {
    let id = RequestId { client: from, seq: 1 };
    let spec = IncidentSpec { reporter: from, category: Category::Flooding, zone: 3, severity: 4, created_ms: 0, ttl_ms: 600_000 };
    let plan = Plan { route: vec![0; 15_000], ..Plan::default() };
    let outcome = IncidentOutcome { worker: 1, attempt: 1, plan };
    let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Planned }, changed_at: 1, outcome: Some(outcome) };
    let e = Envelope { body: Body::Summary(change), ..env(ids, from, to) };
    assert!((25 << 10..=40 << 10).contains(&deliver_len(&e)), "a big envelope is 25-40 KiB, not {}", deliver_len(&e));
    e
}

fn out(addr: &str, env: &Envelope) -> Outgoing {
    Outgoing { addr: addr.to_string(), env: env.clone() }
}

/// Polls every link every 2 ms for `ms` milliseconds: each link's events, with the time of the poll
/// that returned them.
async fn drive(links: &mut [&mut TcpLinks], clock: &Clock, ms: u64) -> Vec<Log> {
    let mut logs = vec![Vec::new(); links.len()];
    let end = clock.ms() + ms;
    loop {
        let now = clock.ms();
        for (link, log) in links.iter_mut().zip(logs.iter_mut()) {
            log.extend(link.poll(now).into_iter().map(|ev| (now, ev)));
        }
        if now >= end {
            return logs;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn events(log: &Log) -> Vec<LinkEvent> {
    log.iter().map(|(_, ev)| ev.clone()).collect()
}

fn received(log: &Log) -> usize {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::Received(_))).count()
}

fn delivered(log: &Log) -> usize {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::Delivered { .. })).count()
}

fn gave_up(log: &Log) -> Vec<u64> {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::GaveUp(_))).map(|(t, _)| *t).collect()
}

async fn raw_write(s: &mut TcpStream, bytes: &[u8]) {
    write_frame(s, bytes).await.expect("write");
    s.flush().await.expect("flush");
}

/// True if the other side closes the connection within 1 s. Bytes it sent first (an `Ack`) are skipped.
async fn closed_by_peer(s: &mut TcpStream) -> bool {
    let mut buf = [0u8; 4096];
    let end = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        match tokio::time::timeout_at(end, s.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return true,
            Ok(Ok(_)) => continue,
            Err(_) => return false,
        }
    }
}

/// One send from 1 at A to 2 at B: is it delivered? Its ID (incarnation 99) is one no test sends
/// otherwise, so B cannot take it for a copy.
async fn a_send_still_arrives(b: &mut TcpLinks, clock: &Clock) {
    let mut a = bound(fast(), clock).await;
    a.add_peer(1);
    let e = env(&mut MsgIds::new(1, 99), 1, 2);
    a.send(out(b.addr().unwrap(), &e));
    let logs = drive(&mut [&mut a, b], clock, 300).await;
    assert_eq!(events(&logs[0]), vec![LinkEvent::Delivered { from: 1, to: 2, id: e.id }]);
    assert_eq!(events(&logs[1]), vec![LinkEvent::Received(e)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_envelope_crosses_real_sockets_and_is_acknowledged() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let e = env(&mut MsgIds::new(1, 1), 1, 2);
    a.send(out(b.addr().unwrap(), &e));
    let logs = drive(&mut [&mut a, &mut b], &clock, 300).await;
    assert_eq!(events(&logs[1]), vec![LinkEvent::Received(e.clone())]);
    assert_eq!(events(&logs[0]), vec![LinkEvent::Delivered { from: 1, to: 2, id: e.id }]);
    let (ca, cb) = (a.counters(), b.counters());
    assert_eq!((ca.connects, cb.accepted), (1, 1));
    assert!(ca.delivers_out >= 1 && cb.acks_out >= 1, "{ca:?} {cb:?}");
    assert_eq!(ca.bytes_out, ca.delivers_out * (deliver_len(&e) as u64 + 4), "bytes counted with the length prefix");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_sends_to_one_address_share_one_connection() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    b.add_peer(3);
    let mut ids = MsgIds::new(1, 1);
    for i in 0..100 {
        a.send(out(b.addr().unwrap(), &env(&mut ids, 1, 2 + i % 2)));
    }
    let logs = drive(&mut [&mut a, &mut b], &clock, 500).await;
    assert_eq!((delivered(&logs[0]), received(&logs[1])), (100, 100));
    assert_eq!(a.counters().connects, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_envelope_is_never_received_over_tcp() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let mut e = env(&mut MsgIds::new(1, 1), 1, 2);
    e.id.incarnation = 0;
    let sent = clock.ms();
    a.send(out(b.addr().unwrap(), &e));
    let logs = drive(&mut [&mut a, &mut b], &clock, 1_400).await;
    assert_eq!(received(&logs[1]), 0);
    assert!(b.counters().link.refused >= 1);
    let ends = gave_up(&logs[0]);
    assert_eq!(ends.len(), 1, "{:?}", logs[0]);
    assert!((sent + 950..=sent + 1_300).contains(&ends[0]), "gave up at {} after a send at {sent}", ends[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversized_frame_closes_the_connection_without_reading_it() {
    let clock = Clock::new();
    let mut b = bound(fast(), &clock).await;
    b.add_peer(2);
    let mut s = TcpStream::connect(b.addr().unwrap()).await.unwrap();
    s.write_u32(100_000).await.unwrap();
    s.flush().await.unwrap();
    assert!(closed_by_peer(&mut s).await, "the link closes a connection that announces 100 000 bytes");
    assert_eq!(b.counters().too_large_frames, 1);
    a_send_still_arrives(&mut b, &clock).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn garbage_or_a_non_p2p_frame_closes_only_that_connection() {
    let clock = Clock::new();
    let mut b = bound(fast(), &clock).await;
    b.add_peer(2);
    let mut garbage = TcpStream::connect(b.addr().unwrap()).await.unwrap();
    raw_write(&mut garbage, &[0xff; 16]).await;
    assert!(closed_by_peer(&mut garbage).await);
    let mut client = TcpStream::connect(b.addr().unwrap()).await.unwrap();
    raw_write(&mut client, &encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)))).await;
    assert!(closed_by_peer(&mut client).await);
    assert_eq!(b.counters().bad_frames, 2);
    a_send_still_arrives(&mut b, &clock).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_sent_twice_is_received_once_and_acked_twice() {
    let clock = Clock::new();
    let mut b = bound(fast(), &clock).await;
    b.add_peer(2);
    let e = env(&mut MsgIds::new(1, 1), 1, 2);
    let mut s = TcpStream::connect(b.addr().unwrap()).await.unwrap();
    let deliver = encode(&Frame::P2p(P2pFrame::Deliver(e.clone())));
    raw_write(&mut s, &deliver).await;
    raw_write(&mut s, &deliver).await;
    let logs = drive(&mut [&mut b], &clock, 200).await;
    assert_eq!(events(&logs[0]), vec![LinkEvent::Received(e.clone())]);
    for _ in 0..2 {
        let bytes = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut s)).await.expect("an Ack within 1 s").expect("a frame");
        let Ok(Frame::P2p(ack)) = bincode::deserialize::<Frame>(&bytes) else { panic!("a P2P frame") };
        assert_eq!(ack, P2pFrame::Ack { from: 2, to: 1, id: e.id });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_id_to_two_peers_behind_one_address_reaches_both() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    b.add_peer(3);
    let to_2 = env(&mut MsgIds::new(1, 1), 1, 2);
    let to_3 = Envelope { to: 3, ..to_2.clone() };
    a.send(out(b.addr().unwrap(), &to_2));
    a.send(out(b.addr().unwrap(), &to_3));
    let logs = drive(&mut [&mut a, &mut b], &clock, 300).await;
    assert_eq!((received(&logs[1]), delivered(&logs[0])), (2, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handed_over_connection_works_like_an_accepted_one() {
    let clock = Clock::new();
    let mut b = TcpLinks::start(None, fast()).await.unwrap();
    assert!(b.addr().is_none());
    b.add_peer(2);
    b.poll(clock.ms());
    // Another listener, as `ClientHost` will be: the first connection is passed on after its first
    // frame was read, the second untouched.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let acceptor = b.acceptor();
    tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let bytes = read_frame(&mut first).await.unwrap();
        let Ok(Frame::P2p(f)) = bincode::deserialize::<Frame>(&bytes) else { panic!("a P2P frame") };
        let (rd, wr) = first.into_split();
        acceptor.adopt_after(rd, wr, f);
        let (second, _) = listener.accept().await.unwrap();
        acceptor.adopt(second);
    });
    // The first sender is a raw socket that sends its `Deliver` once and never again: only the frame
    // the other listener read and handed over can be received and acknowledged.
    let e1 = env(&mut MsgIds::new(1, 1), 1, 2);
    let mut raw = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut raw, &encode(&Frame::P2p(P2pFrame::Deliver(e1.clone())))).await;
    let first = drive(&mut [&mut b], &clock, 300).await;
    assert_eq!(events(&first[0]), vec![LinkEvent::Received(e1.clone())]);
    let bytes = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut raw)).await.expect("an Ack within 1 s").expect("a frame");
    let Ok(Frame::P2p(ack)) = bincode::deserialize::<Frame>(&bytes) else { panic!("a P2P frame") };
    assert_eq!(ack, P2pFrame::Ack { from: 2, to: 1, id: e1.id }, "the Ack goes back on the handed-over connection");
    let mut a2 = bound(fast(), &clock).await;
    a2.add_peer(3);
    let e3 = env(&mut MsgIds::new(3, 1), 3, 2);
    a2.send(out(&addr, &e3));
    let second = drive(&mut [&mut a2, &mut b], &clock, 300).await;
    assert_eq!(events(&second[1]), vec![LinkEvent::Received(e3.clone())]);
    assert_eq!(events(&second[0]), vec![LinkEvent::Delivered { from: 3, to: 2, id: e3.id }]);
    let c = b.counters();
    assert_eq!((c.adopted, c.accepted), (2, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_link_frees_its_port_and_stops_its_tasks() {
    let clock = Clock::new();
    let mut b = bound(fast(), &clock).await;
    b.add_peer(2);
    let addr = b.addr().unwrap().to_string();
    let e = env(&mut MsgIds::new(1, 1), 1, 2);
    let deliver = encode(&Frame::P2p(P2pFrame::Deliver(e.clone())));
    let mut s = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut s, &deliver).await;
    let logs = drive(&mut [&mut b], &clock, 200).await;
    assert_eq!(events(&logs[0]), vec![LinkEvent::Received(e.clone())]);
    drop(b);
    // The restarted process binds the same port.
    let started = Instant::now();
    let mut again = loop {
        match TcpLinks::start(Some(&addr), fast()).await {
            Ok(link) => break link,
            Err(err) => {
                assert!(started.elapsed() < Duration::from_secs(1), "the port is still taken after 1 s: {err}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    again.add_peer(2);
    again.poll(clock.ms());
    assert!(closed_by_peer(&mut s).await, "the old process's connection is closed");
    let mut s = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut s, &deliver).await;
    let logs = drive(&mut [&mut again], &clock, 200).await;
    assert_eq!(events(&logs[0]), vec![LinkEvent::Received(e)], "a new process received it again");
    a_send_still_arrives(&mut again, &clock).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_settings() {
    let refused = |cfg: TcpConfig| async move { TcpLinks::start(None, cfg).await.err().map(|e| e.kind()) };
    let d = TcpConfig::default();
    let timers = d.timers;
    let cases = [
        TcpConfig { stall_ms: 20_000, ..d },
        TcpConfig { timers: LinkTimers { first_resend_ms: 0, ..timers }, ..d },
        TcpConfig { timers: LinkTimers { remember_ms: 1_000, ..timers }, ..d },
        TcpConfig { backoff_first_ms: 2_000, ..d },
        TcpConfig { connect_timeout_ms: 0, ..d },
        TcpConfig { backoff_first_ms: 0, ..d },
        TcpConfig { idle_ms: 0, ..d },
        TcpConfig { stall_ms: 0, ..d },
        TcpConfig { queue_age_ms: 0, ..d },
        TcpConfig { inbox_age_ms: 0, ..d },
        TcpConfig { queue_len: 0, ..d },
        TcpConfig { inbox_len: 0, ..d },
        TcpConfig { max_links: 0, ..d },
    ];
    for cfg in cases {
        assert_eq!(refused(cfg).await, Some(ErrorKind::InvalidInput), "{cfg:?}");
    }
    assert_eq!(refused(d).await, None, "the defaults start");
    assert_eq!(timers.remember_ms, 30_000, "TCP remembers for 30 s (D102)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_can_be_driven_from_a_plain_thread() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let (addr, e) = (b.addr().unwrap().to_string(), env(&mut MsgIds::new(1, 1), 1, 2));
    let thread = std::thread::spawn(move || {
        let mut log = Vec::new();
        a.send(out(&addr, &e));
        let end = Instant::now() + Duration::from_millis(500);
        while Instant::now() < end {
            log.extend(a.poll(clock.ms()));
            std::thread::sleep(Duration::from_millis(2));
        }
        log
    });
    let logs = drive(&mut [&mut b], &clock, 600).await;
    let log = thread.join().expect("the thread did not panic");
    assert_eq!(log.len(), 1);
    assert!(matches!(log[0], LinkEvent::Delivered { from: 1, to: 2, .. }), "{log:?}");
    assert_eq!(received(&logs[0]), 1);
}

#[test]
fn dropping_a_link_after_its_runtime_is_gone_does_not_panic() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let mut a = rt.block_on(TcpLinks::start(Some("127.0.0.1:0"), fast())).unwrap();
    a.add_peer(1);
    a.poll(1);
    a.send(out("127.0.0.1:9", &env(&mut MsgIds::new(1, 1), 1, 2)));
    drop(rt);
    drop(a);
}

// ---------------------------------------------------------------------------
// Failures: backoff, idle close, and the wire budget
// ---------------------------------------------------------------------------

/// A TCP proxy in front of a listener, for what a real network does to a connection. Bytes it holds
/// stand for bytes held up in the network or in the sender's kernel. They are thrown away if the sender
/// resets the connection, and still delivered if the sender closes it normally. Bytes that already
/// reached the receiver's kernel are another case: see `a_copy_held_back_by_a_full_inbox_*`.
struct Proxy {
    addr: String,
    ctl: Arc<ProxyCtl>,
}

#[derive(Default)]
struct ProxyCtl {
    hold_ms: AtomicU64,
    resets: AtomicU64,
    eofs: AtomicU64,
    /// Raised by `cut`: every connection older than this generation is reset.
    cuts: AtomicU64,
    cut_now: tokio::sync::Notify,
    /// While `Instant::now()` is before this, a new connection is reset as soon as it is accepted.
    refuse_until: std::sync::Mutex<Option<tokio::time::Instant>>,
}

impl Proxy {
    async fn start(target: &str) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let ctl = Arc::new(ProxyCtl::default());
        let (c, target) = (ctl.clone(), target.to_string());
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.unwrap();
                // A reset, not a normal close, whenever the proxy drops the client's side.
                let _ = client.set_zero_linger();
                let refusing = c.refuse_until.lock().unwrap().is_some_and(|until| tokio::time::Instant::now() < until);
                if refusing {
                    drop(client);
                    continue;
                }
                tokio::spawn(forward(client, target.clone(), c.clone()));
            }
        });
        Proxy { addr, ctl }
    }

    /// Reset every connection open now, as a network failure would.
    fn cut(&self) {
        self.ctl.cuts.fetch_add(1, Ordering::Relaxed);
        self.ctl.cut_now.notify_waiters();
    }

    /// For `ms`, reset every new connection as soon as it is accepted.
    fn refuse(&self, ms: u64) {
        *self.ctl.refuse_until.lock().unwrap() = Some(tokio::time::Instant::now() + Duration::from_millis(ms));
    }

    fn addr(&self) -> String {
        self.addr.clone()
    }

    /// Hold every byte from a client this long before passing it on (0: pass at once).
    fn hold(&self, ms: u64) {
        self.ctl.hold_ms.store(ms, Ordering::Relaxed);
    }

    fn resets(&self) -> u64 {
        self.ctl.resets.load(Ordering::Relaxed)
    }

    fn eofs(&self) -> u64 {
        self.ctl.eofs.load(Ordering::Relaxed)
    }
}

async fn forward(client: TcpStream, target: String, ctl: Arc<ProxyCtl>) {
    let Ok(server) = TcpStream::connect(&target).await else { return };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let back = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
    });
    let (held_tx, mut held) = tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
    let ahead = tokio::spawn(async move {
        while let Some((due, bytes)) = held.recv().await {
            tokio::time::sleep_until(due).await;
            if to_server.write_all(&bytes).await.is_err() {
                return;
            }
        }
        let _ = to_server.shutdown().await;
    });
    let mut buf = vec![0u8; 64 << 10];
    let generation = ctl.cuts.load(Ordering::Relaxed);
    loop {
        let read = tokio::select! {
            r = from_client.read(&mut buf) => r,
            _ = ctl.cut_now.notified() => Err(std::io::ErrorKind::ConnectionReset.into()),
        };
        let read = if ctl.cuts.load(Ordering::Relaxed) != generation { Err(std::io::ErrorKind::ConnectionReset.into()) } else { read };
        match read {
            Ok(0) => {
                ctl.eofs.fetch_add(1, Ordering::Relaxed);
                drop(held_tx);
                return;
            }
            Ok(n) => {
                let due = tokio::time::Instant::now() + Duration::from_millis(ctl.hold_ms.load(Ordering::Relaxed));
                let _ = held_tx.send((due, buf[..n].to_vec()));
            }
            Err(_) => {
                ctl.resets.fetch_add(1, Ordering::Relaxed);
                ahead.abort();
                back.abort();
                return;
            }
        }
    }
}

/// An address nobody listens on: a port just bound and released.
async fn dead_addr() -> String {
    TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string()
}

/// A listener that accepts and keeps every connection, reading `chunk` bytes every 20 ms (0: never),
/// and never answering.
async fn sink(chunk: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; chunk.max(1)];
                loop {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    if chunk > 0 && matches!(s.read(&mut buf).await, Ok(0) | Err(_)) {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_connection_closes_and_the_next_send_reopens_it() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let mut ids = MsgIds::new(1, 1);
    a.send(out(b.addr().unwrap(), &env(&mut ids, 1, 2)));
    let first = drive(&mut [&mut a, &mut b], &clock, 200).await;
    drive(&mut [&mut a, &mut b], &clock, 600).await;
    a.send(out(b.addr().unwrap(), &env(&mut ids, 1, 2)));
    let second = drive(&mut [&mut a, &mut b], &clock, 200).await;
    assert_eq!((delivered(&first[0]), delivered(&second[0])), (1, 1));
    let c = a.counters();
    assert!(c.closed_idle >= 1, "{c:?}");
    assert_eq!(c.connects, 2, "{c:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    a.add_peer(1);
    let addr = dead_addr().await;
    let mut ids = MsgIds::new(1, 1);
    // A new send every 10 ms for 1 s, so frames reach the dead address all the time: only the backoff
    // keeps the connects few.
    let first_sent = clock.ms();
    let mut logs = Vec::new();
    for _ in 0..100 {
        a.send(out(&addr, &env(&mut ids, 1, 2)));
        logs.extend(drive(&mut [&mut a], &clock, 10).await.remove(0));
    }
    logs.extend(drive(&mut [&mut a], &clock, 1_300).await.remove(0));
    let ends = gave_up(&logs);
    assert_eq!(ends.len(), 100);
    assert!((first_sent + 950..=first_sent + 1_300).contains(&ends[0]), "the first gave up at {} after a send at {first_sent}", ends[0]);
    let c = a.counters();
    assert!((1..=15).contains(&c.connect_failed), "connects backed off: {c:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receiver_that_starts_late_still_gets_the_envelope() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    a.add_peer(1);
    let addr = dead_addr().await;
    a.send(out(&addr, &env(&mut MsgIds::new(1, 1), 1, 2)));
    let early = drive(&mut [&mut a], &clock, 300).await;
    let mut b = TcpLinks::start(Some(&addr), fast()).await.unwrap();
    b.add_peer(2);
    b.poll(clock.ms());
    let late = drive(&mut [&mut a, &mut b], &clock, 650).await;
    assert!(early[0].is_empty());
    assert_eq!((delivered(&late[0]), received(&late[1])), (1, 1), "{:?}", late[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_connection_is_aborted_and_its_frames_never_arrive_late() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let proxy = Proxy::start(b.addr().unwrap()).await;
    proxy.hold(2_000);
    a.send(out(&proxy.addr(), &env(&mut MsgIds::new(1, 1), 1, 2)));
    let logs = drive(&mut [&mut a, &mut b], &clock, 3_000).await;
    assert_eq!(gave_up(&logs[0]).len(), 1);
    assert_eq!(received(&logs[1]), 0, "a frame held past the stall limit was delivered late");
    assert!(a.counters().aborted_stalled >= 1, "{:?}", a.counters());
    assert!(proxy.resets() >= 1);
    assert_eq!(proxy.eofs(), 0, "every outgoing close is a reset");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_poll_drops_stale_arrivals() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    a.send(out(b.addr().unwrap(), &env(&mut MsgIds::new(1, 1), 1, 2)));
    let before = drive(&mut [&mut a], &clock, 700).await;
    let after = drive(&mut [&mut a, &mut b], &clock, 500).await;
    assert!(b.counters().dropped_stale_inbox >= 1, "{:?}", b.counters());
    assert_eq!(received(&after[1]), 1);
    assert_eq!(delivered(&before[0]) + delivered(&after[0]), 1);
}

/// A receiver whose inbox is full must keep reading its sockets. Otherwise a copy waits in its kernel
/// buffer, where no limit of the wire budget counts it, and is `Received` a second time once the
/// receiver has forgotten the first (found in review). B's idle limit (2 x 5 s) keeps its connection
/// open through the stall.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_held_back_by_a_full_inbox_is_not_received_twice() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    let mut b = bound(TcpConfig { inbox_len: 1, idle_ms: 5_000, ..fast() }, &clock).await;
    a.add_peer(1);
    b.add_peer(2);
    a.send(out(b.addr().unwrap(), &env(&mut MsgIds::new(1, 1), 1, 2)));
    // A alone: its copies at 0, 50, 150 and 350 ms reach B, which does not poll.
    let mut a_log = drive(&mut [&mut a], &clock, 400).await.remove(0);
    let now = clock.ms();
    let first: Log = b.poll(now).into_iter().map(|ev| (now, ev)).collect();
    // B's driver stalls for longer than its memory (5 s) while A runs on.
    a_log.extend(drive(&mut [&mut a], &clock, 6_000).await.remove(0));
    let after = drive(&mut [&mut b], &clock, 1_000).await.remove(0);
    assert_eq!(received(&first) + received(&after), 1, "one receiver got the same envelope twice: {after:?}");
    assert_eq!(delivered(&a_log), 1);
    assert!(b.counters().dropped_inbox_full >= 1, "{:?}", b.counters());
}

/// Steady traffic on one healthy connection for three times the stall limit. Each `Ack` clears its
/// `Deliver` from the connection's unacknowledged list, so the connection is never taken for stalled
/// (found in review: no test caught a broken clearing).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_healthy_connection_is_never_taken_for_stalled() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let mut ids = MsgIds::new(1, 1);
    let mut a_log = Vec::new();
    for _ in 0..75 {
        a.send(out(b.addr().unwrap(), &env(&mut ids, 1, 2)));
        a_log.extend(drive(&mut [&mut a, &mut b], &clock, 20).await.remove(0));
    }
    a_log.extend(drive(&mut [&mut a, &mut b], &clock, 300).await.remove(0));
    assert_eq!(delivered(&a_log), 75);
    let c = a.counters();
    assert_eq!((c.aborted_stalled, c.connects), (0, 1), "{c:?}");
}

/// Sends 500 big envelopes to `addr` and polls for 1.5 s: the events, and the slowest call.
async fn flood(a: &mut TcpLinks, clock: &Clock, addr: &str) -> (Log, Duration) {
    let mut ids = MsgIds::new(1, 1);
    let mut slowest = Duration::ZERO;
    for _ in 0..500 {
        let e = big_env(&mut ids, 1, 2);
        let t = Instant::now();
        a.send(out(addr, &e));
        slowest = slowest.max(t.elapsed());
    }
    let mut log = Vec::new();
    let end = clock.ms() + 1_500;
    while clock.ms() < end {
        let t = Instant::now();
        let now = clock.ms();
        log.extend(a.poll(now).into_iter().map(|ev| (now, ev)));
        slowest = slowest.max(t.elapsed());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    (log, slowest)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receiver_that_never_reads_cannot_block_the_sender() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    a.add_peer(1);
    let (log, slowest) = flood(&mut a, &clock, &sink(0).await).await;
    // A sender that blocked would wait at least the stall limit (500 ms here). The bound sits well
    // below that but above a scheduling pause on a busy machine: at 100 ms it failed once in a full
    // `cargo test --release` run, with every suite's threads competing.
    assert!(slowest < Duration::from_millis(250), "a call took {slowest:?}");
    let c = a.counters();
    assert!(c.aborted_stalled + c.write_failed >= 1, "{c:?}");
    assert_eq!(gave_up(&log).len(), 500);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_that_waited_too_long_in_its_queue_is_dropped() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    a.add_peer(1);
    // Read fast enough that the writer keeps moving (a socket is writable again only once much of its
    // buffer is free), slow enough that frames wait in the queue past `queue_age_ms`.
    let (log, _) = flood(&mut a, &clock, &sink(256 << 10).await).await;
    let c = a.counters();
    assert!(c.dropped_stale_queue >= 1, "{c:?}");
    assert_eq!(gave_up(&log).len(), 500);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_address_gives_up_without_panicking() {
    let clock = Clock::new();
    let mut a = bound(fast(), &clock).await;
    a.add_peer(1);
    let mut ids = MsgIds::new(1, 1);
    for addr in ["not-an-address", "127.0.0.1:99999", ""] {
        a.send(out(addr, &env(&mut ids, 1, 2)));
    }
    let logs = drive(&mut [&mut a], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[0]).len(), 3);
    assert!(a.counters().connect_failed >= 3, "{:?}", a.counters());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_addresses_than_max_links_are_dropped_not_grown() {
    let clock = Clock::new();
    let mut a = bound(TcpConfig { max_links: 4, ..fast() }, &clock).await;
    a.add_peer(1);
    let mut ids = MsgIds::new(1, 1);
    for _ in 0..10 {
        let addr = dead_addr().await;
        a.send(out(&addr, &env(&mut ids, 1, 2)));
    }
    let logs = drive(&mut [&mut a], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[0]).len(), 10);
    assert!(a.counters().dropped_no_link >= 1, "{:?}", a.counters());
}

// ---------------------------------------------------------------------------
// The invariant under random breaks, and a burst
// ---------------------------------------------------------------------------

/// `(from, to, id)` of a send.
type SendKey = (PeerId, PeerId, rescuemesh::peer::msg::MsgId);

/// How often each fault happened over a run, so the test knows it tested something.
#[derive(Default, Debug)]
struct Coverage {
    cuts: u64,
    stall_aborts: u64,
    refusals: u64,
    restarts: u64,
}

/// One seeded run: four links, each with two peers and a proxy in front of it. For 3 s the proxies cut,
/// stall and refuse connections and links restart; then 2 s of quiet, with sends until 4 s.
async fn chaos_run(seed: u64, cov: &mut Coverage) {
    const LINKS: usize = 4;
    let peers = |i: usize| [10 * i as PeerId + 1, 10 * i as PeerId + 2];
    let clock = Clock::new();
    let mut rng = SplitMix64::new(seed);
    let mut links = Vec::new();
    for i in 0..LINKS {
        let mut link = bound(fast(), &clock).await;
        for p in peers(i) {
            link.add_peer(p);
        }
        links.push(link);
    }
    let addrs: Vec<String> = links.iter().map(|l| l.addr().unwrap().to_string()).collect();
    let mut proxies = Vec::new();
    for a in &addrs {
        proxies.push(Proxy::start(a).await);
    }
    let mut incarnation = [1u64; LINKS];
    let mut ids: BTreeMap<PeerId, MsgIds> = (0..LINKS).flat_map(peers).map(|p| (p, MsgIds::new(p, 1))).collect();
    // What each incarnation of each link sent (with when), how each send ended, and what it received.
    let mut sends: BTreeMap<(usize, u64, SendKey), u64> = BTreeMap::new();
    let mut endings: BTreeMap<(usize, u64, SendKey), Vec<bool>> = BTreeMap::new();
    let mut received: BTreeMap<(usize, u64, SendKey), u32> = BTreeMap::new();
    let mut unhold_at = [None::<u64>; LINKS];
    let start = clock.ms();
    let (mut next_send, mut next_fault) = (0, 100);
    loop {
        let t = clock.ms() - start;
        for (i, link) in links.iter_mut().enumerate() {
            for ev in link.poll(clock.ms()) {
                match ev {
                    LinkEvent::Received(e) => *received.entry((i, incarnation[i], (e.from, e.to, e.id))).or_default() += 1,
                    LinkEvent::Delivered { from, to, id } => endings.entry((i, incarnation[i], (from, to, id))).or_default().push(true),
                    LinkEvent::GaveUp(e) => endings.entry((i, incarnation[i], (e.from, e.to, e.id))).or_default().push(false),
                }
            }
        }
        if t >= 5_300 {
            break;
        }
        for (i, at) in unhold_at.iter_mut().enumerate() {
            if at.is_some_and(|at| t >= at) || (t >= 3_000 && at.is_some()) {
                proxies[i].hold(0);
                *at = None;
            }
        }
        if t >= next_send && t < 4_000 {
            next_send += 10;
            let (i, j) = (rng.below(LINKS as u64) as usize, rng.below(LINKS as u64 - 1) as usize);
            let j = if j >= i { j + 1 } else { j };
            let from = peers(i)[rng.below(2) as usize];
            let to = peers(j)[rng.below(2) as usize];
            let e = env(ids.get_mut(&from).unwrap(), from, to);
            sends.insert((i, incarnation[i], (from, to, e.id)), t);
            links[i].send(out(&proxies[j].addr(), &e));
        }
        if t >= next_fault && t < 3_000 {
            next_fault += 100;
            let k = rng.below(LINKS as u64) as usize;
            match rng.below(5) {
                0 => {
                    proxies[k].cut();
                    cov.cuts += 1;
                }
                1 => {
                    proxies[k].hold(800);
                    unhold_at[k] = Some(t + 400);
                }
                2 => {
                    proxies[k].refuse(300);
                    cov.refusals += 1;
                }
                3 => {
                    // The process stops and starts again on the same port. Its pending sends end with no
                    // event (promise 6), and its peers' new messages get a new incarnation.
                    cov.stall_aborts += links[k].counters().aborted_stalled;
                    drop(links.remove(k));
                    let began = Instant::now();
                    let mut again = loop {
                        match TcpLinks::start(Some(&addrs[k]), fast()).await {
                            Ok(link) => break link,
                            Err(err) => {
                                assert!(began.elapsed() < Duration::from_secs(1), "port still taken: {err}");
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        }
                    };
                    for p in peers(k) {
                        again.add_peer(p);
                    }
                    again.poll(clock.ms());
                    links.insert(k, again);
                    incarnation[k] += 1;
                    for p in peers(k) {
                        ids.insert(p, MsgIds::new(p, incarnation[k]));
                    }
                    cov.restarts += 1;
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    cov.stall_aborts += links.iter().map(|l| l.counters().aborted_stalled).sum::<u64>();
    // Promise 1: no incarnation of a receiver got the same envelope twice.
    for (key, n) in &received {
        assert_eq!(*n, 1, "seed {seed}: {key:?} received {n} times");
    }
    // Promise 3: at most one ending per send, and exactly one unless its own process was dropped.
    // Promise 2: once the network is quiet, every send is delivered.
    for (key @ (i, inc, _), sent_at) in &sends {
        let ends = endings.get(key).map_or(&[][..], |v| &v[..]);
        assert!(ends.len() <= 1, "seed {seed}: {key:?} ended {ends:?}");
        if *inc == incarnation[*i] {
            assert_eq!(ends.len(), 1, "seed {seed}: {key:?}, sent at {sent_at}, never ended");
            if (3_200..4_000).contains(sent_at) {
                assert_eq!(ends, [true], "seed {seed}: {key:?}, sent at {sent_at} in the quiet, was not delivered");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delivery_invariant_holds_over_tcp_with_breaks_and_restarts() {
    let mut cov = Coverage::default();
    for seed in 1..=5 {
        chaos_run(seed, &mut cov).await;
    }
    println!("{cov:?}");
    assert!(cov.cuts >= 1 && cov.stall_aborts >= 1 && cov.refusals >= 1 && cov.restarts >= 1, "{cov:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_thousand_sends_in_one_burst_all_end() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(TcpConfig::default(), &clock).await, bound(TcpConfig::default(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let mut ids = MsgIds::new(1, 1);
    let started = Instant::now();
    for _ in 0..10_000 {
        a.send(out(b.addr().unwrap(), &env(&mut ids, 1, 2)));
    }
    let (mut delivered_n, mut ended) = (0, 0);
    while ended < 10_000 && started.elapsed() < Duration::from_secs(15) {
        let now = clock.ms();
        for ev in a.poll(now) {
            ended += 1;
            delivered_n += matches!(ev, LinkEvent::Delivered { .. }) as usize;
        }
        b.poll(now);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let elapsed = started.elapsed();
    println!("10 000 sends ended in {elapsed:?}: {:?}", a.counters());
    assert_eq!(delivered_n, 10_000);
    assert!(a.counters().connects <= 2, "{:?}", a.counters());
    assert!(elapsed < Duration::from_secs(10), "took {elapsed:?}");
}

// ---------------------------------------------------------------------------
// Offline on the TCP link (D103)
// ---------------------------------------------------------------------------

/// Out of coverage while the process runs, as `SimLinks::set_online`: nothing reaches an offline peer
/// and nothing leaves it, so both directions end in `GaveUp`; what it received before is remembered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_link_offline_matches_simlinks() {
    let clock = Clock::new();
    let (mut a, mut b) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a.add_peer(1);
    b.add_peer(2);
    let b_addr = b.addr().unwrap().to_string();
    let a_addr = a.addr().unwrap().to_string();
    let (mut ids1, mut ids2) = (MsgIds::new(1, 1), MsgIds::new(2, 1));
    b.set_online(2, false);
    // To the offline peer: no Ack, so its sender gives up.
    a.send(out(&b_addr, &env(&mut ids1, 1, 2)));
    let logs = drive(&mut [&mut a, &mut b], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[0]).len(), 1, "{:?}", logs[0]);
    assert_eq!(received(&logs[1]), 0);
    assert!(b.counters().dropped_offline >= 1, "{:?}", b.counters());
    // From the offline peer: nothing is put on the wire, and its send gives up.
    let written = b.counters().delivers_out;
    b.send(out(&a_addr, &env(&mut ids2, 2, 1)));
    let logs = drive(&mut [&mut a, &mut b], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[1]).len(), 1, "{:?}", logs[1]);
    assert_eq!(received(&logs[0]), 0);
    assert_eq!(b.counters().delivers_out, written, "an offline peer transmits nothing");
    // Going offline twice changes nothing.
    let before = b.counters();
    b.set_online(2, false);
    assert_eq!(b.counters(), before);
    // Back online: delivered.
    b.set_online(2, true);
    let e3 = env(&mut ids1, 1, 2);
    a.send(out(&b_addr, &e3));
    let logs = drive(&mut [&mut a, &mut b], &clock, 300).await;
    assert_eq!(events(&logs[1]), vec![LinkEvent::Received(e3.clone())]);
    assert_eq!(delivered(&logs[0]), 1);
    // Its memory was kept: a copy of e3 is acknowledged but not received again. (Offline and back
    // again first, to show that going offline does not forget either.)
    b.set_online(2, false);
    b.set_online(2, true);
    let mut s = TcpStream::connect(&b_addr).await.unwrap();
    raw_write(&mut s, &encode(&Frame::P2p(P2pFrame::Deliver(e3.clone())))).await;
    let logs = drive(&mut [&mut b], &clock, 200).await;
    assert_eq!(received(&logs[0]), 0, "a copy received before going offline was received again");
    let bytes = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut s)).await.expect("an Ack within 1 s").expect("a frame");
    let Ok(Frame::P2p(ack)) = bincode::deserialize::<Frame>(&bytes) else { panic!("a P2P frame") };
    assert_eq!(ack, P2pFrame::Ack { from: 2, to: 1, id: e3.id });
}
