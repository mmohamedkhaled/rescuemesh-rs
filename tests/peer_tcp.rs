//! The TCP peer link (design log D102): the contract's promises over real sockets on 127.0.0.1, and
//! what the link does when a connection breaks, stalls or carries garbage.

use std::io::ErrorKind;
use std::time::{Duration, Instant};

use rescuemesh::net::{encode, read_frame, write_frame};
use rescuemesh::peer::link::{deliver_len, LinkTimers};
use rescuemesh::peer::msg::{Body, Envelope, IncidentAck, MsgIds, P2pFrame, PeerId};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::{AdminReq, Category, ClientMsg, Frame, Incident, IncidentChange, IncidentOutcome, IncidentSpec, IncidentStatus, Plan, RequestId};
use rescuemesh::util::Clock;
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
#[allow(dead_code)]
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
    let (mut a1, mut a2) = (bound(fast(), &clock).await, bound(fast(), &clock).await);
    a1.add_peer(1);
    a2.add_peer(3);
    let e1 = env(&mut MsgIds::new(1, 1), 1, 2);
    let e3 = env(&mut MsgIds::new(3, 1), 3, 2);
    a1.send(out(&addr, &e1));
    let first = drive(&mut [&mut a1, &mut a2, &mut b], &clock, 300).await;
    a2.send(out(&addr, &e3));
    let second = drive(&mut [&mut a1, &mut a2, &mut b], &clock, 300).await;
    assert_eq!(events(&first[2]), vec![LinkEvent::Received(e1.clone())]);
    assert_eq!(events(&second[2]), vec![LinkEvent::Received(e3.clone())]);
    assert_eq!(events(&first[0]), vec![LinkEvent::Delivered { from: 1, to: 2, id: e1.id }]);
    assert_eq!(events(&second[1]), vec![LinkEvent::Delivered { from: 3, to: 2, id: e3.id }]);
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
