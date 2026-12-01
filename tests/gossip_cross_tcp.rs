//! Cross-test of student 2's zone dissemination (`peer::gossip`, design log D110-D115), by student 1
//! (the ring in `docs/phase2-work-distribution.md`): the split list over the real TCP link (D102), not
//! the fake network, with one host's listener cut off in the middle of a spread.
//!
//! On TCP a cut resets connections with frames in flight. The link resends what it can within its
//! give-up time; past that it gives up, sometimes on a `Deliver` that did arrive and whose `Ack` died with
//! the connection (`PeerLink` promise 4). Dissemination must still reach every listener, take each
//! summary in once per message ID (a second time only from the origin's repair), and stay within the
//! bound its own storm test uses: `4 * listeners + fanout` envelopes per summary.
//!
//! Forty peers in one zone, ten behind each of four TCP links, each link behind a proxy that can cut it.
//! The origin (peer 1, host 0) publishes twenty summaries, one every 50 ms. At 310 ms host 2's proxy
//! resets every connection into it and refuses new ones for the length of the cut. Host 2's peers can
//! still send (their outgoing connections go through the other hosts' proxies), as behind a firewall
//! that drops what comes in. The proxies hold the way back 20 ms, so the cut also loses `Ack`s of
//! frames that had arrived.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::peer::gossip::{GossipConfig, GossipCore, GossipStats};
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::msg::{Member, MsgId, MsgIds, PeerId};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::{Category, Incident, IncidentChange, IncidentSpec, IncidentStatus, RequestId};
use rescuemesh::util::Clock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const HOSTS: u64 = 4;
const PER_HOST: u64 = 10;
const PEERS: u64 = HOSTS * PER_HOST;
const ORIGIN: PeerId = 1;
const LISTENERS: u64 = PEERS - 1;
const SUMMARIES: u64 = 20;
const FANOUT: usize = 3;
const CUT_HOST: u64 = 2;
/// 10 ms after the fifth publish (at 300 ms): its frames have reached host 2, and their `Ack`s are still
/// on the way back (`ACK_DELAY_MS`), so the cut loses acknowledgements of frames that did arrive.
const CUT_AT_MS: u64 = 310;
/// How long each proxy holds the way back, where the `Ack`s travel. Well under the link's first resend
/// (50 ms), so without a cut it causes no resend.
const ACK_DELAY_MS: u64 = 20;
/// Long enough for the origin's repairs (2.5 s after each publish) and the count of unreached listeners
/// (2 s after that) to have happened for every summary.
const END_MS: u64 = 6_500;

fn host_of(p: PeerId) -> u64 {
    (p - 1) / PER_HOST
}

/// The short link times of `tests/peer_tcp.rs`: resends from 50 ms, give up after 1 s, remember 5 s.
fn link_cfg() -> TcpConfig {
    TcpConfig {
        timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 },
        connect_timeout_ms: 200,
        backoff_first_ms: 50,
        backoff_max_ms: 200,
        idle_ms: 3_000,
        stall_ms: 500,
        queue_age_ms: 200,
        inbox_age_ms: 500,
        ..TcpConfig::default()
    }
}

/// The design's settings scaled to the short link: the repair waits longer than the link's give-up
/// (2.5 s against 1 s), as the default 7 s waits longer than the default 6 s.
fn gossip_cfg() -> GossipConfig {
    GossipConfig { fanout: FANOUT, hop_limit: 4, ack_timeout_ms: 2_500, unreached_after_ms: 2_000, ..GossipConfig::default() }
}

fn summary(seq: u64) -> IncidentChange {
    let id = RequestId { client: ORIGIN, seq };
    let spec = IncidentSpec { reporter: ORIGIN, category: Category::Flooding, zone: 5, severity: 3, created_ms: 0, ttl_ms: 600_000 };
    IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Open }, changed_at: 1, outcome: None }
}

/// What one run did.
struct Outcome {
    stats: GossipStats,
    /// How many times each listener took each summary in, by `(listener, summary)`.
    took: BTreeMap<(PeerId, u64), u32>,
    /// The same, by `(listener, message ID)`: the tree and its passes share one ID, the repair has its own.
    took_ids: HashMap<(PeerId, MsgId), u32>,
    /// Link receipts, by `(from, to, id)`.
    received: HashMap<(PeerId, PeerId, MsgId), u32>,
    /// Sends the link gave up on.
    gave_up: HashSet<(PeerId, PeerId, MsgId)>,
    /// Disseminations the origin still waits on at the end.
    waiting: usize,
    resets: u64,
}

impl Outcome {
    /// Sends the link gave up on that the receiver had in fact received: the `Ack` was lost (promise 4).
    fn gave_up_but_received(&self) -> usize {
        self.gave_up.iter().filter(|k| self.received.contains_key(k)).count()
    }
}

/// One run with host 2 cut off for `cut_ms` from 300 ms.
async fn run(cut_ms: u64) -> Outcome {
    let clock = Clock::new();
    let mut links = Vec::new();
    let mut proxies = Vec::new();
    for h in 0..HOSTS {
        let mut link = TcpLinks::start(Some("127.0.0.1:0"), link_cfg()).await.expect("bind a port");
        for p in h * PER_HOST + 1..=(h + 1) * PER_HOST {
            link.add_peer(p);
        }
        // A send counts from the last poll: poll once before the first.
        assert!(link.poll(clock.ms()).is_empty());
        proxies.push(Proxy::start(link.addr().expect("bound")).await);
        links.push(link);
    }
    // A listener's address is its host's proxy, so a cut of the proxy cuts it off.
    let addr = |p: PeerId| proxies[host_of(p) as usize].addr();
    let listeners: Vec<Member> = (2..=PEERS).map(|p| (p, addr(p))).collect();
    let mut cores: BTreeMap<PeerId, (GossipCore, MsgIds)> = (1..=PEERS).map(|p| (p, (GossipCore::new(p, &addr(p), gossip_cfg()), MsgIds::new(p, 1)))).collect();
    let mut o = Outcome { stats: GossipStats::default(), took: BTreeMap::new(), took_ids: HashMap::new(), received: HashMap::new(), gave_up: HashSet::new(), waiting: 0, resets: 0 };
    let (mut published, mut cut) = (0u64, false);
    loop {
        let now = clock.ms();
        let mut out: Vec<Outgoing> = Vec::new();
        if published < SUMMARIES && now >= 100 + 50 * published {
            published += 1;
            let (core, ids) = cores.get_mut(&ORIGIN).unwrap();
            out.extend(core.publish(&summary(published), &listeners, ids, now));
        }
        if !cut && now >= CUT_AT_MS {
            cut = true;
            proxies[CUT_HOST as usize].refuse(cut_ms);
            proxies[CUT_HOST as usize].cut();
        }
        for link in links.iter_mut() {
            for ev in link.poll(now) {
                match ev {
                    LinkEvent::Received(env) => {
                        *o.received.entry((env.from, env.to, env.id)).or_default() += 1;
                        let (core, ids) = cores.get_mut(&env.to).expect("a peer of this host");
                        let h = core.on_received(&env, &listeners, ids, now);
                        if let Some(c) = h.summary {
                            *o.took.entry((env.to, c.incident.id.seq)).or_default() += 1;
                            *o.took_ids.entry((env.to, env.id)).or_default() += 1;
                        }
                        out.extend(h.out);
                    }
                    LinkEvent::GaveUp(env) => {
                        o.gave_up.insert((env.from, env.to, env.id));
                        let g = cores.get_mut(&env.from).expect("a peer of this host").0.on_gave_up(env);
                        out.extend(g.out);
                    }
                    LinkEvent::Delivered { .. } => {}
                }
            }
        }
        for (core, ids) in cores.values_mut() {
            out.extend(core.tick(ids, now));
        }
        for x in out {
            links[host_of(x.env.from) as usize].send(x);
        }
        if now >= END_MS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    for (core, _) in cores.values() {
        o.stats.add(&core.stats());
    }
    o.waiting = cores[&ORIGIN].0.waiting();
    o.resets = proxies.iter().map(Proxy::resets).sum();
    o
}

/// What holds for any cut that ends before the origin's repairs.
fn check_common(o: &Outcome, name: &str) {
    for p in 2..=PEERS {
        for s in 1..=SUMMARIES {
            assert!(o.took.get(&(p, s)).copied().unwrap_or(0) >= 1, "{name}: listener {p} never took summary {s} in: {:?}", o.stats);
        }
    }
    assert_eq!(o.stats.unreached, 0, "{name}: listeners left unreached: {:?}", o.stats);
    assert_eq!(o.waiting, 0, "{name}: the origin still waits on disseminations at the end");
    // The link's promise 1, seen from outside: no `(from, to, id)` received twice.
    for (k, n) in &o.received {
        assert_eq!(*n, 1, "{name}: {k:?} received {n} times");
    }
    // Rule 2 of the design: each message ID is taken in once, however many copies arrive (a pass after a
    // give-up of a frame that did arrive is such a copy). A second take of a summary therefore comes only
    // from the origin's repair, with its new ID: never more than two, and never more extra takes than
    // repairs sent.
    for ((p, id), n) in &o.took_ids {
        assert_eq!(*n, 1, "{name}: listener {p} took message {id:?} in {n} times");
    }
    assert!(o.took.values().all(|n| *n <= 2), "{name}: a listener took a summary in more than twice");
    let extra: u64 = o.took.values().map(|n| u64::from(*n - 1)).sum();
    assert!(extra <= o.stats.repairs, "{name}: {extra} extra takes but {} repairs: {:?}", o.stats.repairs, o.stats);
    // The bound of student 2's storm test, per summary.
    let bound = SUMMARIES * (4 * LISTENERS + FANOUT as u64);
    assert!(o.stats.envelopes() <= bound, "{name}: {} envelopes, bound {bound}: {:?}", o.stats.envelopes(), o.stats);
    assert!(o.resets >= 1, "{name}: the cut reset no connection, so it tested nothing");
}

/// A cut shorter than the link's give-up (400 ms against 1 s): the link's resends carry everything
/// across, so dissemination never sees a give-up. Every listener takes every summary in exactly once,
/// and the origin repairs nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_shorter_than_the_give_up_is_carried_by_the_links_resends() {
    let o = run(400).await;
    println!("short cut: {:?}, {} give-ups, {} proxy resets", o.stats, o.gave_up.len(), o.resets);
    check_common(&o, "short cut");
    assert!(o.took.values().all(|n| *n == 1), "short cut: a listener took a summary in twice: {:?}", o.stats);
    assert_eq!(o.stats.repairs, 0, "short cut: the origin repaired listeners the link reached: {:?}", o.stats);
}

/// A cut longer than the link's give-up (1.7 s against 1 s) that ends before the origin's repairs: sends
/// into host 2 give up, their parts pass to the next member, and whatever that misses the repair
/// catches. Every listener still takes every summary in, within the bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener() {
    let o = run(1_700).await;
    println!("long cut: {:?}, {} give-ups ({} of them received), {} proxy resets", o.stats, o.gave_up.len(), o.gave_up_but_received(), o.resets);
    check_common(&o, "long cut");
    assert!(!o.gave_up.is_empty() && o.stats.passes >= 1, "long cut: no give-up or no pass, so the case was not tested: {:?}", o.stats);
    assert!(o.gave_up_but_received() >= 1, "long cut: no give-up of a frame that did arrive, so promise 4 was not tested");
}

// ---------------------------------------------------------------------------------------------------
// The proxy of `tests/peer_tcp.rs`, cut down to what this test uses: reset every open connection, and
// refuse new ones for a while.
// ---------------------------------------------------------------------------------------------------

struct Proxy {
    addr: String,
    ctl: Arc<ProxyCtl>,
}

#[derive(Default)]
struct ProxyCtl {
    resets: AtomicU64,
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
                    c.resets.fetch_add(1, Ordering::Relaxed);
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

    fn resets(&self) -> u64 {
        self.ctl.resets.load(Ordering::Relaxed)
    }
}

async fn forward(client: TcpStream, target: String, ctl: Arc<ProxyCtl>) {
    let Ok(server) = TcpStream::connect(&target).await else { return };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    // The way back (the listener's `Ack`s) is held `ACK_DELAY_MS`, as a slower network would hold it, so
    // that a cut finds acknowledgements in flight for frames that did arrive.
    let back = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 << 10];
        loop {
            match from_server.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    tokio::time::sleep(Duration::from_millis(ACK_DELAY_MS)).await;
                    if to_client.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            }
        }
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
                let _ = to_server.shutdown().await;
                return;
            }
            Ok(n) => {
                if to_server.write_all(&buf[..n]).await.is_err() {
                    return;
                }
            }
            Err(_) => {
                ctl.resets.fetch_add(1, Ordering::Relaxed);
                back.abort();
                return;
            }
        }
    }
}
