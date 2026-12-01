//! The TCP peer link (design log D102): `link::LinkCore`, the receipt protocol `SimLinks` runs, over
//! real sockets.
//!
//! - **Connections.** The first frame for an address opens a connection to it; every frame for that
//!   address then goes on it. A `Deliver`'s `Ack` comes back on the connection the `Deliver` came in
//!   on: an envelope names peers, not addresses, so the receiver cannot open one back. Two processes
//!   that both send therefore use one connection each way.
//! - **Listening.** A link listens on a port of its own, or takes connections another listener hands
//!   it (`P2pAcceptor`): peers have one address, `Row::addr`, shared with claims.
//! - **Never waiting.** `send` and `poll` only offer frames to bounded queues; socket tasks do the
//!   rest. A full queue drops the frame, and the protocol resends it or gives up.
//! - **Time.** `poll(now_ms)` drives the protocol, as on `SimLinks`; the caller passes wall-clock
//!   milliseconds. `Ack`s are written when the receiver polls, so a driver waits on `wake()` or until
//!   `next_due()`. The socket tasks keep their own limits with `Instant`.
//!
//! Dropping the link stops every task it started and closes every socket: its pending sends end with
//! no event (promise 6), and its port can be bound again.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch, Notify};

use super::link::{drop_events_of, LinkCore, LinkCounters, LinkTimers};
use super::msg::{MsgId, P2pFrame, PeerId, MAX_P2P_FRAME};
use super::{LinkEvent, Outgoing, PeerLink};
use crate::net::{encode, write_frame};
use crate::types::Frame;

/// The TCP link's settings. The defaults suit the lab; tests use shorter times.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TcpConfig {
    /// The protocol's times. The memory is 30 s on TCP, not 12 s as on `SimLinks`, to leave room for
    /// the wire budget below.
    pub timers: LinkTimers,
    pub connect_timeout_ms: u64,
    /// After a failed connection, the next one waits this long, twice as long after each failure up to
    /// `backoff_max_ms`.
    pub backoff_first_ms: u64,
    pub backoff_max_ms: u64,
    /// A connection with no frame either way for this long is closed; the next frame opens it again.
    pub idle_ms: u64,
    /// The wire budget (promise 1): no copy may reach the receiver's protocol later than
    /// `remember_ms - give_up_ms` after its sender's protocol sent it. These three limits add up to at
    /// most that: a frame waits at most `queue_age_ms` to be written, a connection with a `Deliver`
    /// unacknowledged for `stall_ms` is aborted, and a frame waits at most `inbox_age_ms` for a poll.
    /// Readers never stop reading (a full inbox drops the frame), so nothing waits unread in the
    /// receiver's kernel. The one case left outside the budget is a receiving process that is frozen
    /// (suspended, stopped) with frames in its kernel buffer.
    pub stall_ms: u64,
    pub queue_age_ms: u64,
    pub inbox_age_ms: u64,
    /// Frames waiting to be written, per destination address.
    pub queue_len: usize,
    /// Frames waiting for a poll.
    pub inbox_len: usize,
    /// Outgoing connections at a time.
    pub max_links: usize,
}

impl Default for TcpConfig {
    fn default() -> Self {
        TcpConfig {
            timers: LinkTimers { remember_ms: 30_000, ..LinkTimers::default() },
            connect_timeout_ms: 1_000,
            backoff_first_ms: 200,
            backoff_max_ms: 1_600,
            idle_ms: 30_000,
            stall_ms: 5_000,
            queue_age_ms: 1_000,
            inbox_age_ms: 5_000,
            queue_len: 4_096,
            inbox_len: 65_536,
            max_links: 4_096,
        }
    }
}

impl TcpConfig {
    fn check(&self) -> Result<(), &'static str> {
        let t = self.timers;
        if t.first_resend_ms == 0 || t.first_resend_ms > t.max_resend_ms {
            return Err("first_resend_ms must be above 0 and at most max_resend_ms");
        }
        if t.give_up_ms > t.remember_ms {
            return Err("give_up_ms must be at most remember_ms");
        }
        if [self.connect_timeout_ms, self.backoff_first_ms, self.idle_ms, self.stall_ms, self.queue_age_ms, self.inbox_age_ms].contains(&0) {
            return Err("every time must be above 0");
        }
        if [self.queue_len, self.inbox_len, self.max_links].contains(&0) {
            return Err("every length must be above 0");
        }
        if self.backoff_first_ms > self.backoff_max_ms {
            return Err("backoff_first_ms must be at most backoff_max_ms");
        }
        let budget = self.queue_age_ms.saturating_add(self.stall_ms).saturating_add(self.inbox_age_ms);
        if budget > t.remember_ms - t.give_up_ms {
            return Err("queue_age_ms + stall_ms + inbox_age_ms must be at most remember_ms - give_up_ms (promise 1)");
        }
        Ok(())
    }
}

/// What the link did, for tests and measurements. Byte counts include the 4-byte length prefix, as
/// `NetStats` does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TcpCounters {
    pub link: LinkCounters,
    pub connects: u64,
    pub connect_failed: u64,
    pub accepted: u64,
    pub adopted: u64,
    pub closed_idle: u64,
    pub aborted_stalled: u64,
    pub write_failed: u64,
    /// A frame offered to a full queue.
    pub dropped_queue_full: u64,
    /// A frame for an address whose connection failed or is backing off.
    pub dropped_down: u64,
    /// A frame for a new address while `max_links` connections are open.
    pub dropped_no_link: u64,
    pub dropped_stale_queue: u64,
    pub dropped_stale_inbox: u64,
    /// A frame that arrived while the inbox was full: dropped, so that readers never stop reading.
    pub dropped_inbox_full: u64,
    /// A `Deliver` or `Ack` for an offline peer, or a `Deliver` from one (D103).
    pub dropped_offline: u64,
    /// An `Ack` whose connection is gone or whose queue is full.
    pub dropped_reply: u64,
    /// Bytes that do not decode as `Frame::P2p`; the connection is closed.
    pub bad_frames: u64,
    /// A frame announced longer than `MAX_P2P_FRAME`; the connection is closed without reading it.
    pub too_large_frames: u64,
    pub delivers_out: u64,
    pub acks_out: u64,
    pub bytes_out: u64,
    pub bytes_in: u64,
}

/// The counters the socket tasks update.
#[derive(Default)]
struct Stats {
    connects: AtomicU64,
    connect_failed: AtomicU64,
    accepted: AtomicU64,
    adopted: AtomicU64,
    closed_idle: AtomicU64,
    aborted_stalled: AtomicU64,
    write_failed: AtomicU64,
    dropped_queue_full: AtomicU64,
    dropped_down: AtomicU64,
    dropped_no_link: AtomicU64,
    dropped_stale_queue: AtomicU64,
    dropped_stale_inbox: AtomicU64,
    dropped_inbox_full: AtomicU64,
    dropped_offline: AtomicU64,
    dropped_reply: AtomicU64,
    bad_frames: AtomicU64,
    too_large_frames: AtomicU64,
    delivers_out: AtomicU64,
    acks_out: AtomicU64,
    bytes_out: AtomicU64,
    bytes_in: AtomicU64,
}

fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

impl Stats {
    fn snapshot(&self, link: LinkCounters) -> TcpCounters {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        TcpCounters {
            link,
            connects: g(&self.connects),
            connect_failed: g(&self.connect_failed),
            accepted: g(&self.accepted),
            adopted: g(&self.adopted),
            closed_idle: g(&self.closed_idle),
            aborted_stalled: g(&self.aborted_stalled),
            write_failed: g(&self.write_failed),
            dropped_queue_full: g(&self.dropped_queue_full),
            dropped_down: g(&self.dropped_down),
            dropped_no_link: g(&self.dropped_no_link),
            dropped_stale_queue: g(&self.dropped_stale_queue),
            dropped_stale_inbox: g(&self.dropped_stale_inbox),
            dropped_inbox_full: g(&self.dropped_inbox_full),
            dropped_offline: g(&self.dropped_offline),
            dropped_reply: g(&self.dropped_reply),
            bad_frames: g(&self.bad_frames),
            too_large_frames: g(&self.too_large_frames),
            delivers_out: g(&self.delivers_out),
            acks_out: g(&self.acks_out),
            bytes_out: g(&self.bytes_out),
            bytes_in: g(&self.bytes_in),
        }
    }
}

/// `(from, to, id)` of a `Deliver`.
type Key = (PeerId, PeerId, MsgId);

/// An encoded frame waiting to be written. `key` is set for a `Deliver`.
struct Queued {
    bytes: Vec<u8>,
    key: Option<Key>,
    at: Instant,
}

/// A frame that arrived, waiting for a poll, with the queue its reply goes to.
struct Inbound {
    frame: P2pFrame,
    reply: mpsc::Sender<Queued>,
    at: Instant,
}

/// What every socket task shares.
#[derive(Clone)]
struct Ctx {
    cfg: TcpConfig,
    inbox: mpsc::Sender<Inbound>,
    wake: Arc<Notify>,
    stats: Arc<Stats>,
    /// Changes (with an error) when the link is dropped: every task stops.
    stop: watch::Receiver<()>,
    handle: Handle,
}

/// The network between peers over TCP, for every peer this process hosts.
pub struct TcpLinks {
    core: LinkCore,
    now: u64,
    events: Vec<LinkEvent>,
    inbox: mpsc::Receiver<Inbound>,
    /// Each destination address's queue; its task owns the connection.
    links: HashMap<String, mpsc::Sender<Queued>>,
    addr: Option<String>,
    /// Peers out of coverage (D103): nothing reaches them and nothing leaves them.
    offline: BTreeSet<PeerId>,
    ctx: Ctx,
    /// Dropped with the link, which tells every task to stop.
    _stop: watch::Sender<()>,
}

/// Hands connections accepted by another listener to the link, for example `ClientHost`'s, whose
/// address is the peers' `Row::addr` (D102, approach A).
#[derive(Clone)]
pub struct P2pAcceptor {
    ctx: Ctx,
}

// `rm-load` holds a link inside a tokio task, and a listener task holds an acceptor.
const _: fn() = || {
    fn send<T: Send>() {}
    fn shared<T: Send + Sync + Clone>() {}
    send::<TcpLinks>();
    shared::<P2pAcceptor>();
};

impl TcpLinks {
    /// Listens on `listen`, or nowhere if `None` (connections then come through `acceptor`). Refuses
    /// settings that break a promise with `InvalidInput`. Must run inside a tokio runtime: the link
    /// keeps its handle and starts its tasks there, so `send` and `poll` work from any thread.
    pub async fn start(listen: Option<&str>, cfg: TcpConfig) -> io::Result<TcpLinks> {
        cfg.check().map_err(|why| io::Error::new(io::ErrorKind::InvalidInput, why))?;
        let (stop_tx, stop) = watch::channel(());
        let (inbox_tx, inbox) = mpsc::channel(cfg.inbox_len);
        let ctx = Ctx { cfg, inbox: inbox_tx, wake: Arc::new(Notify::new()), stats: Arc::default(), stop, handle: Handle::current() };
        let mut addr = None;
        if let Some(listen) = listen {
            let listener = TcpListener::bind(listen).await?;
            addr = Some(listener.local_addr()?.to_string());
            ctx.handle.spawn(accept_loop(listener, ctx.clone()));
        }
        Ok(TcpLinks { core: LinkCore::new(cfg.timers), now: 0, events: Vec::new(), inbox, links: HashMap::new(), addr, offline: BTreeSet::new(), ctx, _stop: stop_tx })
    }

    /// The address bound, e.g. `127.0.0.1:41234`.
    pub fn addr(&self) -> Option<&str> {
        self.addr.as_deref()
    }

    pub fn acceptor(&self) -> P2pAcceptor {
        P2pAcceptor { ctx: self.ctx.clone() }
    }

    /// Host `peer` here: deliver envelopes to it and send from it.
    pub fn add_peer(&mut self, peer: PeerId) {
        self.core.serve(peer);
    }

    /// `peer`'s process stopped and started again (rule 5): its sends end with no event and what it
    /// received is forgotten.
    pub fn restart(&mut self, peer: PeerId) {
        self.core.forget(peer);
        drop_events_of(&mut self.events, peer);
    }

    /// `peer` left for good.
    pub fn remove_peer(&mut self, peer: PeerId) {
        self.core.stop_serving(peer);
        drop_events_of(&mut self.events, peer);
        self.offline.remove(&peer);
    }

    /// `peer` is out of coverage (`false`) while its process keeps running, or back (`true`), as
    /// `SimLinks::set_online` (D103). While offline, a `Deliver` or `Ack` for it is dropped before the
    /// protocol sees it, so its senders get no `Ack` and give up, and its own `Deliver`s are not put on
    /// the wire, so its sends end in `GaveUp`. What it received before is still remembered. A restart
    /// leaves it offline; `remove_peer` clears it.
    pub fn set_online(&mut self, peer: PeerId, online: bool) {
        if online {
            self.offline.remove(&peer);
        } else {
            self.offline.insert(peer);
        }
    }

    /// The next time a poll has work: now if events or arrivals wait, else the protocol's next resend
    /// or give-up.
    pub fn next_due(&self) -> Option<u64> {
        if !self.events.is_empty() || !self.inbox.is_empty() {
            Some(self.now)
        } else {
            self.core.next_due()
        }
    }

    /// Notified each time a frame arrives, so a driver can poll at once.
    pub fn wake(&self) -> Arc<Notify> {
        self.ctx.wake.clone()
    }

    pub fn counters(&self) -> TcpCounters {
        self.ctx.stats.snapshot(self.core.counters())
    }

    /// Puts each `Deliver` on its address's queue, opening a connection to a new address.
    fn transmit(&mut self, outs: Vec<Outgoing>) {
        for o in outs {
            if self.offline.contains(&o.env.from) {
                add(&self.ctx.stats.dropped_offline, 1);
                continue;
            }
            let key = (o.env.from, o.env.to, o.env.id);
            let bytes = encode(&Frame::P2p(P2pFrame::Deliver(o.env)));
            self.offer(o.addr, Queued { bytes, key: Some(key), at: Instant::now() });
        }
    }

    fn offer(&mut self, addr: String, q: Queued) {
        let stats = &self.ctx.stats;
        let q = match self.links.get(&addr) {
            Some(tx) => match tx.try_send(q) {
                Ok(()) => return,
                Err(TrySendError::Full(_)) => return add(&stats.dropped_queue_full, 1),
                // The link's task ended (idle): start another.
                Err(TrySendError::Closed(q)) => {
                    self.links.remove(&addr);
                    q
                }
            },
            None => q,
        };
        if self.links.len() >= self.ctx.cfg.max_links {
            self.links.retain(|_, tx| !tx.is_closed());
            if self.links.len() >= self.ctx.cfg.max_links {
                return add(&stats.dropped_no_link, 1);
            }
        }
        let (tx, rx) = mpsc::channel(self.ctx.cfg.queue_len);
        let _ = tx.try_send(q);
        self.ctx.handle.spawn(out_link(addr.clone(), rx, tx.clone(), self.ctx.clone()));
        self.links.insert(addr, tx);
    }
}

impl PeerLink for TcpLinks {
    fn send(&mut self, out: Outgoing) {
        let step = self.core.send(out, self.now);
        self.events.extend(step.events);
        self.transmit(step.transmit);
    }

    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        self.now = self.now.max(now_ms);
        let now = self.now;
        let inbox_age = Duration::from_millis(self.ctx.cfg.inbox_age_ms);
        while let Ok(item) = self.inbox.try_recv() {
            // The wire budget's third limit: a frame that waited this long for a poll may be a copy
            // the receiver would no longer remember.
            if item.at.elapsed() > inbox_age {
                add(&self.ctx.stats.dropped_stale_inbox, 1);
                continue;
            }
            let to = match &item.frame {
                P2pFrame::Deliver(env) => env.to,
                P2pFrame::Ack { to, .. } => *to,
            };
            if self.offline.contains(&to) {
                add(&self.ctx.stats.dropped_offline, 1);
                continue;
            }
            let arrival = self.core.on_frame(item.frame, now);
            self.events.extend(arrival.events);
            if let Some(reply) = arrival.reply {
                let q = Queued { bytes: encode(&Frame::P2p(reply)), key: None, at: Instant::now() };
                if item.reply.try_send(q).is_err() {
                    add(&self.ctx.stats.dropped_reply, 1);
                }
            }
        }
        let step = self.core.on_tick(now);
        self.events.extend(step.events);
        self.transmit(step.transmit);
        std::mem::take(&mut self.events)
    }
}

impl P2pAcceptor {
    /// A connection accepted elsewhere, untouched.
    pub fn adopt(&self, stream: TcpStream) {
        add(&self.ctx.stats.adopted, 1);
        let _ = stream.set_nodelay(true);
        let (rd, wr) = stream.into_split();
        self.ctx.handle.spawn(serve_in(rd, wr, None, self.ctx.clone()));
    }

    /// A connection whose first frame another listener already read and found to be P2P.
    pub fn adopt_after(&self, rd: OwnedReadHalf, wr: OwnedWriteHalf, first: P2pFrame) {
        add(&self.ctx.stats.adopted, 1);
        self.ctx.handle.spawn(serve_in(rd, wr, Some(first), self.ctx.clone()));
    }
}

async fn accept_loop(listener: TcpListener, ctx: Ctx) {
    let mut stop = ctx.stop.clone();
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    add(&ctx.stats.accepted, 1);
                    let _ = stream.set_nodelay(true);
                    let (rd, wr) = stream.into_split();
                    ctx.handle.spawn(serve_in(rd, wr, None, ctx.clone()));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            },
        }
    }
}

/// One address's link: connects when a frame comes and writes frames until the connection ends. After
/// a failure it backs off, dropping what comes meanwhile. With nothing to send for `idle_ms` it ends;
/// the next frame for the address starts another.
async fn out_link(addr: String, mut queue: mpsc::Receiver<Queued>, reply: mpsc::Sender<Queued>, ctx: Ctx) {
    let cfg = ctx.cfg;
    let mut stop = ctx.stop.clone();
    let mut backoff = cfg.backoff_first_ms;
    loop {
        let first = tokio::select! {
            _ = stop.changed() => return,
            q = tokio::time::timeout(Duration::from_millis(cfg.idle_ms), queue.recv()) => match q {
                Ok(Some(q)) => q,
                Ok(None) | Err(_) => return,
            },
        };
        if first.at.elapsed() > Duration::from_millis(cfg.queue_age_ms) {
            add(&ctx.stats.dropped_stale_queue, 1);
            continue;
        }
        let connected = tokio::select! {
            _ = stop.changed() => return,
            c = tokio::time::timeout(Duration::from_millis(cfg.connect_timeout_ms), TcpStream::connect(addr.as_str())) => c,
        };
        let end = match connected {
            Ok(Ok(stream)) => {
                add(&ctx.stats.connects, 1);
                backoff = cfg.backoff_first_ms;
                let _ = stream.set_nodelay(true);
                // Every close of an outgoing connection resets it: the kernel throws away what it has
                // not sent rather than delivering it late (the wire budget).
                let _ = stream.set_zero_linger();
                let (rd, wr) = stream.into_split();
                let unacked = Some(Arc::new(Mutex::new(VecDeque::new())));
                run_conn(rd, wr, &mut queue, reply.clone(), Some(first), unacked, cfg.idle_ms, &ctx, &mut stop).await
            }
            Ok(Err(_)) | Err(_) => {
                add(&ctx.stats.connect_failed, 1);
                add(&ctx.stats.dropped_down, 1);
                End::Failed
            }
        };
        match end {
            End::Stopped => return,
            End::Idle => return add(&ctx.stats.closed_idle, 1),
            End::Failed => {
                add(&ctx.stats.dropped_down, drain(&mut queue));
                tokio::select! {
                    _ = stop.changed() => return,
                    _ = tokio::time::sleep(Duration::from_millis(backoff)) => {}
                }
                add(&ctx.stats.dropped_down, drain(&mut queue));
                backoff = backoff.saturating_mul(2).min(cfg.backoff_max_ms);
            }
        }
    }
}

/// An incoming connection: its frames go to the inbox, and their `Ack`s back on it.
async fn serve_in(rd: OwnedReadHalf, wr: OwnedWriteHalf, first: Option<P2pFrame>, ctx: Ctx) {
    let (reply, mut replies) = mpsc::channel(ctx.cfg.queue_len);
    if let Some(frame) = first {
        if !to_inbox(Inbound { frame, reply: reply.clone(), at: Instant::now() }, &ctx) {
            return;
        }
    }
    let mut stop = ctx.stop.clone();
    // Twice the sender's idle time: the sender closes first, and this only catches senders that
    // vanished without closing.
    run_conn(rd, wr, &mut replies, reply, None, None, ctx.cfg.idle_ms.saturating_mul(2), &ctx, &mut stop).await;
}

enum End {
    Stopped,
    Idle,
    Failed,
}

/// The `Deliver`s written on an outgoing connection with no `Ack` yet, oldest first, with when each
/// was written: the wire budget's second limit.
type Unacked = Arc<Mutex<VecDeque<(Key, Instant)>>>;

/// When a connection with `unacked` must be given up: `stall_ms` after its oldest unanswered write.
fn stall_deadline(unacked: &Option<Unacked>, stall: Duration) -> Option<Instant> {
    let list = unacked.as_ref()?.lock().unwrap();
    list.front().map(|&(_, at)| at + stall)
}

/// Runs one connection: a reader task feeds the inbox, and this task writes what `queue` holds. An
/// outgoing connection (`unacked` set) is aborted once a `Deliver` on it has waited `stall_ms` for its
/// `Ack`, and every write must finish by then. Its close is a reset, so the kernel never delivers what
/// it held later; an incoming one closes normally.
#[allow(clippy::too_many_arguments)]
async fn run_conn(rd: OwnedReadHalf, wr: OwnedWriteHalf, queue: &mut mpsc::Receiver<Queued>, reply: mpsc::Sender<Queued>, mut first: Option<Queued>, unacked: Option<Unacked>, idle_ms: u64, ctx: &Ctx, stop: &mut watch::Receiver<()>) -> End {
    let cfg = ctx.cfg;
    let (stall, idle, queue_age) = (Duration::from_millis(cfg.stall_ms), Duration::from_millis(idle_ms), Duration::from_millis(cfg.queue_age_ms));
    let tick = Duration::from_millis((cfg.stall_ms / 5).max(10)).min(idle);
    let heard = Arc::new(Mutex::new(Instant::now()));
    let mut reader = ctx.handle.spawn(read_loop(rd, reply, unacked.clone(), heard.clone(), ctx.clone()));
    let mut w = BufWriter::new(wr);
    let mut wrote = Instant::now();
    let end = 'conn: loop {
        if stall_deadline(&unacked, stall).is_some_and(|d| Instant::now() >= d) {
            add(&ctx.stats.aborted_stalled, 1);
            break End::Failed;
        }
        let q = match first.take() {
            Some(q) => q,
            None => tokio::select! {
                _ = stop.changed() => break End::Stopped,
                // The other side closed, or sent something that is not a P2P frame.
                _ = &mut reader => break End::Failed,
                q = queue.recv() => match q { Some(q) => q, None => break End::Stopped },
                // Wake for the idle check, or exactly when the oldest unanswered `Deliver` stalls.
                _ = tokio::time::sleep(stall_deadline(&unacked, stall).map_or(tick, |d| d.saturating_duration_since(Instant::now()).min(tick))) => {
                    let last = wrote.max(*heard.lock().unwrap());
                    if last.elapsed() >= idle {
                        break End::Idle;
                    }
                    continue;
                }
            },
        };
        let mut next = Some(q);
        while let Some(q) = next {
            // The wire budget's first limit: a frame that waited this long to be written is dropped.
            if q.at.elapsed() > queue_age {
                add(&ctx.stats.dropped_stale_queue, 1);
            } else {
                if let (Some(list), Some(key)) = (&unacked, q.key) {
                    list.lock().unwrap().push_back((key, Instant::now()));
                }
                let deadline = stall_deadline(&unacked, stall).unwrap_or_else(|| Instant::now() + stall).min(Instant::now() + stall);
                if !write_one(&mut w, q, deadline, ctx).await {
                    break 'conn End::Failed;
                }
                wrote = Instant::now();
            }
            next = queue.try_recv().ok();
        }
        let deadline = stall_deadline(&unacked, stall).unwrap_or_else(|| Instant::now() + stall);
        if !matches!(tokio::time::timeout_at(deadline.into(), w.flush()).await, Ok(Ok(()))) {
            add(&ctx.stats.write_failed, 1);
            break End::Failed;
        }
    };
    if unacked.is_some() {
        // No FIN: the socket closes when the reader's half is dropped, with a zero linger, as a reset.
        w.into_inner().forget();
    }
    reader.abort();
    end
}

/// Writes one frame, by `deadline`.
async fn write_one(w: &mut BufWriter<OwnedWriteHalf>, q: Queued, deadline: Instant, ctx: &Ctx) -> bool {
    if !matches!(tokio::time::timeout_at(deadline.into(), write_frame(w, &q.bytes)).await, Ok(Ok(()))) {
        add(&ctx.stats.write_failed, 1);
        return false;
    }
    add(if q.key.is_some() { &ctx.stats.delivers_out } else { &ctx.stats.acks_out }, 1);
    add(&ctx.stats.bytes_out, q.bytes.len() as u64 + 4);
    true
}

/// Reads P2P frames into the inbox until the connection closes or carries something else. An `Ack` on
/// an outgoing connection also clears its key, and every entry written before it, from `unacked`: TCP
/// keeps order, so those arrived.
async fn read_loop(mut rd: OwnedReadHalf, reply: mpsc::Sender<Queued>, unacked: Option<Unacked>, heard: Arc<Mutex<Instant>>, ctx: Ctx) {
    while let Some(frame) = read_p2p(&mut rd, &ctx.stats).await {
        *heard.lock().unwrap() = Instant::now();
        if let (Some(list), P2pFrame::Ack { from, to, id }) = (&unacked, &frame) {
            let mut list = list.lock().unwrap();
            if let Some(pos) = list.iter().position(|(k, _)| *k == (*to, *from, *id)) {
                list.drain(..=pos);
            }
        }
        if !to_inbox(Inbound { frame, reply: reply.clone(), at: Instant::now() }, &ctx) {
            return;
        }
    }
}

/// Offers an arrived frame to the inbox without waiting; false if the link is gone. A reader never
/// waits for room: a frame left unread in the kernel's buffer would wait where no limit of the wire
/// budget counts it, and could be `Received` again after the receiver forgot the first copy. So a
/// full inbox drops the frame (the protocol resends it) and the reader goes on reading.
fn to_inbox(item: Inbound, ctx: &Ctx) -> bool {
    match ctx.inbox.try_send(item) {
        Ok(()) => ctx.wake.notify_one(),
        Err(TrySendError::Full(_)) => add(&ctx.stats.dropped_inbox_full, 1),
        Err(TrySendError::Closed(_)) => return false,
    }
    true
}

/// One frame, or `None` if the connection ended or must be closed. The announced length is checked
/// before anything is allocated, so a stranger cannot make the link reserve more than one frame.
async fn read_p2p(rd: &mut OwnedReadHalf, stats: &Stats) -> Option<P2pFrame> {
    let len = rd.read_u32().await.ok()? as usize;
    if len > MAX_P2P_FRAME {
        add(&stats.too_large_frames, 1);
        return None;
    }
    let mut buf = vec![0u8; len];
    rd.read_exact(&mut buf).await.ok()?;
    add(&stats.bytes_in, len as u64 + 4);
    match bincode::deserialize::<Frame>(&buf) {
        Ok(Frame::P2p(frame)) => Some(frame),
        _ => {
            add(&stats.bad_frames, 1);
            None
        }
    }
}

/// Empties a queue, returning how many frames it held.
fn drain(queue: &mut mpsc::Receiver<Queued>) -> u64 {
    let mut n = 0;
    while queue.try_recv().is_ok() {
        n += 1;
    }
    n
}
