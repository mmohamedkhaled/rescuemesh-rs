//! Client middleware. Application code calls `request` and gets a result; it
//! never learns which cloud peer did the work or whether one failed on the way.
//!
//! How transparency is achieved:
//!   - every request is multicast to all cloud peers, so no peer is special;
//!   - the request ID is fixed before the first send, so a retry is the same
//!     request and the cloud returns the stored result instead of running it twice;
//!   - a request that gets no answer is re-sent with exponential backoff;
//!   - several peers may answer the same request; the first answer is used and
//!     the rest are counted and dropped.
//!
//! The client chooses the plan (design log D86). In directory mode the server that won the bidding
//! sends its plan straight here, and a late bid or a wrong suspicion can make a second server send
//! another. The first plan to arrive is the one taken: before it is handed to the application, `Take`
//! goes to every server, and is re-sent to each until it acknowledges or the request's deadline passes.
//! A later plan with another worker or attempt is answered with `NotTaken`, naming the plan taken; a
//! later copy of the taken plan (every server sends it in cloud mode) is just a duplicate.
//!
//! A plan that is not taken in time is given up by the cloud (presumed abort, design log D150). If the
//! `Take` arrives after that, a server answers `TakeRefused`: the plan the application got is void, its
//! resources were released, and the application asks again with the same request ID for a new plan.
//! The refusals are counted (`takes_refused`) and handed to the application (`take_refusals`).
//!
//! Parallelization model: one `Client` owns one TCP connection per cloud peer
//! and may be shared by any number of concurrent tasks (simulated users).
//!
//! The directory (design log D77) uses the same links: a client's own row goes to every peer
//! (`dir_send`), and a query goes to every peer and takes the first answer (`dir_query`).

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Notify};

use crate::directory::msg::{DirMsg, Filter, Query, Row, Update};
use crate::directory::watch::{SubEvent, Watch, WatchStats};
use crate::net::{encode, read_frame, write_frame};
use crate::types::*;

#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Wait this long for the first answer before re-sending.
    pub timeout_ms: u64,
    /// Upper bound for the backoff.
    pub max_timeout_ms: u64,
    /// Give up after this long in total.
    pub deadline_ms: u64,
}

/// What a client does when the service is overloaded (design log D162): when every server that can be
/// reached has answered a request with `Busy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnBusy {
    /// Ask again after the time the servers named, then twice that and so on (with jitter, at most
    /// `max_timeout_ms`), until the deadline.
    Retry,
    /// Tell the caller at once.
    Fail,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig { timeout_ms: 1_000, max_timeout_ms: 4_000, deadline_ms: 60_000 }
    }
}

#[derive(Debug)]
pub struct Reply {
    pub result: OpResult,
    /// The peer whose answer arrived first (not necessarily the one that did the work).
    pub replied_by: NodeId,
    pub latency_us: u64,
    pub retries: u32,
}

#[derive(Debug)]
pub enum ClientError {
    /// No answer before the overall deadline.
    Timeout { retries: u32 },
    /// The service was overloaded and said so (design log D162): at once with `OnBusy::Fail`, and at the
    /// deadline otherwise. Nothing was planned; the same request may be asked again later.
    Busy { retries: u32, retry_after_ms: u32 },
}

/// Callers waiting for one request, and when the first of them asked. Usually one caller; two tasks that
/// ask for the same request both wait.
struct Waiting {
    started: Instant,
    /// The request as it was sent, to send again on a new connection.
    bytes: Vec<u8>,
    txs: Vec<oneshot::Sender<(NodeId, OpResult)>>,
    /// Take the first plan (send `Take`). False only for `request_without_take`, which stands for a
    /// client that crashes between receiving its plan and sending `Take` (design log D150).
    take: bool,
    /// The links that answered the last send with `Busy`, the longest wait they named, and how the callers
    /// are told once every open link has.
    busy: Vec<bool>,
    retry_after_ms: u32,
    all_busy: Arc<Notify>,
}

type Pending = Mutex<HashMap<RequestId, Waiting>>;

/// The plan taken for a request, kept until the request's deadline to answer later plans.
struct Taken {
    worker: NodeId,
    attempt: u32,
    plan: Plan,
    /// Which servers have acknowledged the `Take`, by link.
    acked: Vec<bool>,
    /// A server answered `TakeRefused`: the plan was given up (design log D150). Nothing is re-sent.
    refused: bool,
}

/// Directory queries waiting for their first answer, by query ID.
type Queries = Mutex<HashMap<u64, oneshot::Sender<(NodeId, Vec<Row>)>>>;

/// The answer to a directory query, from the first server that answered.
#[derive(Debug)]
pub struct DirAnswer {
    pub rows: Vec<Row>,
    pub server: NodeId,
    pub latency_us: u64,
    pub retries: u32,
}

struct Inner {
    links: Vec<mpsc::UnboundedSender<Vec<u8>>>,
    /// Which links have an open connection.
    open: Vec<AtomicBool>,
    /// `Busy` answers received, and whether the callers are told at once (design log D162).
    busy: AtomicU64,
    fail_when_busy: AtomicBool,
    pending: Pending,
    duplicates: AtomicU64,
    queries: Queries,
    next_qid: AtomicU64,
    cfg: ClientConfig,
    taken: Mutex<HashMap<RequestId, Taken>>,
    /// Later plans answered with `NotTaken`, `Take` messages sent again, and servers that had not
    /// acknowledged a `Take` by the request's deadline.
    not_taken: AtomicU64,
    take_resends: AtomicU64,
    take_unacked: AtomicU64,
    /// Plans taken and then refused by the cloud (presumed abort, design log D150), oldest first, until
    /// the application reads them (`take_refusals`); and how many in all.
    refusals: Mutex<Vec<(RequestId, NodeId, u32)>>,
    takes_refused: AtomicU64,
    /// Directory subscriptions, by the client's own number for each (design log D140).
    subs: Mutex<HashMap<u64, SubEntry>>,
    /// The clock the subscriptions' views run on.
    epoch: Instant,
    /// Fault injection (design log D144): while set, nothing is sent and everything received is
    /// dropped, as if the client's network were cut. The connections stay open, as in a partition.
    cut: AtomicBool,
    pub(crate) cut_dropped: AtomicU64,
    /// Taken by `set_cut` and by a `Subscription` being dropped, so that an `Unsubscribe` made while
    /// cut is never lost: it is held here and sent when the client is reconnected (design log D145).
    unsubscribed_while_cut: Mutex<Vec<u64>>,
    /// The server at the other end of each link, learnt from its pushes, so that a closed connection
    /// can be told to the subscriptions' views (`Watch::on_server_lost`, D145).
    link_server: Mutex<Vec<Option<NodeId>>>,
    /// Run once by a link's writer between finding the client cut and dropping the frame, so that a test
    /// can reconnect the client at exactly that moment.
    #[cfg(test)]
    while_dropping: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// One subscription: its merged view of the three servers' streams, and where its events go.
struct SubEntry {
    watch: Watch,
    tx: mpsc::UnboundedSender<SubEvent>,
}

/// How long a subscription's view remembers a row that left it, so that a late copy from a slower
/// server does not bring it back. At least the servers' `DirConfig::forget_ms`.
const SUB_FORGET_MS: u64 = 30_000;

/// A directory subscription (design log D140): the rows that match its filter, kept current by the
/// servers' pushes, and an event for every change. It is made on all three servers; the copies of each
/// change are merged into one view, so the application sees each change once. After a reconnect the
/// client subscribes again by itself. Dropping it ends the subscription on every server.
pub struct Subscription {
    sid: u64,
    rx: mpsc::UnboundedReceiver<SubEvent>,
    inner: Arc<Inner>,
}

impl Subscription {
    /// The next change, or `None` once the client is gone.
    pub async fn recv(&mut self) -> Option<SubEvent> {
        self.rx.recv().await
    }

    /// A change that has already arrived, without waiting.
    pub fn try_recv(&mut self) -> Option<SubEvent> {
        self.rx.try_recv().ok()
    }

    /// The rows the view holds now, by client ID.
    pub fn rows(&self) -> Vec<Row> {
        self.inner.subs.lock().unwrap().get(&self.sid).map_or_else(Vec::new, |e| e.watch.rows().cloned().collect())
    }

    /// Lists and changes received, duplicates among them, and events passed on.
    pub fn stats(&self) -> WatchStats {
        self.inner.subs.lock().unwrap().get(&self.sid).map_or_else(WatchStats::default, |e| e.watch.stats.clone())
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut held = self.inner.unsubscribed_while_cut.lock().unwrap();
        self.inner.subs.lock().unwrap().remove(&self.sid);
        if self.inner.cut.load(Ordering::SeqCst) {
            // It would be lost now; `set_cut(false)` sends it (design log D145).
            held.push(self.sid);
            return;
        }
        drop(held);
        let bytes = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid: self.sid })));
        for l in &self.inner.links {
            let _ = l.send(bytes.clone());
        }
    }
}

/// The answer to `changes_since`: every incident that changed after the index asked for (design log
/// D142), from the first server that could answer.
#[derive(Debug)]
pub struct ChangesAnswer {
    pub changes: Vec<IncidentChange>,
    /// Ask again from here next time.
    pub upto: Index,
    pub replied_by: NodeId,
    pub latency_us: u64,
}

#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// Open a link to every cloud peer. Links reconnect on their own.
    pub fn connect(addrs: &[String], cfg: ClientConfig) -> Self {
        let mut links = Vec::new();
        let mut rxs = Vec::new();
        for _ in addrs {
            let (tx, rx) = mpsc::unbounded_channel();
            links.push(tx);
            rxs.push(rx);
        }
        let inner = Arc::new(Inner {
            links,
            open: addrs.iter().map(|_| AtomicBool::new(false)).collect(),
            busy: AtomicU64::new(0),
            fail_when_busy: AtomicBool::new(false),
            pending: Mutex::new(HashMap::new()),
            duplicates: AtomicU64::new(0),
            queries: Mutex::new(HashMap::new()),
            next_qid: AtomicU64::new(1),
            cfg,
            taken: Mutex::new(HashMap::new()),
            not_taken: AtomicU64::new(0),
            take_resends: AtomicU64::new(0),
            take_unacked: AtomicU64::new(0),
            refusals: Mutex::new(Vec::new()),
            takes_refused: AtomicU64::new(0),
            subs: Mutex::new(HashMap::new()),
            epoch: Instant::now(),
            cut: AtomicBool::new(false),
            cut_dropped: AtomicU64::new(0),
            unsubscribed_while_cut: Mutex::new(Vec::new()),
            link_server: Mutex::new(vec![None; addrs.len()]),
            #[cfg(test)]
            while_dropping: Mutex::new(None),
        });
        for (i, (addr, rx)) in addrs.iter().zip(rxs).enumerate() {
            tokio::spawn(link(i, addr.clone(), rx, inner.clone()));
        }
        Client { inner }
    }

    /// Cut this client off from every server, or reconnect it (design log D144). While cut, every frame
    /// in either direction is dropped and the connections stay open, as in a network partition; the
    /// middleware's retries go on, and are lost too. On reconnecting, every subscription is made again,
    /// so each server sends its full list: the pushes made while cut were dropped. A subscription
    /// dropped while cut is ended on the servers then (D145).
    pub fn set_cut(&self, cut: bool) {
        let mut held = self.inner.unsubscribed_while_cut.lock().unwrap();
        let was = self.inner.cut.swap(cut, Ordering::SeqCst);
        if was && !cut {
            for sid in held.drain(..) {
                let off = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid })));
                for l in &self.inner.links {
                    let _ = l.send(off.clone());
                }
            }
            let subs: Vec<(u64, Filter)> = self.inner.subs.lock().unwrap().iter().map(|(sid, e)| (*sid, e.watch.filter())).collect();
            for (sid, filter) in subs {
                let off = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid })));
                let on = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid, filter })));
                for l in &self.inner.links {
                    let _ = l.send(off.clone());
                    let _ = l.send(on.clone());
                }
            }
            for (i, l) in self.inner.links.iter().enumerate() {
                for frame in self.inner.owed_frames(i) {
                    let _ = l.send(frame);
                }
            }
        }
    }

    pub fn is_cut(&self) -> bool {
        self.inner.cut.load(Ordering::SeqCst)
    }

    /// Frames dropped in either direction while cut.
    pub fn cut_dropped(&self) -> u64 {
        self.inner.cut_dropped.load(Ordering::Relaxed)
    }

    /// Requests waiting for an answer.
    pub fn pending(&self) -> usize {
        self.inner.pending.lock().unwrap().len()
    }

    /// Answers that arrived for a request that had already been answered.
    pub fn duplicates(&self) -> u64 {
        self.inner.duplicates.load(Ordering::Relaxed)
    }

    /// Later plans answered with `NotTaken` (another server's plan, or another attempt's).
    pub fn not_taken(&self) -> u64 {
        self.inner.not_taken.load(Ordering::Relaxed)
    }

    /// `Take` messages sent again because a server had not acknowledged.
    pub fn take_resends(&self) -> u64 {
        self.inner.take_resends.load(Ordering::Relaxed)
    }

    /// Servers that had not acknowledged a `Take` by its request's deadline.
    pub fn take_unacked(&self) -> u64 {
        self.inner.take_unacked.load(Ordering::Relaxed)
    }

    /// Plans the client took and the cloud then refused (`TakeRefused`, design log D150), as
    /// `(request, worker, attempt)`, since the last call. Each such request should be asked again, with
    /// the same ID, for a new plan.
    pub fn take_refusals(&self) -> Vec<(RequestId, NodeId, u32)> {
        std::mem::take(&mut *self.inner.refusals.lock().unwrap())
    }

    /// How many taken plans the cloud refused.
    pub fn takes_refused(&self) -> u64 {
        self.inner.takes_refused.load(Ordering::Relaxed)
    }

    /// What to do when the service has no room for a request; `OnBusy::Retry` unless set (design log D162).
    pub fn set_on_busy(&self, what: OnBusy) {
        self.inner.fail_when_busy.store(what == OnBusy::Fail, Ordering::Relaxed);
    }

    /// `Busy` answers received from the servers (design log D162).
    pub fn busy_answers(&self) -> u64 {
        self.inner.busy.load(Ordering::Relaxed)
    }

    /// As `request`, but a plan that comes back is not taken: no `Take` is sent, as if the client had
    /// crashed between receiving its plan and taking it (design log D92, D150). For tests, the demo and
    /// the workload. A later `request` with the same ID is the client's retry.
    pub async fn request_without_take(&self, id: RequestId, op: ClientOp) -> Result<Reply, ClientError> {
        self.request_with(id, op, false).await
    }

    /// Perform one operation, retrying until an answer arrives or the deadline passes.
    pub async fn request(&self, id: RequestId, op: ClientOp) -> Result<Reply, ClientError> {
        self.request_with(id, op, true).await
    }

    async fn request_with(&self, id: RequestId, op: ClientOp, take: bool) -> Result<Reply, ClientError> {
        crate::trace::event(id, "middleware.request", || serde_json::json!({"operation":match &op { ClientOp::SubmitIncident(_) => "submit", ClientOp::OfferResource(_) => "offer", ClientOp::Reconcile(_) => "reconcile", ClientOp::ClaimTask { .. } => "claim_task", ClientOp::ReleaseTask { .. } => "release_task", ClientOp::GetStatus(_) => "status", ClientOp::ChangesSince { .. } => "changes" }}));
        let bytes = encode(&Frame::Client(ClientMsg::Request { id, op }));
        // If the caller gives up (drops this future), the entry must not stay behind. Declared
        // before the channel, so the receiver is dropped first and the guard can tell it is gone.
        let _forget = Forget { inner: &self.inner, id };
        let (tx, mut rx) = oneshot::channel();
        let started = Instant::now();
        {
            let mut pending = self.inner.pending.lock().unwrap();
            let w = pending.entry(id).or_insert_with(|| Waiting { started, bytes: bytes.clone(), txs: Vec::new(), take, busy: vec![false; self.inner.links.len()], retry_after_ms: 0, all_busy: Arc::default() });
            w.take |= take;
            w.txs.push(tx);
        }
        let mut timeout = self.inner.cfg.timeout_ms;
        let mut retries = 0;
        let mut busy_rounds = 0u32;
        let complete = |(node, result): (NodeId, OpResult), retries: u32| {
            crate::trace::event(id, "middleware.complete", || serde_json::json!({"node":node,"latency_us":started.elapsed().as_micros() as u64,"retries":retries}));
            Reply { result, replied_by: node, latency_us: started.elapsed().as_micros() as u64, retries }
        };
        // No wait is longer than what is left until the deadline.
        let left = || self.inner.cfg.deadline_ms.saturating_sub(started.elapsed().as_millis() as u64);
        loop {
            // The answers to this send, not to an earlier one.
            let all_busy = self.inner.pending.lock().unwrap().get_mut(&id).map(|w| {
                w.busy.iter_mut().for_each(|b| *b = false);
                w.all_busy.clone()
            });
            let all_busy = all_busy.unwrap_or_default();
            // Made before the send: `notify_waiters` reaches it from here on.
            let told = all_busy.notified();
            crate::trace::event(id, "middleware.multicast_queued", || serde_json::json!({"peers":self.inner.links.len(),"retry":retries}));
            for l in &self.inner.links {
                let _ = l.send(bytes.clone());
            }
            let answer = tokio::select! {
                biased;
                r = &mut rx => r.ok(),
                _ = told => None,
                _ = tokio::time::sleep(Duration::from_millis(timeout.min(left()))) => None,
            };
            match answer {
                Some(answer) => return Ok(complete(answer, retries)),
                None => {
                    if let Some(retry_after_ms) = self.inner.busy_wait(id) {
                        // Overloaded: no plan came, and at least one server said that it has no room.
                        if self.inner.fail_when_busy.load(Ordering::Relaxed) || left() == 0 {
                            crate::trace::event(id, "middleware.busy", || serde_json::json!({"retries":retries,"elapsed_us":started.elapsed().as_micros() as u64}));
                            return Err(ClientError::Busy { retries, retry_after_ms });
                        }
                        // Up to half as long again, so that the refused do not all come back together.
                        let wait = (retry_after_ms as u64).max(1).saturating_mul(1 << busy_rounds.min(6)).min(self.inner.cfg.max_timeout_ms);
                        let wait = wait + crate::util::mix(id.seq ^ id.client.rotate_left(17) ^ retries as u64) % (wait / 2 + 1);
                        busy_rounds += 1;
                        // A server that did have room may still answer meanwhile.
                        if let Ok(Ok(answer)) = tokio::time::timeout(Duration::from_millis(wait.min(left())), &mut rx).await {
                            return Ok(complete(answer, retries));
                        }
                        if left() == 0 {
                            return Err(ClientError::Busy { retries, retry_after_ms });
                        }
                        retries += 1;
                        timeout = self.inner.cfg.timeout_ms;
                        continue;
                    }
                    busy_rounds = 0;
                    if left() == 0 {
                        crate::trace::event(id, "middleware.timeout", || serde_json::json!({"retries":retries,"elapsed_us":started.elapsed().as_micros() as u64}));
                        return Err(ClientError::Timeout { retries });
                    }
                    retries += 1;
                    // Jitter keeps many clients from retrying in the same instant.
                    let jitter = crate::util::mix(id.seq ^ id.client ^ retries as u64) % (timeout / 4 + 1);
                    timeout = (timeout * 2).min(self.inner.cfg.max_timeout_ms) + jitter;
                }
            }
        }
    }
}

impl Client {
    /// Send a client's own row (or its leave) to every peer. No answer: the heartbeat repairs a loss.
    pub fn dir_send(&self, update: &Update) {
        let bytes = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Update(update.clone()))));
        for l in &self.inner.links {
            let _ = l.send(bytes.clone());
        }
    }

    /// Ask every peer; the first answer is used. A peer answers from its own copy, and only when that
    /// copy is settled, so one that has just returned from a silence stays quiet and another answers.
    pub async fn dir_query(&self, query: Query) -> Result<DirAnswer, ClientError> {
        let qid = self.inner.next_qid.fetch_add(1, Ordering::Relaxed);
        let bytes = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Query { qid, query })));
        let (tx, mut rx) = oneshot::channel();
        self.inner.queries.lock().unwrap().insert(qid, tx);
        let _forget = ForgetQuery { inner: &self.inner, qid };
        let started = Instant::now();
        let mut timeout = self.inner.cfg.timeout_ms;
        let mut retries = 0;
        loop {
            for l in &self.inner.links {
                let _ = l.send(bytes.clone());
            }
            match tokio::time::timeout(Duration::from_millis(timeout), &mut rx).await {
                Ok(Ok((server, rows))) => return Ok(DirAnswer { rows, server, latency_us: started.elapsed().as_micros() as u64, retries }),
                Ok(Err(_)) | Err(_) => {
                    if started.elapsed().as_millis() as u64 >= self.inner.cfg.deadline_ms {
                        return Err(ClientError::Timeout { retries });
                    }
                    retries += 1;
                    let jitter = crate::util::mix(qid ^ retries as u64) % (timeout / 4 + 1);
                    timeout = (timeout * 2).min(self.inner.cfg.max_timeout_ms) + jitter;
                }
            }
        }
    }
}

impl Client {
    /// Subscribe to the rows matching `filter` on every server (design log D140). The subscription's
    /// view fills as the servers' lists arrive (a server sends one once its copy is settled); then
    /// `recv` gives one event per change, however many servers report it.
    pub fn dir_subscribe(&self, filter: Filter) -> Subscription {
        let sid = self.inner.next_qid.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.subs.lock().unwrap().insert(sid, SubEntry { watch: Watch::new(filter, SUB_FORGET_MS), tx });
        let bytes = encode(&Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid, filter })));
        for l in &self.inner.links {
            let _ = l.send(bytes.clone());
        }
        Subscription { sid, rx, inner: self.inner.clone() }
    }

    /// Every incident in `zones` (all if empty) that changed in the shared log after index `since`
    /// (design log D142): for a client catching up after being offline. Continues through as many
    /// answers as it takes; each request uses a fresh ID made from `client` and `next_seq`.
    pub async fn changes_since(&self, client: u64, next_seq: &AtomicU64, since: Index, zones: &[ZoneId]) -> Result<ChangesAnswer, ClientError> {
        let started = Instant::now();
        let mut changes = Vec::new();
        let mut since = since;
        let mut odd = 0;
        loop {
            let id = RequestId { client, seq: next_seq.fetch_add(1, Ordering::Relaxed) };
            let reply = self.request(id, ClientOp::ChangesSince { since, zones: zones.to_vec(), limit: 1_000 }).await?;
            let OpResult::Changes { changes: got, upto, more } = reply.result else {
                // Another answer to this ID: `next_seq` gave an ID already used for something else.
                odd += 1;
                if odd >= 3 {
                    return Err(ClientError::Timeout { retries: odd });
                }
                continue;
            };
            changes.extend(got);
            since = upto;
            if !more {
                return Ok(ChangesAnswer { changes, upto, replied_by: reply.replied_by, latency_us: started.elapsed().as_micros() as u64 });
            }
        }
    }
}

impl Inner {
    /// A server's list or changes for subscription `sid`, merged into its view; the events go to the
    /// application. A subscription whose `Subscription` was dropped is ended on that server.
    fn on_sub_msg(&self, from: usize, sid: u64, server: NodeId, list: Option<&[Row]>, changes: &[crate::directory::Change]) {
        let now_ms = self.epoch.elapsed().as_millis() as u64;
        self.link_server.lock().unwrap()[from] = Some(server);
        let mut subs = self.subs.lock().unwrap();
        let Some(entry) = subs.get_mut(&sid) else {
            drop(subs);
            let _ = self.links[from].send(encode(&Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid }))));
            return;
        };
        let events = match list {
            Some(rows) => entry.watch.on_list(server, rows, now_ms),
            None => entry.watch.on_changes(server, changes, now_ms),
        };
        for ev in events {
            let _ = entry.tx.send(ev);
        }
    }

    /// The connection on link `from` closed: the server at its other end no longer vouches for the rows
    /// it pushed, so they leave each view unless another server holds them (design log D145). The
    /// client subscribes again on its next connection, and that server's list puts them back.
    fn on_link_lost(&self, from: usize) {
        self.open[from].store(false, Ordering::Relaxed);
        let Some(server) = self.link_server.lock().unwrap()[from] else { return };
        let now_ms = self.epoch.elapsed().as_millis() as u64;
        let mut subs = self.subs.lock().unwrap();
        for entry in subs.values_mut() {
            for ev in entry.watch.on_server_lost(server, now_ms) {
                let _ = entry.tx.send(ev);
            }
        }
    }

    /// The `Subscribe` messages for every live subscription, to send on a link that has just connected:
    /// the server on the other end has forgotten them with the old connection.
    fn subscribe_frames(&self) -> Vec<Vec<u8>> {
        // A cut client sends nothing; `set_cut(false)` subscribes again.
        if self.cut.load(Ordering::SeqCst) {
            return Vec::new();
        }
        self.subs.lock().unwrap().iter().map(|(sid, e)| encode(&Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid: *sid, filter: e.watch.filter() })))).collect()
    }
}

impl Inner {
    /// What the server of `link` may have missed while there was no connection to it: the requests that wait for
    /// an answer, and the `Take`s it has not acknowledged. Sent at once on a new connection; the retry timers,
    /// which may have grown to `max_timeout_ms`, go on as they were (design log D173).
    fn owed_frames(&self, link: usize) -> Vec<Vec<u8>> {
        if self.cut.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let mut frames: Vec<Vec<u8>> = self.pending.lock().unwrap().values().map(|w| w.bytes.clone()).collect();
        for (request, t) in self.taken.lock().unwrap().iter().filter(|(_, t)| !t.acked[link] && !t.refused) {
            frames.push(encode(&Frame::Client(ClientMsg::Take { request: *request, worker: t.worker, attempt: t.attempt, plan: t.plan.clone() })));
        }
        frames
    }
}

struct ForgetQuery<'a> {
    inner: &'a Inner,
    qid: u64,
}

impl Drop for ForgetQuery<'_> {
    fn drop(&mut self) {
        self.inner.queries.lock().unwrap().remove(&self.qid);
    }
}

struct Forget<'a> {
    inner: &'a Inner,
    id: RequestId,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        // Remove this caller only: another task may be waiting for the same request.
        let mut pending = self.inner.pending.lock().unwrap();
        if let Some(waiting) = pending.get_mut(&self.id) {
            waiting.txs.retain(|tx| !tx.is_closed());
            if waiting.txs.is_empty() {
                pending.remove(&self.id);
            }
        }
    }
}

impl Inner {
    /// Server `node` on link `from` has no room for request `id` (design log D162). Once every server that
    /// can be reached has said so, the callers stop waiting; a plan that comes all the same is taken as usual.
    fn on_busy(&self, from: usize, id: RequestId, retry_after_ms: u32) {
        self.busy.fetch_add(1, Ordering::Relaxed);
        let mut pending = self.pending.lock().unwrap();
        let Some(w) = pending.get_mut(&id) else { return };
        w.busy[from] = true;
        w.retry_after_ms = w.retry_after_ms.max(retry_after_ms);
        if w.busy.iter().zip(&self.open).all(|(busy, open)| *busy || !open.load(Ordering::Relaxed)) {
            w.all_busy.notify_waiters();
        }
    }

    /// How long to wait before asking again for `id`, if a server answered its last send with `Busy`.
    fn busy_wait(&self, id: RequestId) -> Option<u32> {
        let mut pending = self.pending.lock().unwrap();
        let w = pending.get_mut(&id)?;
        w.busy.iter().any(|b| *b).then(|| std::mem::take(&mut w.retry_after_ms))
    }

    /// A server refused the plan taken for `request`: it was given up (presumed abort, design log D150).
    /// Counted once per plan, and handed to the application; nothing more is re-sent for it.
    fn on_take_refused(&self, request: RequestId, worker: NodeId, attempt: u32) {
        crate::trace::event(request, "middleware.take_refused", || serde_json::json!({"worker":worker,"attempt":attempt}));
        let mut taken = self.taken.lock().unwrap();
        let Some(t) = taken.get_mut(&request).filter(|t| (t.worker, t.attempt) == (worker, attempt) && !t.refused) else { return };
        t.refused = true;
        self.takes_refused.fetch_add(1, Ordering::Relaxed);
        self.refusals.lock().unwrap().push((request, worker, attempt));
    }

    /// An answer to request `id` from the server on link `from`. The first answer goes to the callers;
    /// if it is a plan, it is taken: `Take` goes to every server before the callers get it.
    fn on_response(self: &Arc<Self>, from: usize, id: RequestId, node: NodeId, result: OpResult) {
        crate::trace::event(id, "tcp.response_decoded", || serde_json::json!({"node":node,"link":from}));
        let first = {
            let mut pending = self.pending.lock().unwrap();
            let waiting = pending.remove(&id);
            if let (Some(w), OpResult::Plan { plan, worker, attempt }) = (waiting.as_ref().filter(|w| w.take), &result) {
                // Recorded while the request is still marked as waiting, so that a second plan read on
                // another link at the same moment finds it taken.
                let rec = Taken { worker: *worker, attempt: *attempt, plan: plan.clone(), acked: vec![false; self.links.len()], refused: false };
                self.taken.lock().unwrap().insert(id, rec);
                let deadline = w.started + Duration::from_millis(self.cfg.deadline_ms);
                let take = encode(&Frame::Client(ClientMsg::Take { request: id, worker: *worker, attempt: *attempt, plan: plan.clone() }));
                crate::trace::event(id, "middleware.take_queued", || serde_json::json!({"worker":worker,"attempt":attempt,"peers":self.links.len()}));
                for l in &self.links {
                    let _ = l.send(take.clone());
                }
                tokio::spawn(resend_takes(self.clone(), id, (*worker, *attempt), take, deadline));
            }
            waiting
        };
        if let Some(w) = first {
            for tx in w.txs {
                let _ = tx.send((node, result.clone()));
            }
            return;
        }
        // Another server already answered. A plan from another worker or attempt is told which plan
        // was taken; a copy of the taken plan is a duplicate.
        crate::trace::event(id, "middleware.late_reply", || serde_json::json!({"node":node}));
        let other = match &result {
            // A plan that was refused (D150) names nothing: the application asks again.
            OpResult::Plan { worker, attempt, .. } => {
                self.taken.lock().unwrap().get(&id).filter(|t| !t.refused && (t.worker, t.attempt) != (*worker, *attempt)).map(|t| (t.worker, t.attempt, t.plan.clone()))
            }
            _ => None,
        };
        match other {
            Some((worker, attempt, plan)) => {
                self.not_taken.fetch_add(1, Ordering::Relaxed);
                let _ = self.links[from].send(encode(&Frame::Client(ClientMsg::NotTaken { request: id, worker, attempt, plan })));
            }
            None => {
                self.duplicates.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Send `Take` again to every server that has not acknowledged it, with the request's backoff, until
/// all have or the request's deadline passes; then keep the record until that deadline, to answer
/// later plans with `NotTaken`.
async fn resend_takes(inner: Arc<Inner>, id: RequestId, plan: (NodeId, u32), take: Vec<u8>, deadline: Instant) {
    let mut timeout = inner.cfg.timeout_ms;
    // The record is this task's only while it names this plan: after a refusal the application may ask
    // again and take a new plan, which has its own task (design log D150).
    let mine = |t: &Taken| (t.worker, t.attempt) == plan;
    loop {
        let now = Instant::now();
        tokio::time::sleep(Duration::from_millis(timeout).min(deadline.saturating_duration_since(now))).await;
        let unacked: Vec<usize> = match inner.taken.lock().unwrap().get(&id) {
            Some(t) if mine(t) && !t.refused => t.acked.iter().enumerate().filter(|(_, a)| !**a).map(|(i, _)| i).collect(),
            _ => return,
        };
        if unacked.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            inner.take_unacked.fetch_add(unacked.len() as u64, Ordering::Relaxed);
            break;
        }
        for i in unacked {
            inner.take_resends.fetch_add(1, Ordering::Relaxed);
            let _ = inner.links[i].send(take.clone());
        }
        timeout = (timeout * 2).min(inner.cfg.max_timeout_ms);
    }
    tokio::time::sleep_until(deadline.into()).await;
    let mut taken = inner.taken.lock().unwrap();
    if taken.get(&id).is_some_and(mine) {
        taken.remove(&id);
    }
}

async fn link(index: usize, addr: String, mut rx: mpsc::UnboundedReceiver<Vec<u8>>, inner: Arc<Inner>) {
    let mut again = false;
    loop {
        if let Ok(stream) = crate::net::dial(&addr).await {
            let (mut rd, wr) = stream.into_split();
            inner.open[index].store(true, Ordering::Relaxed);
            let (closed_tx, mut closed_rx) = oneshot::channel::<()>();
            let reader_inner = inner.clone();
            let reader = tokio::spawn(async move {
                while let Ok(bytes) = read_frame(&mut rd).await {
                    if reader_inner.cut.load(Ordering::SeqCst) {
                        reader_inner.cut_dropped.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    match bincode::deserialize::<Frame>(&bytes) {
                        Ok(Frame::Reply(NodeReply::Response { id, node, result })) => reader_inner.on_response(index, id, node, result),
                        Ok(Frame::Reply(NodeReply::TakeAck { request })) => {
                            crate::trace::event(request, "middleware.take_ack", || serde_json::json!({"link":index}));
                            if let Some(t) = reader_inner.taken.lock().unwrap().get_mut(&request) {
                                t.acked[index] = true;
                            }
                        }
                        Ok(Frame::Reply(NodeReply::TakeRefused { request, worker, attempt })) => reader_inner.on_take_refused(request, worker, attempt),
                        Ok(Frame::Reply(NodeReply::Busy { request, retry_after_ms, .. })) => reader_inner.on_busy(index, request, retry_after_ms),
                        Ok(Frame::Reply(NodeReply::Dir(DirMsg::QueryResult { qid, server, rows }))) => match reader_inner.queries.lock().unwrap().remove(&qid) {
                            Some(tx) => {
                                let _ = tx.send((server, rows));
                            }
                            None => {
                                reader_inner.duplicates.fetch_add(1, Ordering::Relaxed);
                            }
                        },
                        Ok(Frame::Reply(NodeReply::Dir(DirMsg::Subscribed { sid, server, rows }))) => reader_inner.on_sub_msg(index, sid, server, Some(&rows), &[]),
                        Ok(Frame::Reply(NodeReply::Dir(DirMsg::Notify { sid, server, changes }))) => reader_inner.on_sub_msg(index, sid, server, None, &changes),
                        _ => {}
                    }
                }
                let _ = closed_tx.send(());
            });
            let mut w = BufWriter::new(wr);
            // A new connection: the server forgot this client's subscriptions with the old one. A
            // subscription also queued in `rx` arrives twice; the server keeps one (design log D140).
            let mut resubscribed = true;
            for frame in inner.subscribe_frames() {
                resubscribed &= write_frame(&mut w, &frame).await.is_ok();
            }
            if std::mem::replace(&mut again, true) {
                for frame in inner.owed_frames(index) {
                    resubscribed &= write_frame(&mut w, &frame).await.is_ok();
                }
            }
            if !resubscribed || w.flush().await.is_err() {
                reader.abort();
                inner.on_link_lost(index);
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            'conn: loop {
                tokio::select! {
                    msg = rx.recv() => {
                        let Some(first) = msg else { reader.abort(); return };
                        // Coalesce whatever else is queued into one flush.
                        let mut wrote = false;
                        let mut next = Some(first);
                        while let Some(frame) = next.take().or_else(|| rx.try_recv().ok()) {
                            // Cut off (design log D144): what would have been sent is lost. Checked frame
                            // by frame, so that the frames `set_cut(false)` queues after clearing the
                            // switch are never dropped with those of the cut (D145).
                            if inner.cut.load(Ordering::SeqCst) {
                                #[cfg(test)]
                                if let Some(hook) = { inner.while_dropping.lock().unwrap().take() } {
                                    hook();
                                }
                                inner.cut_dropped.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            if write_frame(&mut w, &frame).await.is_err() {
                                break 'conn;
                            }
                            wrote = true;
                            crate::trace::encoded(&frame, "tcp.client_buffered", || serde_json::json!({"peer":addr,"bytes":frame.len()+4}));
                        }
                        if wrote && w.flush().await.is_err() {
                            break;
                        }
                    }
                    _ = &mut closed_rx => break,
                }
            }
            reader.abort();
            inner.on_link_lost(index);
        }
        // What was queued while the peer was unreachable is dropped here, and what is still owed then is sent on the
        // next connection.
        again = true;
        while rx.try_recv().is_ok() {}
        if rx.is_closed() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Send one control-plane request to one node and wait for its answer.
pub async fn admin(addr: &str, req: AdminReq) -> io::Result<AdminResp> {
    let fut = async {
        let mut stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        write_frame(&mut stream, &encode(&Frame::Client(ClientMsg::Admin(req)))).await?;
        stream.flush().await?;
        loop {
            let bytes = read_frame(&mut stream).await?;
            if let Ok(Frame::Reply(NodeReply::Admin(resp))) = bincode::deserialize::<Frame>(&bytes) {
                return Ok(resp);
            }
        }
    };
    match tokio::time::timeout(Duration::from_secs(5), fut).await {
        Ok(r) => r,
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "admin request timed out")),
    }
}

/// Ask one node's directory copy, and nobody else's. For comparing the copies (`rm-ctl dir`); a node
/// whose copy is not settled does not answer, which shows here as a timeout.
pub async fn dir_query_at(addr: &str, query: Query) -> io::Result<Vec<Row>> {
    let fut = async {
        let mut stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        write_frame(&mut stream, &encode(&Frame::Client(ClientMsg::Dir(DirMsg::Query { qid: 1, query })))).await?;
        stream.flush().await?;
        loop {
            let bytes = read_frame(&mut stream).await?;
            if let Ok(Frame::Reply(NodeReply::Dir(DirMsg::QueryResult { rows, .. }))) = bincode::deserialize::<Frame>(&bytes) {
                return Ok(rows);
            }
        }
    };
    match tokio::time::timeout(Duration::from_secs(2), fut).await {
        Ok(r) => r,
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "no answer (the copy is not settled, or the node is silent)")),
    }
}

/// Status of one node, or `None` if it cannot be reached.
pub async fn status(addr: &str) -> Option<NodeStatus> {
    match admin(addr, AdminReq::Status).await {
        Ok(AdminResp::Status(s)) => Some(*s),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that dies closes the client's connection with it; the client must subscribe again on
    /// its new connection, and a server's list and changes reach the subscription (design log D140).
    #[tokio::test]
    async fn a_subscription_is_sent_again_on_a_new_connection() {
        use crate::directory::msg::{Caps, Change, Role};
        use crate::directory::watch::SubEvent;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let client = Client::connect(&[addr], ClientConfig::default());
        let mut sub = client.dir_subscribe(Filter { zone: Some(3), ..Filter::default() });
        let row = Row { id: 7, incarnation: 1, version: 1, role: Role::User, zone: 3, caps: Caps::NONE, addr: String::new(), resources: vec![], subscribed: vec![] };
        async fn read_subscribe(stream: &mut TcpStream) -> (u64, Filter) {
            loop {
                let bytes = read_frame(stream).await.unwrap();
                if let Ok(Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid, filter }))) = bincode::deserialize::<Frame>(&bytes) {
                    return (sid, filter);
                }
            }
        }
        // The first server answers with a list, then dies.
        let (mut first, _) = listener.accept().await.unwrap();
        let (sid, filter) = read_subscribe(&mut first).await;
        assert_eq!(filter.zone, Some(3));
        write_frame(&mut first, &encode(&Frame::Reply(NodeReply::Dir(DirMsg::Subscribed { sid, server: 1, rows: vec![row.clone()] })))).await.unwrap();
        first.flush().await.unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), sub.recv()).await.unwrap(), Some(SubEvent::Up(row.clone())));
        drop(first);
        // The only server that held the row is gone: the row leaves the view (design log D145).
        assert!(matches!(tokio::time::timeout(Duration::from_secs(2), sub.recv()).await.unwrap(), Some(SubEvent::Down { id: 7, .. })));
        // The client reconnects by itself and subscribes again, with the same number; the server
        // lists first, then pushes changes.
        let (mut second, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await.unwrap().unwrap();
        let (again, _) = tokio::time::timeout(Duration::from_secs(2), read_subscribe(&mut second)).await.unwrap();
        assert_eq!(again, sid);
        write_frame(&mut second, &encode(&Frame::Reply(NodeReply::Dir(DirMsg::Subscribed { sid, server: 1, rows: vec![row.clone()] })))).await.unwrap();
        second.flush().await.unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), sub.recv()).await.unwrap(), Some(SubEvent::Up(row.clone())));
        let newer = Row { version: 2, ..row.clone() };
        write_frame(&mut second, &encode(&Frame::Reply(NodeReply::Dir(DirMsg::Notify { sid, server: 1, changes: vec![Change::Changed { old: row, new: newer.clone() }] })))).await.unwrap();
        second.flush().await.unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), sub.recv()).await.unwrap(), Some(SubEvent::Up(newer)));
        // Dropping the subscription tells the server.
        drop(sub);
        let unsubscribed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let bytes = read_frame(&mut second).await.unwrap();
                if let Ok(Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid: s }))) = bincode::deserialize::<Frame>(&bytes) {
                    return s;
                }
            }
        });
        assert_eq!(unsubscribed.await.unwrap(), sid);
    }

    fn sub_row(id: u64) -> Row {
        use crate::directory::msg::{Caps, Role};
        Row { id, incarnation: 1, version: 1, role: Role::User, zone: 3, caps: Caps::NONE, addr: String::new(), resources: vec![], subscribed: vec![] }
    }

    async fn send_reply(stream: &mut TcpStream, msg: DirMsg) {
        write_frame(stream, &encode(&Frame::Reply(NodeReply::Dir(msg)))).await.unwrap();
        stream.flush().await.unwrap();
    }

    /// Read frames until a directory message that `pick` accepts.
    async fn read_dir<T>(stream: &mut TcpStream, pick: impl Fn(DirMsg) -> Option<T>) -> T {
        loop {
            let bytes = read_frame(stream).await.unwrap();
            if let Ok(Frame::Client(ClientMsg::Dir(m))) = bincode::deserialize::<Frame>(&bytes) {
                if let Some(t) = pick(m) {
                    return t;
                }
            }
        }
    }

    /// Review of 2026-11-17, problem 5: a row that only one server held must leave the view when that
    /// server goes away for good, as it would have if the server had expired it.
    #[tokio::test]
    async fn a_row_held_only_by_a_server_that_went_away_leaves_the_view() {
        use crate::directory::watch::{DownWhy, SubEvent};
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let client = Client::connect(&addrs, ClientConfig::default());
        let mut sub = client.dir_subscribe(Filter { zone: Some(3), ..Filter::default() });
        let mut streams = Vec::new();
        for (i, l) in listeners.iter().enumerate() {
            let (mut s, _) = l.accept().await.unwrap();
            let sid = read_dir(&mut s, |m| if let DirMsg::Subscribe { sid, .. } = m { Some(sid) } else { None }).await;
            let rows = if i == 0 { vec![sub_row(7)] } else { vec![] };
            send_reply(&mut s, DirMsg::Subscribed { sid, server: i as NodeId + 1, rows }).await;
            streams.push(s);
        }
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), sub.recv()).await.unwrap(), Some(SubEvent::Up(sub_row(7))));
        // Server 1 dies and does not come back.
        drop(listeners.remove(0));
        drop(streams.remove(0));
        let ev = tokio::time::timeout(Duration::from_secs(3), sub.recv()).await.expect("the row left the view");
        assert!(matches!(ev, Some(SubEvent::Down { id: 7, why: DownWhy::Gone, .. })), "{ev:?}");
        assert!(sub.rows().is_empty());
    }

    /// A push for a subscription the application dropped is answered with `Unsubscribe`, so a server
    /// that missed the first one stops pushing (an untested rule in the review of 2026-11-17).
    #[tokio::test]
    async fn a_push_for_a_dropped_subscription_is_answered_with_unsubscribe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::connect(&[listener.local_addr().unwrap().to_string()], ClientConfig::default());
        let (mut s, _) = listener.accept().await.unwrap();
        send_reply(&mut s, DirMsg::Notify { sid: 42, server: 1, changes: vec![] }).await;
        let sid = tokio::time::timeout(Duration::from_secs(2), read_dir(&mut s, |m| if let DirMsg::Unsubscribe { sid } = m { Some(sid) } else { None })).await.unwrap();
        assert_eq!(sid, 42);
        drop(client);
    }

    /// Review of 2026-11-17, problem 8: `set_cut(false)` must always send the subscription again, even
    /// when the link's writer is dropping a flood of frames at that moment.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconnecting_after_a_cut_always_subscribes_again() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::connect(&[listener.local_addr().unwrap().to_string()], ClientConfig::default());
        let _sub = client.dir_subscribe(Filter { zone: Some(3), ..Filter::default() });
        let (mut s, _) = listener.accept().await.unwrap();
        // The server reports every `Subscribe` it reads.
        let (subs_tx, mut subs_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok(bytes) = read_frame(&mut s).await {
                if let Ok(Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid, .. }))) = bincode::deserialize::<Frame>(&bytes) {
                    let _ = subs_tx.send(sid);
                }
            }
        });
        assert!(tokio::time::timeout(Duration::from_secs(2), subs_rx.recv()).await.unwrap().is_some());
        // Heartbeats flood the link the whole time.
        let stop = Arc::new(AtomicBool::new(false));
        let flood = {
            let (client, stop) = (client.clone(), stop.clone());
            tokio::spawn(async move {
                let u = Update::Publish(sub_row(9));
                // Paced so that the link keeps up when it is not cut: the test is about frames lost,
                // not about frames delayed behind a backlog.
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..40 {
                        client.dir_send(&u);
                    }
                    tokio::time::sleep(Duration::from_micros(100)).await;
                }
            })
        };
        let (mut lost, mut late, mut tries) = (0, 0, 0);
        while tries < 1_000 && lost < 3 {
            tries += 1;
            client.set_cut(true);
            tokio::time::sleep(Duration::from_micros(300)).await;
            while subs_rx.try_recv().is_ok() {}
            client.set_cut(false);
            if tokio::time::timeout(Duration::from_secs(1), subs_rx.recv()).await.is_err() {
                // Late (a loaded machine) or lost: a lost one never comes.
                match tokio::time::timeout(Duration::from_secs(5), subs_rx.recv()).await {
                    Ok(_) => late += 1,
                    Err(_) => lost += 1,
                }
            }
        }
        stop.store(true, Ordering::Relaxed);
        let _ = flood.await;
        assert_eq!(lost, 0, "set_cut(false) lost its own Subscribe {lost} times in {tries} ({late} late)");
    }

    /// The same race as the test above, made to happen every time: the client is reconnected while the
    /// link's writer is dropping a frame of the cut. The writer must drop that frame only, and send what
    /// `set_cut(false)` queued behind it. On a busy machine the test above rarely meets this moment
    /// (known issue 18, design log D160).
    #[tokio::test]
    async fn reconnecting_while_a_frame_is_being_dropped_subscribes_again() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::connect(&[listener.local_addr().unwrap().to_string()], ClientConfig::default());
        let _sub = client.dir_subscribe(Filter { zone: Some(3), ..Filter::default() });
        let (mut s, _) = listener.accept().await.unwrap();
        let subscribed = |m| if let DirMsg::Subscribe { sid, .. } = m { Some(sid) } else { None };
        let sid = tokio::time::timeout(Duration::from_secs(2), read_dir(&mut s, subscribed)).await.unwrap();
        // The subscription may be sent twice on a new connection; nothing of it is left behind this marker.
        client.dir_send(&Update::Publish(sub_row(8)));
        let marker = |m| if let DirMsg::Update(Update::Publish(row)) = m { Some(row.id) } else { None };
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), read_dir(&mut s, marker)).await.unwrap(), 8);
        client.set_cut(true);
        let reconnect = client.clone();
        *client.inner.while_dropping.lock().unwrap() = Some(Box::new(move || reconnect.set_cut(false)));
        client.dir_send(&Update::Publish(sub_row(9)));
        let again = tokio::time::timeout(Duration::from_secs(5), read_dir(&mut s, subscribed)).await.expect("set_cut(false) lost its own Subscribe");
        assert_eq!(again, sid);
        assert!(client.inner.while_dropping.lock().unwrap().is_none(), "the writer met the cut");
        assert_eq!(client.cut_dropped(), 1, "only the frame of the cut was dropped");
    }

    #[tokio::test]
    async fn a_request_the_caller_gives_up_on_leaves_nothing_behind() {
        // Nothing listens on this port, so the request can never be answered.
        let client = Client::connect(&["127.0.0.1:9".to_string()], ClientConfig::default());
        let id = RequestId { client: 1, seq: 1 };
        let gave_up = tokio::time::timeout(Duration::from_millis(50), client.request(id, ClientOp::GetStatus(id))).await;
        assert!(gave_up.is_err());
        assert_eq!(client.pending(), 0);
    }

    #[tokio::test]
    async fn a_request_past_its_deadline_fails_and_leaves_nothing_behind() {
        let cfg = ClientConfig { timeout_ms: 20, max_timeout_ms: 40, deadline_ms: 100 };
        let client = Client::connect(&["127.0.0.1:9".to_string()], cfg);
        let id = RequestId { client: 1, seq: 2 };
        match client.request(id, ClientOp::GetStatus(id)).await {
            Err(ClientError::Timeout { retries }) => assert!(retries >= 1, "it was re-sent before giving up"),
            other => panic!("expected a timeout, got {other:?}"),
        }
        assert_eq!(client.pending(), 0);
    }

    /// What a stand-in server saw: every client message, with when it arrived.
    type Seen = Arc<Mutex<Vec<(Instant, ClientMsg)>>>;

    /// A stand-in server. It answers each request with a plan from `worker` (attempt 1) after `delay_ms`,
    /// acknowledges a `Take` from the `ack_from`-th one on (0: never), and records what it gets.
    async fn stand_in(worker: NodeId, delay_ms: u64, ack_from: usize) -> (String, Seen) {
        stand_in_with(worker, delay_ms, Arc::new(move |request, takes| (ack_from > 0 && takes >= ack_from).then_some(NodeReply::TakeAck { request }))).await
    }

    /// The answer to the `n`-th `Take` (from 1) on one connection.
    type TakeAnswer = Arc<dyn Fn(RequestId, usize) -> Option<NodeReply> + Send + Sync>;

    async fn stand_in_with(worker: NodeId, delay_ms: u64, on_take: TakeAnswer) -> (String, Seen) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (log, on_take) = (log.clone(), on_take.clone());
                tokio::spawn(async move {
                    let (mut rd, mut wr) = stream.into_split();
                    let mut takes = 0;
                    while let Ok(bytes) = read_frame(&mut rd).await {
                        let Ok(Frame::Client(msg)) = bincode::deserialize::<Frame>(&bytes) else { continue };
                        log.lock().unwrap().push((Instant::now(), msg.clone()));
                        let answer = match msg {
                            ClientMsg::Request { id, .. } => {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                Some(NodeReply::Response {
                                    id,
                                    node: worker,
                                    result: OpResult::Plan { plan: Plan { priority: worker as u32, ..Plan::default() }, worker, attempt: 1 },
                                })
                            }
                            ClientMsg::Take { request, .. } => {
                                takes += 1;
                                on_take(request, takes)
                            }
                            _ => None,
                        };
                        if let Some(a) = answer {
                            if write_frame(&mut wr, &encode(&Frame::Reply(a))).await.is_err() || wr.flush().await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        (addr, seen)
    }

    fn takes(seen: &Seen) -> Vec<Instant> {
        seen.lock().unwrap().iter().filter(|(_, m)| matches!(m, ClientMsg::Take { .. })).map(|(t, _)| *t).collect()
    }

    fn incident() -> ClientOp {
        ClientOp::SubmitIncident(IncidentSpec { reporter: 1, category: Category::Medical, zone: 0, severity: 1, created_ms: 0, ttl_ms: 1 })
    }

    /// Design log D86: the first plan is returned, and `Take` has gone to every server before that.
    #[tokio::test]
    async fn the_first_plan_is_returned_and_take_sent_before_it() {
        let (a, seen_a) = stand_in(1, 0, 1).await;
        let (b, seen_b) = stand_in(1, 0, 1).await;
        // Re-sends are 5 s apart, so a `Take` that arrives at once was sent with the plan.
        let client = Client::connect(&[a, b], ClientConfig { timeout_ms: 5_000, max_timeout_ms: 5_000, deadline_ms: 20_000 });
        let id = RequestId { client: 1, seq: 9 };
        let reply = client.request(id, incident()).await.unwrap();
        assert!(matches!(reply.result, OpResult::Plan { worker: 1, attempt: 1, .. }));
        assert!(client.inner.taken.lock().unwrap().contains_key(&id), "the plan was taken before the caller got it");
        let returned = Instant::now();
        while takes(&seen_a).is_empty() || takes(&seen_b).is_empty() {
            assert!(returned.elapsed() < Duration::from_millis(500), "no Take reached both servers");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!((client.take_resends(), client.not_taken()), (0, 0));
        assert_eq!(client.duplicates(), 1, "the second server's copy of the same plan");
    }

    /// Design log D150: a server refuses the `Take` of a plan the cloud gave up. The refusal is counted
    /// once, handed to the application, and nothing more is sent for that plan, even to a server that had
    /// not acknowledged. A retry of the request then takes its new plan as usual.
    #[tokio::test]
    async fn a_refused_take_is_reported_once_and_ends_the_resends() {
        let refuse: TakeAnswer = Arc::new(|request, _| Some(NodeReply::TakeRefused { request, worker: 2, attempt: 1 }));
        let (a, seen_a) = stand_in_with(2, 0, refuse.clone()).await;
        let (b, seen_b) = stand_in(2, 0, 0).await;
        // Re-sends 300 ms apart: the stand-in's answers can take tens of ms (no TCP_NODELAY).
        let client = Client::connect(&[a, b], ClientConfig { timeout_ms: 300, max_timeout_ms: 300, deadline_ms: 5_000 });
        let id = RequestId { client: 1, seq: 30 };
        assert!(matches!(client.request(id, incident()).await.unwrap().result, OpResult::Plan { worker: 2, attempt: 1, .. }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(client.takes_refused(), 1);
        assert_eq!(client.take_refusals(), vec![(id, 2, 1)]);
        assert!(client.take_refusals().is_empty(), "handed over once");
        tokio::time::sleep(Duration::from_millis(900)).await;
        let (na, nb) = (takes(&seen_a).len(), takes(&seen_b).len());
        assert_eq!((na, nb), (1, 1), "no resends after the refusal, not even to the server that never acknowledged");
        // A plan that arrives later for the refused request names nothing: no `NotTaken` goes out.
        client.inner.on_response(0, id, 2, OpResult::Plan { plan: Plan::default(), worker: 3, attempt: 2 });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(client.not_taken(), 0);
    }

    /// A client that crashes between its plan and its `Take` (design log D92) is played by
    /// `request_without_take`: the plan comes back, and no `Take` goes out.
    #[tokio::test]
    async fn a_request_without_take_sends_no_take() {
        let (a, seen) = stand_in(1, 0, 1).await;
        // Re-sends 1 s apart: the stand-in's acknowledgement can take tens of ms (it does not set
        // TCP_NODELAY), and none is needed within this test's window.
        let client = Client::connect(&[a], ClientConfig { timeout_ms: 1_000, max_timeout_ms: 1_000, deadline_ms: 5_000 });
        let id = RequestId { client: 1, seq: 31 };
        assert!(matches!(client.request_without_take(id, incident()).await.unwrap().result, OpResult::Plan { .. }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(takes(&seen).is_empty() && !client.inner.taken.lock().unwrap().contains_key(&id));
        // The retry takes its plan.
        client.request(id, incident()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(takes(&seen).len(), 1);
    }

    #[tokio::test]
    async fn take_is_resent_until_acknowledged() {
        let (a, seen) = stand_in(2, 0, 2).await;
        let client = Client::connect(&[a], ClientConfig { timeout_ms: 40, max_timeout_ms: 80, deadline_ms: 5_000 });
        client.request(RequestId { client: 1, seq: 10 }, incident()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let n = takes(&seen).len();
        assert_eq!(n, 2, "sent, then sent again once, then acknowledged");
        assert_eq!(client.take_resends(), 1);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(takes(&seen).len(), n, "nothing more after the acknowledgement");
    }

    #[tokio::test]
    async fn take_stops_at_the_deadline() {
        let (a, seen) = stand_in(2, 0, 0).await;
        let client = Client::connect(&[a], ClientConfig { timeout_ms: 20, max_timeout_ms: 40, deadline_ms: 300 });
        client.request(RequestId { client: 1, seq: 11 }, incident()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(client.take_unacked(), 1, "one server never acknowledged");
        let n = takes(&seen).len();
        assert!((3..=12).contains(&n), "{n} Takes in 300 ms at 20 ms doubling to 40 ms");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(takes(&seen).len(), n, "none after the deadline");
        assert!(client.inner.taken.lock().unwrap().is_empty(), "the record is dropped at the deadline");
    }

    #[tokio::test]
    async fn a_later_plan_gets_not_taken() {
        let (a, _seen_a) = stand_in(1, 0, 1).await;
        let (b, seen_b) = stand_in(2, 100, 1).await;
        let client = Client::connect(&[a, b], ClientConfig { timeout_ms: 5_000, max_timeout_ms: 5_000, deadline_ms: 20_000 });
        let id = RequestId { client: 1, seq: 12 };
        let reply = client.request(id, incident()).await.unwrap();
        assert!(matches!(reply.result, OpResult::Plan { worker: 1, .. }), "the first plan wins, cheapest or not");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let told: Vec<ClientMsg> = seen_b.lock().unwrap().iter().filter(|(_, m)| matches!(m, ClientMsg::NotTaken { .. })).map(|(_, m)| m.clone()).collect();
        assert_eq!(told.len(), 1, "server 2's late plan is answered");
        assert!(matches!(&told[0], ClientMsg::NotTaken { request, worker: 1, attempt: 1, plan } if *request == id && plan.priority == 1), "{told:?}");
        assert_eq!((client.not_taken(), client.duplicates()), (1, 0));
    }

    #[tokio::test]
    async fn two_callers_of_one_request_both_wait_for_it() {
        let cfg = ClientConfig { timeout_ms: 50, max_timeout_ms: 100, deadline_ms: 200 };
        let client = Client::connect(&["127.0.0.1:9".to_string()], cfg);
        let id = RequestId { client: 1, seq: 3 };
        let (a, b) = tokio::join!(client.request(id, ClientOp::GetStatus(id)), client.request(id, ClientOp::GetStatus(id)));
        for r in [a, b] {
            match r {
                // 200 ms at 50 ms and up between sends: a handful, not one per poll.
                Err(ClientError::Timeout { retries }) => assert!(retries <= 6, "re-sent {retries} times in 200 ms"),
                other => panic!("expected a timeout, got {other:?}"),
            }
        }
        assert_eq!(client.pending(), 0);
    }

    /// A server that stays quiet until the `answer_at`-th copy of a request, then answers with a plan.
    /// Records the raw bytes of every frame and when it arrived.
    async fn quiet_until(answer_at: usize) -> (String, Arc<Mutex<Vec<(Instant, Vec<u8>)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut rd, mut wr) = stream.into_split();
            while let Ok(bytes) = read_frame(&mut rd).await {
                let Ok(Frame::Client(ClientMsg::Request { id, .. })) = bincode::deserialize::<Frame>(&bytes) else { continue };
                let copies = {
                    let mut log = log.lock().unwrap();
                    log.push((Instant::now(), bytes));
                    log.len()
                };
                if copies == answer_at {
                    let result = OpResult::Plan { plan: Plan::default(), worker: 1, attempt: 1 };
                    let a = encode(&Frame::Reply(NodeReply::Response { id, node: 1, result }));
                    if write_frame(&mut wr, &a).await.is_err() || wr.flush().await.is_err() {
                        return;
                    }
                }
            }
        });
        (addr, seen)
    }

    /// A server that answers its first `refusals` requests with `Busy` and the next with a plan.
    async fn busy_server(node: NodeId, refusals: usize) -> (String, Arc<AtomicU64>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let seen = Arc::new(AtomicU64::new(0));
        let count = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = l.accept().await {
                let count = count.clone();
                tokio::spawn(async move {
                    while let Ok(bytes) = read_frame(&mut stream).await {
                        let reply = match bincode::deserialize::<Frame>(&bytes) {
                            Ok(Frame::Client(ClientMsg::Request { id, .. })) if count.fetch_add(1, Ordering::SeqCst) < refusals as u64 => NodeReply::Busy { request: id, node, retry_after_ms: 50 },
                            Ok(Frame::Client(ClientMsg::Request { id, .. })) => NodeReply::Response { id, node, result: OpResult::Plan { plan: Plan::default(), worker: node, attempt: 1 } },
                            Ok(Frame::Client(ClientMsg::Take { request, .. })) => NodeReply::TakeAck { request },
                            _ => continue,
                        };
                        if write_frame(&mut stream, &encode(&Frame::Reply(reply))).await.is_err() || stream.flush().await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, seen)
    }

    const PATIENT: ClientConfig = ClientConfig { timeout_ms: 3_000, max_timeout_ms: 3_000, deadline_ms: 20_000 };

    async fn all_open(client: &Client) {
        for _ in 0..200 {
            if client.inner.open.iter().all(|o| o.load(Ordering::Relaxed)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("not connected");
    }

    /// D162: every server refuses; the caller is told at once when it asked for that.
    #[tokio::test]
    async fn busy_from_every_server_fails_at_once_if_asked_to() {
        let (a, _) = busy_server(1, 100).await;
        let (b, _) = busy_server(2, 100).await;
        let client = Client::connect(&[a, b], PATIENT);
        client.set_on_busy(OnBusy::Fail);
        all_open(&client).await;
        let started = Instant::now();
        let e = client.request(RequestId { client: 1, seq: 1 }, incident()).await;
        assert!(matches!(e, Err(ClientError::Busy { retries: 0, retry_after_ms: 50 })), "{e:?}");
        assert!(started.elapsed() < Duration::from_millis(2_000), "it did not wait for the timeout: {:?}", started.elapsed());
        assert_eq!((client.busy_answers(), client.pending()), (2, 0));
    }

    /// A request fails at its deadline, not at the end of the wait that the deadline falls into.
    #[tokio::test]
    async fn a_request_is_not_waited_for_beyond_its_deadline() {
        let (busy, _) = busy_server(1, 1_000_000).await;
        for addr in ["127.0.0.1:1".to_string(), busy] {
            let client = Client::connect(&[addr], ClientConfig { timeout_ms: 1_000, max_timeout_ms: 4_000, deadline_ms: 1_500 });
            let started = Instant::now();
            let e = client.request(RequestId { client: 1, seq: 1 }, incident()).await;
            assert!(e.is_err(), "{e:?}");
            let took = started.elapsed().as_millis();
            assert!((1_500..2_700).contains(&took), "{took} ms");
            assert_eq!(client.pending(), 0);
        }
    }

    /// D162: by default the middleware asks again after the time named, and longer each time.
    #[tokio::test]
    async fn busy_from_every_server_is_asked_again_after_the_time_named() {
        let (a, seen) = busy_server(1, 3).await;
        let client = Client::connect(&[a], PATIENT);
        all_open(&client).await;
        let started = Instant::now();
        let reply = client.request(RequestId { client: 1, seq: 2 }, incident()).await.expect("answered in the end");
        let took = started.elapsed();
        assert_eq!((reply.retries, seen.load(Ordering::SeqCst)), (3, 4));
        // 50, 100 and 200 ms, each up to half as long again; never the 3 s timeout.
        assert!(took >= Duration::from_millis(350) && took < Duration::from_millis(2_500), "{took:?}");
    }

    /// D162: one server has no room, the other has; and a server that is down is not waited for.
    #[tokio::test]
    async fn a_plan_from_the_server_with_room_is_taken_and_a_lost_server_is_not_waited_for() {
        let (a, _) = busy_server(1, 100).await;
        let (b, _) = busy_server(2, 0).await;
        let client = Client::connect(&[a.clone(), b], PATIENT);
        client.set_on_busy(OnBusy::Fail);
        all_open(&client).await;
        let r = client.request(RequestId { client: 1, seq: 3 }, incident()).await;
        assert!(r.is_ok_and(|r| r.replied_by == 2), "node 1 is full, node 2 plans");

        let nobody = { tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string() };
        let client = Client::connect(&[a, nobody], PATIENT);
        client.set_on_busy(OnBusy::Fail);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let started = Instant::now();
        assert!(matches!(client.request(RequestId { client: 1, seq: 4 }, incident()).await, Err(ClientError::Busy { .. })));
        assert!(started.elapsed() < Duration::from_millis(2_000), "{:?}", started.elapsed());
    }

    /// D162: a server that is connected and says nothing is waited for until the timeout, then the refusal
    /// of the others counts; at the deadline the caller learns that the service was overloaded.
    #[tokio::test]
    async fn a_silent_server_is_waited_for_and_the_deadline_names_the_overload() {
        let (a, _) = busy_server(1, 100).await;
        let (b, _) = quiet_until(usize::MAX).await;
        let client = Client::connect(&[a, b], ClientConfig { timeout_ms: 100, max_timeout_ms: 100, deadline_ms: 600 });
        all_open(&client).await;
        let started = Instant::now();
        let e = client.request(RequestId { client: 1, seq: 5 }, incident()).await;
        assert!(matches!(e, Err(ClientError::Busy { retries, .. }) if retries >= 1), "{e:?}");
        assert!(started.elapsed() >= Duration::from_millis(600));
    }

    /// A retry is the same request: the same bytes on the wire, and a longer wait each time.
    /// A server whose connection was lost gets what it is owed on the next one at once, not when a retry timer that has
    /// grown fires: the requests that wait, and the `Take`s it has not acknowledged (D173).
    #[tokio::test]
    async fn what_is_owed_is_sent_at_once_on_a_new_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let cfg = ClientConfig { timeout_ms: 30_000, max_timeout_ms: 30_000, deadline_ms: 60_000 };
        let client = Arc::new(Client::connect(&[addr], cfg));
        let (mut s, _) = listener.accept().await.unwrap();
        let (first, second) = (RequestId { client: 1, seq: 1 }, RequestId { client: 1, seq: 2 });
        let c = client.clone();
        tokio::spawn(async move { c.request(first, incident()).await });
        let sent = read_frame(&mut s).await.unwrap();
        // The plan for it comes, its `Take` is not acknowledged; a second request is not answered.
        let result = OpResult::Plan { plan: Plan::default(), worker: 1, attempt: 1 };
        write_frame(&mut s, &encode(&Frame::Reply(NodeReply::Response { id: first, node: 1, result }))).await.unwrap();
        let take = read_frame(&mut s).await.unwrap();
        let c = client.clone();
        tokio::spawn(async move { c.request(second, incident()).await });
        let waiting = read_frame(&mut s).await.unwrap();
        assert_ne!(sent, waiting);
        drop(s);
        let (mut s, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await.expect("a new connection").unwrap();
        let mut again = Vec::new();
        for _ in 0..2 {
            again.push(tokio::time::timeout(Duration::from_secs(5), read_frame(&mut s)).await.expect("sent at once").unwrap());
        }
        assert_eq!(again, vec![waiting, take]);
        // And once the network of a client that was cut off is back.
        client.set_cut(true);
        client.set_cut(false);
        for k in 0..2 {
            let f = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut s)).await.expect("sent at once").unwrap();
            assert_eq!(f, again[k]);
        }
    }

    #[tokio::test]
    async fn a_resend_is_the_same_bytes_and_waits_longer_each_time() {
        let (a, seen) = quiet_until(4).await;
        let client = Client::connect(&[a], ClientConfig { timeout_ms: 50, max_timeout_ms: 200, deadline_ms: 10_000 });
        // Let the link connect, so that the first send is not held back and the first wait is a full one.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let reply = client.request(RequestId { client: 7, seq: 42 }, incident()).await.unwrap();
        assert_eq!(reply.retries, 3, "answered on the fourth copy");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 4);
        assert!(seen.iter().all(|(_, bytes)| *bytes == seen[0].1), "every copy is byte for byte the first");
        let waits: Vec<u128> = seen.windows(2).map(|w| (w[1].0 - w[0].0).as_millis()).collect();
        // 50 ms, then 100 ms and 200 ms (each plus jitter). Lower bounds only: a busy machine can only add to them.
        assert!(waits[0] >= 40 && waits[1] >= 90 && waits[2] >= 180, "waits {waits:?}");
        assert!(waits[2] > waits[0], "waits {waits:?}");
    }

    /// Design log D86, the race itself: two servers' plans read on two links at the same moment. Each
    /// request ends with one plan taken, the same one for the caller and for both servers, and the
    /// other plan is answered with `NotTaken`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_plans_at_the_same_moment_take_only_one() {
        const REQUESTS: u64 = 300;
        let (a, seen_a) = stand_in(1, 0, 1).await;
        let (b, seen_b) = stand_in(2, 0, 1).await;
        let client = Client::connect(&[a, b], ClientConfig { timeout_ms: 5_000, max_timeout_ms: 5_000, deadline_ms: 20_000 });
        let calls: Vec<_> = (0..REQUESTS)
            .map(|seq| {
                let client = client.clone();
                tokio::spawn(async move {
                    let id = RequestId { client: 1, seq };
                    match client.request(id, incident()).await.unwrap().result {
                        OpResult::Plan { worker, .. } => (id, worker),
                        other => panic!("expected a plan, got {other:?}"),
                    }
                })
            })
            .collect();
        let mut returned = HashMap::new();
        for call in calls {
            let (id, worker) = call.await.unwrap();
            returned.insert(id, worker);
        }
        // Every request was answered by both servers, so each has one plan taken and one later plan.
        let settled = Instant::now();
        while client.not_taken() + client.duplicates() < REQUESTS && settled.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!((client.not_taken(), client.duplicates()), (REQUESTS, 0), "the second plan always finds the first one taken");
        tokio::time::sleep(Duration::from_millis(100)).await;
        for seen in [&seen_a, &seen_b] {
            let seen = seen.lock().unwrap();
            let mut takes = 0;
            for (_, m) in seen.iter() {
                if let ClientMsg::Take { request, worker, .. } = m {
                    takes += 1;
                    assert_eq!(returned[request], *worker, "the servers are told the plan the caller got");
                }
            }
            assert_eq!(takes, REQUESTS, "one Take for each request, with no re-send");
        }
    }

    /// A known limit (design log D92 has the crash case): once the caller has its timeout, a plan that
    /// arrives later is not taken. No `Take` is sent, so the servers are not told that nobody wants it.
    #[tokio::test]
    async fn a_plan_after_the_deadline_is_not_taken() {
        // One send only (the first wait ends at the deadline), so that a `Take` would not queue behind
        // re-sent requests at this server, which handles one message at a time.
        let (a, seen) = stand_in(1, 200, 1).await;
        let client = Client::connect(&[a], ClientConfig { timeout_ms: 100, max_timeout_ms: 100, deadline_ms: 100 });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let id = RequestId { client: 1, seq: 13 };
        assert!(matches!(client.request(id, incident()).await, Err(ClientError::Timeout { .. })));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(client.duplicates(), 1, "the late plan did arrive");
        assert!(takes(&seen).is_empty(), "and no Take went out for it");
        assert_eq!(client.not_taken(), 0);
        assert!(client.inner.taken.lock().unwrap().is_empty());
        assert_eq!(client.pending(), 0);
    }
}
