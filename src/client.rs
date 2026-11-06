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
//! Parallelization model: one `Client` owns one TCP connection per cloud peer
//! and may be shared by any number of concurrent tasks (simulated users).
//!
//! The directory (design log D77) uses the same links: a client's own row goes to every peer
//! (`dir_send`), and a query goes to every peer and takes the first answer (`dir_query`).

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::directory::msg::{DirMsg, Query, Row, Update};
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
}

/// Callers waiting for one request, and when the first of them asked. Usually one caller; two tasks that
/// ask for the same request both wait.
struct Waiting {
    started: Instant,
    txs: Vec<oneshot::Sender<(NodeId, OpResult)>>,
}

type Pending = Mutex<HashMap<RequestId, Waiting>>;

/// The plan taken for a request, kept until the request's deadline to answer later plans.
struct Taken {
    worker: NodeId,
    attempt: u32,
    plan: Plan,
    /// Which servers have acknowledged the `Take`, by link.
    acked: Vec<bool>,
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
            pending: Mutex::new(HashMap::new()),
            duplicates: AtomicU64::new(0),
            queries: Mutex::new(HashMap::new()),
            next_qid: AtomicU64::new(1),
            cfg,
            taken: Mutex::new(HashMap::new()),
            not_taken: AtomicU64::new(0),
            take_resends: AtomicU64::new(0),
            take_unacked: AtomicU64::new(0),
        });
        for (i, (addr, rx)) in addrs.iter().zip(rxs).enumerate() {
            tokio::spawn(link(i, addr.clone(), rx, inner.clone()));
        }
        Client { inner }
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

    /// Perform one operation, retrying until an answer arrives or the deadline passes.
    pub async fn request(&self, id: RequestId, op: ClientOp) -> Result<Reply, ClientError> {
        crate::trace::event(id, "middleware.request", || serde_json::json!({"operation":match &op { ClientOp::SubmitIncident(_) => "submit", ClientOp::OfferResource(_) => "offer", ClientOp::GetStatus(_) => "status" }}));
        let bytes = encode(&Frame::Client(ClientMsg::Request { id, op }));
        // If the caller gives up (drops this future), the entry must not stay behind. Declared
        // before the channel, so the receiver is dropped first and the guard can tell it is gone.
        let _forget = Forget { inner: &self.inner, id };
        let (tx, mut rx) = oneshot::channel();
        let started = Instant::now();
        self.inner.pending.lock().unwrap().entry(id).or_insert_with(|| Waiting { started, txs: Vec::new() }).txs.push(tx);
        let mut timeout = self.inner.cfg.timeout_ms;
        let mut retries = 0;
        loop {
            crate::trace::event(id, "middleware.multicast_queued", || serde_json::json!({"peers":self.inner.links.len(),"retry":retries}));
            for l in &self.inner.links {
                let _ = l.send(bytes.clone());
            }
            match tokio::time::timeout(Duration::from_millis(timeout), &mut rx).await {
                Ok(Ok((node, result))) => {
                    crate::trace::event(id, "middleware.complete", || serde_json::json!({"node":node,"latency_us":started.elapsed().as_micros() as u64,"retries":retries}));
                    return Ok(Reply { result, replied_by: node, latency_us: started.elapsed().as_micros() as u64, retries });
                }
                Ok(Err(_)) | Err(_) => {
                    if started.elapsed().as_millis() as u64 >= self.inner.cfg.deadline_ms {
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
    /// An answer to request `id` from the server on link `from`. The first answer goes to the callers;
    /// if it is a plan, it is taken: `Take` goes to every server before the callers get it.
    fn on_response(self: &Arc<Self>, from: usize, id: RequestId, node: NodeId, result: OpResult) {
        crate::trace::event(id, "tcp.response_decoded", || serde_json::json!({"node":node,"link":from}));
        let first = {
            let mut pending = self.pending.lock().unwrap();
            let waiting = pending.remove(&id);
            if let (Some(w), OpResult::Plan { plan, worker, attempt }) = (&waiting, &result) {
                // Recorded while the request is still marked as waiting, so that a second plan read on
                // another link at the same moment finds it taken.
                let rec = Taken { worker: *worker, attempt: *attempt, plan: plan.clone(), acked: vec![false; self.links.len()] };
                self.taken.lock().unwrap().insert(id, rec);
                let deadline = w.started + Duration::from_millis(self.cfg.deadline_ms);
                let take = encode(&Frame::Client(ClientMsg::Take { request: id, worker: *worker, attempt: *attempt, plan: plan.clone() }));
                crate::trace::event(id, "middleware.take_queued", || serde_json::json!({"worker":worker,"attempt":attempt,"peers":self.links.len()}));
                for l in &self.links {
                    let _ = l.send(take.clone());
                }
                tokio::spawn(resend_takes(self.clone(), id, take, deadline));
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
            OpResult::Plan { worker, attempt, .. } => {
                self.taken.lock().unwrap().get(&id).filter(|t| (t.worker, t.attempt) != (*worker, *attempt)).map(|t| (t.worker, t.attempt, t.plan.clone()))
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
async fn resend_takes(inner: Arc<Inner>, id: RequestId, take: Vec<u8>, deadline: Instant) {
    let mut timeout = inner.cfg.timeout_ms;
    loop {
        let now = Instant::now();
        tokio::time::sleep(Duration::from_millis(timeout).min(deadline.saturating_duration_since(now))).await;
        let unacked: Vec<usize> = match inner.taken.lock().unwrap().get(&id) {
            Some(t) => t.acked.iter().enumerate().filter(|(_, a)| !**a).map(|(i, _)| i).collect(),
            None => return,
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
    inner.taken.lock().unwrap().remove(&id);
}

async fn link(index: usize, addr: String, mut rx: mpsc::UnboundedReceiver<Vec<u8>>, inner: Arc<Inner>) {
    loop {
        if let Ok(stream) = TcpStream::connect(&addr).await {
            let _ = stream.set_nodelay(true);
            let (mut rd, wr) = stream.into_split();
            let (closed_tx, mut closed_rx) = oneshot::channel::<()>();
            let reader_inner = inner.clone();
            let reader = tokio::spawn(async move {
                while let Ok(bytes) = read_frame(&mut rd).await {
                    match bincode::deserialize::<Frame>(&bytes) {
                        Ok(Frame::Reply(NodeReply::Response { id, node, result })) => reader_inner.on_response(index, id, node, result),
                        Ok(Frame::Reply(NodeReply::TakeAck { request })) => {
                            crate::trace::event(request, "middleware.take_ack", || serde_json::json!({"link":index}));
                            if let Some(t) = reader_inner.taken.lock().unwrap().get_mut(&request) {
                                t.acked[index] = true;
                            }
                        }
                        Ok(Frame::Reply(NodeReply::Dir(DirMsg::QueryResult { qid, server, rows }))) => match reader_inner.queries.lock().unwrap().remove(&qid) {
                            Some(tx) => {
                                let _ = tx.send((server, rows));
                            }
                            None => {
                                reader_inner.duplicates.fetch_add(1, Ordering::Relaxed);
                            }
                        },
                        _ => {}
                    }
                }
                let _ = closed_tx.send(());
            });
            let mut w = BufWriter::new(wr);
            'conn: loop {
                tokio::select! {
                    msg = rx.recv() => {
                        let Some(first) = msg else { reader.abort(); return };
                        if write_frame(&mut w, &first).await.is_err() {
                            break;
                        }
                        crate::trace::encoded(&first, "tcp.client_buffered", || serde_json::json!({"peer":addr,"bytes":first.len()+4}));
                        while let Ok(more) = rx.try_recv() {
                            if write_frame(&mut w, &more).await.is_err() {
                                break 'conn;
                            }
                            crate::trace::encoded(&more, "tcp.client_buffered", || serde_json::json!({"peer":addr,"bytes":more.len()+4}));
                        }
                        if w.flush().await.is_err() {
                            break;
                        }
                    }
                    _ = &mut closed_rx => break,
                }
            }
            reader.abort();
        }
        // Requests queued while the peer was unreachable are dropped here; their retry timers re-send them.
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
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let log = log.clone();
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
                                (ack_from > 0 && takes >= ack_from).then_some(NodeReply::TakeAck { request })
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

    /// A retry is the same request: the same bytes on the wire, and a longer wait each time.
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
