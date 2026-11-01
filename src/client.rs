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

/// Callers waiting for each request. Usually one; two tasks that ask for the same request both wait.
type Pending = Mutex<HashMap<RequestId, Vec<oneshot::Sender<(NodeId, OpResult)>>>>;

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
        let inner =
            Arc::new(Inner { links, pending: Mutex::new(HashMap::new()), duplicates: AtomicU64::new(0), queries: Mutex::new(HashMap::new()), next_qid: AtomicU64::new(1), cfg });
        for (addr, rx) in addrs.iter().zip(rxs) {
            tokio::spawn(link(addr.clone(), rx, inner.clone()));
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

    /// Perform one operation, retrying until an answer arrives or the deadline passes.
    pub async fn request(&self, id: RequestId, op: ClientOp) -> Result<Reply, ClientError> {
        let bytes = encode(&Frame::Client(ClientMsg::Request { id, op }));
        // If the caller gives up (drops this future), the entry must not stay behind. Declared
        // before the channel, so the receiver is dropped first and the guard can tell it is gone.
        let _forget = Forget { inner: &self.inner, id };
        let (tx, mut rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().entry(id).or_default().push(tx);
        let started = Instant::now();
        let mut timeout = self.inner.cfg.timeout_ms;
        let mut retries = 0;
        loop {
            for l in &self.inner.links {
                let _ = l.send(bytes.clone());
            }
            match tokio::time::timeout(Duration::from_millis(timeout), &mut rx).await {
                Ok(Ok((node, result))) => {
                    return Ok(Reply { result, replied_by: node, latency_us: started.elapsed().as_micros() as u64, retries });
                }
                Ok(Err(_)) | Err(_) => {
                    if started.elapsed().as_millis() as u64 >= self.inner.cfg.deadline_ms {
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
            waiting.retain(|tx| !tx.is_closed());
            if waiting.is_empty() {
                pending.remove(&self.id);
            }
        }
    }
}

async fn link(addr: String, mut rx: mpsc::UnboundedReceiver<Vec<u8>>, inner: Arc<Inner>) {
    loop {
        if let Ok(stream) = TcpStream::connect(&addr).await {
            let _ = stream.set_nodelay(true);
            let (mut rd, wr) = stream.into_split();
            let (closed_tx, mut closed_rx) = oneshot::channel::<()>();
            let reader_inner = inner.clone();
            let reader = tokio::spawn(async move {
                while let Ok(bytes) = read_frame(&mut rd).await {
                    match bincode::deserialize::<Frame>(&bytes) {
                        Ok(Frame::Reply(NodeReply::Response { id, node, result })) => {
                            let waiting = reader_inner.pending.lock().unwrap().remove(&id);
                            match waiting {
                                Some(txs) => {
                                    for tx in txs {
                                        let _ = tx.send((node, result.clone()));
                                    }
                                }
                                // Another peer already answered this request.
                                None => {
                                    reader_inner.duplicates.fetch_add(1, Ordering::Relaxed);
                                }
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
                        while let Ok(more) = rx.try_recv() {
                            if write_frame(&mut w, &more).await.is_err() {
                                break 'conn;
                            }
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
}
