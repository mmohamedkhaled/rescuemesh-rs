//! Transport: length-prefixed frames over TCP between peers and from clients.
//!
//! Library-provided: TCP sockets and the async runtime (tokio), byte encoding
//! (bincode). Everything above that (framing, reconnection, the "silent" switch,
//! per-class message accounting) is ours.
//!
//! Peer links are deliberately lossy: if a peer is unreachable, queued messages
//! are dropped rather than buffered. The shared log and the bidding protocol both
//! tolerate loss and retry on their own timers, and delivering a backlog of stale
//! messages after a reconnect would only cause confusion.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::node::Event;
use crate::paxos::PaxosMsg;
use crate::directory::msg::DirMsg;
use crate::types::{ClientMsg, Frame, NetCounters, NodeId, NodeReply, PeerMsg};

/// Largest frame accepted; a snapshot is the only large message.
pub const MAX_FRAME: usize = 512 << 20;
/// Frames up to this size are read into a buffer allocated at once.
const SMALL_FRAME: usize = 1 << 20;
const PEER_QUEUE: usize = 8_192;
const RECONNECT_MS: u64 = 100;
const CONNECT_MS: u64 = 2_000;
const DEAD_LINK_MS: u64 = 3_000;

pub type ReplyTx = mpsc::UnboundedSender<NodeReply>;

/// What a client connection's tasks and the node share about it (design log D145). The node gets it
/// with each directory message, so that subscriptions can be tied to their connection.
#[derive(Debug, Default)]
pub struct ClientConn {
    /// A number for this connection, unique in this process.
    pub id: u64,
    /// The client's side has closed: it will send nothing more, so its subscriptions end. Answers
    /// still owed to it are written (a client may half-close after its last request).
    read_closed: AtomicBool,
    /// Rows and changes in directory pushes handed to this connection and not yet written to it.
    dir_queued: AtomicUsize,
}

static NEXT_CONN: AtomicU64 = AtomicU64::new(1);

impl ClientConn {
    pub fn new() -> Arc<ClientConn> {
        Arc::new(ClientConn { id: NEXT_CONN.fetch_add(1, Ordering::Relaxed), ..ClientConn::default() })
    }

    pub fn read_closed(&self) -> bool {
        self.read_closed.load(Ordering::Relaxed)
    }

    pub fn close_read(&self) {
        self.read_closed.store(true, Ordering::Relaxed);
    }

    /// Rows and changes pushed to this connection that it has not written yet: a client that reads
    /// slowly, or not at all, holds them here.
    pub fn dir_backlog(&self) -> usize {
        self.dir_queued.load(Ordering::Relaxed)
    }

    /// The node hands this connection a push of `dir_weight(reply)` rows or changes.
    pub fn queued(&self, reply: &NodeReply) {
        self.dir_queued.fetch_add(dir_weight(reply), Ordering::Relaxed);
    }

    /// `n` rows or changes (`dir_weight`) were written.
    pub fn written(&self, n: usize) {
        if n > 0 {
            let _ = self.dir_queued.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |q| Some(q.saturating_sub(n)));
        }
    }
}

/// The size of a directory push, in rows or changes (at least 1); 0 for any other reply.
pub fn dir_weight(reply: &NodeReply) -> usize {
    match reply {
        NodeReply::Dir(DirMsg::Subscribed { rows, .. }) => rows.len().max(1),
        NodeReply::Dir(DirMsg::Notify { changes, .. }) => changes.len().max(1),
        _ => 0,
    }
}

pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Vec<u8>> {
    let len = r.read_u32().await? as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame too large"));
    }
    if len <= SMALL_FRAME {
        let mut buf = vec![0u8; len];
        r.read_exact(&mut buf).await?;
        return Ok(buf);
    }
    // A large frame is trusted only as far as the bytes that actually arrive: allocating
    // the announced length up front would let any stray connection claim half a gigabyte.
    let mut buf = Vec::new();
    let got = r.take(len as u64).read_to_end(&mut buf).await?;
    if got != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(buf)
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    w.write_u32(bytes.len() as u32).await?;
    w.write_all(bytes).await
}

pub fn encode(frame: &Frame) -> Vec<u8> {
    bincode::serialize(frame).expect("frame serializes")
}

#[derive(Clone, Copy)]
pub enum MsgClass {
    Vote = 0,
    Append = 1,
    Snapshot = 2,
    Bid = 3,
    Forward = 4,
    Ping = 5,
    ClientIn = 6,
    ClientOut = 7,
    DirIn = 8,
    DirOut = 9,
    Claim = 10,
}

/// Counts of messages and bytes sent, by class. Election overhead is read from here. Apart from the
/// classes, every frame read and written at the socket, and every P2P frame read (design log D104).
#[derive(Default)]
pub struct NetStats {
    counts: [AtomicU64; 11],
    bytes: [AtomicU64; 11],
    /// Frames and bytes: read, written, and read as `Frame::P2p`.
    wire: [(AtomicU64, AtomicU64); 3],
}

const WIRE_IN: usize = 0;
const WIRE_OUT: usize = 1;
const P2P_IN: usize = 2;

impl NetStats {
    pub fn add(&self, class: MsgClass, bytes: usize) {
        self.counts[class as usize].fetch_add(1, Ordering::Relaxed);
        self.bytes[class as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }
    fn get(&self, class: MsgClass) -> (u64, u64) {
        (self.counts[class as usize].load(Ordering::Relaxed), self.bytes[class as usize].load(Ordering::Relaxed))
    }

    /// One frame read from a socket, of `bytes` bytes with its length prefix.
    pub fn add_in(&self, bytes: usize) {
        self.wire_add(WIRE_IN, bytes);
    }

    /// One frame written to a socket.
    pub fn add_out(&self, bytes: usize) {
        self.wire_add(WIRE_OUT, bytes);
    }

    /// One frame read that decoded as `Frame::P2p` (also counted by `add_in`).
    pub fn add_p2p_in(&self, bytes: usize) {
        self.wire_add(P2P_IN, bytes);
    }

    fn wire_add(&self, which: usize, bytes: usize) {
        let (frames, total) = &self.wire[which];
        frames.fetch_add(1, Ordering::Relaxed);
        total.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn wire_get(&self, which: usize) -> (u64, u64) {
        let (frames, total) = &self.wire[which];
        (frames.load(Ordering::Relaxed), total.load(Ordering::Relaxed))
    }
    pub fn snapshot(&self) -> NetCounters {
        NetCounters {
            vote: self.get(MsgClass::Vote),
            append: self.get(MsgClass::Append),
            snapshot: self.get(MsgClass::Snapshot),
            bid: self.get(MsgClass::Bid),
            forward: self.get(MsgClass::Forward),
            ping: self.get(MsgClass::Ping),
            client_in: self.get(MsgClass::ClientIn),
            client_out: self.get(MsgClass::ClientOut),
            dir_in: self.get(MsgClass::DirIn),
            dir_out: self.get(MsgClass::DirOut),
            claim: self.get(MsgClass::Claim),
            wire_in: self.wire_get(WIRE_IN),
            wire_out: self.wire_get(WIRE_OUT),
            p2p_in: self.wire_get(P2P_IN),
        }
    }
}

/// The counter classes keep their Raft-era names so results of both designs read the same way
/// (design log D74): `vote` counts Paxos phase 1, `append` phase 2, learning and catch-up,
/// `snapshot` snapshot transfers, `ping` also the `Alive` messages.
fn classify(msg: &PeerMsg) -> MsgClass {
    match msg {
        PeerMsg::Paxos(m) => match m {
            PaxosMsg::Prepare { .. } | PaxosMsg::Promise { .. } | PaxosMsg::Reject { .. } => MsgClass::Vote,
            PaxosMsg::Accept { .. } | PaxosMsg::Accepted { .. } | PaxosMsg::Chosen { .. } | PaxosMsg::Compacted { .. } | PaxosMsg::CatchUp { .. } | PaxosMsg::Slots { .. } => {
                MsgClass::Append
            }
            PaxosMsg::Snapshot { .. } => MsgClass::Snapshot,
            PaxosMsg::Alive { .. } => MsgClass::Ping,
        },
        PeerMsg::Bid(_) | PeerMsg::NoBid { .. } | PeerMsg::AlreadyTaken { .. } => MsgClass::Bid,
        PeerMsg::Ping { .. } | PeerMsg::Pong { .. } => MsgClass::Ping,
        PeerMsg::Dir(_) => MsgClass::DirOut,
    }
}

/// Deliberate message faults on the links to the other peers, switched on for a limited time
/// through the control channel. This is how loss and duplication are tested on a running
/// cluster: the links are TCP, so loss on the wire would only show up as delay.
#[derive(Default)]
pub struct Chaos {
    drop_permille: AtomicU64,
    dup_permille: AtomicU64,
    until_ms: AtomicU64,
    draws: AtomicU64,
    pub dropped: AtomicU64,
    pub duplicated: AtomicU64,
}

/// What to do with one outgoing message.
#[derive(Debug, PartialEq, Eq)]
enum Fate {
    Send,
    Drop,
    SendTwice,
}

impl Chaos {
    pub fn set(&self, drop_permille: u32, dup_permille: u32, until_ms: u64) {
        self.drop_permille.store(drop_permille.min(1_000) as u64, Ordering::Relaxed);
        self.dup_permille.store(dup_permille.min(1_000) as u64, Ordering::Relaxed);
        self.until_ms.store(until_ms, Ordering::Relaxed);
    }

    fn fate(&self, now_ms: u64) -> Fate {
        if now_ms >= self.until_ms.load(Ordering::Relaxed) {
            return Fate::Send;
        }
        let n = self.draws.fetch_add(1, Ordering::Relaxed);
        if crate::util::mix(n) % 1_000 < self.drop_permille.load(Ordering::Relaxed) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            Fate::Drop
        } else if crate::util::mix(n ^ 0xD0B1E) % 1_000 < self.dup_permille.load(Ordering::Relaxed) {
            self.duplicated.fetch_add(1, Ordering::Relaxed);
            Fate::SendTwice
        } else {
            Fate::Send
        }
    }
}

/// Outgoing links to the other cloud peers: to each one a connection for the log and the directory's copies,
/// and one for everything a request waits for. A lost packet of a large log message holds up only what comes
/// after it on its own connection (design log D172).
pub struct PeerNet {
    links: HashMap<(NodeId, Lane), mpsc::Sender<PeerMsg>>,
    silent: Arc<AtomicBool>,
    chaos: Arc<Chaos>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Lane {
    /// Bids, refusals, pings.
    Request,
    /// The log, with its catch-up and snapshots, and directory copies.
    Bulk,
}

fn lane(msg: &PeerMsg) -> Lane {
    match msg {
        PeerMsg::Paxos(_) | PeerMsg::Dir(_) => Lane::Bulk,
        PeerMsg::Bid(_) | PeerMsg::NoBid { .. } | PeerMsg::AlreadyTaken { .. } | PeerMsg::Ping { .. } | PeerMsg::Pong { .. } => Lane::Request,
    }
}

impl PeerNet {
    pub fn start(id: NodeId, peers: &[(NodeId, String)], silent: Arc<AtomicBool>, stats: Arc<NetStats>, chaos: Arc<Chaos>) -> (Self, Vec<tokio::task::JoinHandle<()>>) {
        let mut links = HashMap::new();
        let mut tasks = Vec::new();
        for (peer, addr) in peers {
            for lane in [Lane::Request, Lane::Bulk] {
                let (tx, rx) = mpsc::channel(PEER_QUEUE);
                links.insert((*peer, lane), tx);
                tasks.push(tokio::spawn(peer_writer(id, addr.clone(), rx, stats.clone())));
            }
        }
        (PeerNet { links, silent, chaos }, tasks)
    }

    /// Best-effort send. Dropped when this node is silent, the queue is full, or the link is down.
    pub fn send(&self, to: NodeId, msg: PeerMsg) {
        if self.silent.load(Ordering::Relaxed) {
            return;
        }
        let Some(link) = self.links.get(&(to, lane(&msg))) else { return };
        match self.chaos.fate(crate::util::now_ms()) {
            Fate::Drop => return,
            Fate::SendTwice => {
                let _ = link.try_send(msg.clone());
            }
            Fate::Send => {}
        }
        // Encoding happens on the link's own task: a large Append (a peer catching up) costs
        // milliseconds to serialize, and the event loop must not spend them.
        let _ = link.try_send(msg);
    }
}

/// Serialize one message for the wire and count it.
fn encode_peer(id: NodeId, msg: PeerMsg, stats: &NetStats) -> Vec<u8> {
    let class = classify(&msg);
    let bytes = encode(&Frame::Peer { from: id, msg });
    stats.add(class, bytes.len() + 4);
    stats.add_out(bytes.len() + 4);
    bytes
}

/// Connect to a server, and notice when the connection stops working. TCP retries at doubling intervals: after a
/// network cut of T seconds it can stay quiet for another T, and a connection attempt too. A new one is made instead
/// (design log D173).
pub async fn dial(addr: &str) -> io::Result<TcpStream> {
    let stream = tokio::time::timeout(Duration::from_millis(CONNECT_MS), TcpStream::connect(addr)).await??;
    let _ = stream.set_nodelay(true);
    give_up_when_dead(&stream);
    Ok(stream)
}

/// The connection fails once its other end's TCP has acknowledged nothing for `DEAD_LINK_MS`, whether there is
/// something to send or not (then the kernel asks). A silent server's TCP still acknowledges.
pub fn give_up_when_dead(stream: &TcpStream) {
    let s = socket2::SockRef::from(stream);
    let every = Duration::from_millis(DEAD_LINK_MS / 3);
    let _ = s.set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(every).with_interval(every));
    #[cfg(target_os = "linux")]
    let _ = s.set_tcp_user_timeout(Some(Duration::from_millis(DEAD_LINK_MS)));
}

async fn peer_writer(id: NodeId, addr: String, mut rx: mpsc::Receiver<PeerMsg>, stats: Arc<NetStats>) {
    loop {
        if let Ok(stream) = dial(&addr).await {
            let mut w = BufWriter::with_capacity(64 * 1024, stream);
            'conn: loop {
                let Some(first) = rx.recv().await else { return };
                if write_frame(&mut w, &encode_peer(id, first, &stats)).await.is_err() {
                    break;
                }
                // Coalesce whatever else is queued into one flush.
                while let Ok(more) = rx.try_recv() {
                    if write_frame(&mut w, &encode_peer(id, more, &stats)).await.is_err() {
                        break 'conn;
                    }
                }
                if w.flush().await.is_err() {
                    break;
                }
            }
        }
        // Link is down: discard the backlog instead of delivering it late.
        while rx.try_recv().is_ok() {}
        if rx.is_closed() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(RECONNECT_MS)).await;
    }
}

/// Accept connections from peers and clients and turn their frames into node events.
pub async fn serve(listener: TcpListener, events: mpsc::UnboundedSender<Event>, silent: Arc<AtomicBool>, stats: Arc<NetStats>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        let _ = stream.set_nodelay(true);
        tokio::spawn(connection(stream, events.clone(), silent.clone(), stats.clone()));
    }
}

async fn connection(stream: TcpStream, events: mpsc::UnboundedSender<Event>, silent: Arc<AtomicBool>, stats: Arc<NetStats>) {
    let endpoint = stream.local_addr().ok().map(|v| v.to_string());
    let (mut rd, wr) = stream.into_split();
    // The reply path exists only for client connections; it is created on first use.
    let mut reply: Option<ReplyTx> = None;
    let mut wr = Some(wr);
    // Marked when the client's side closes: the node then ends the client's directory subscriptions
    // (design log D144, D145). The reply writer goes on until every answer owed is written.
    let conn = ClientConn::new();
    loop {
        let Ok(bytes) = read_frame(&mut rd).await else { break };
        // Counted before anything decides about it: whatever crossed the wire is in the total (D104).
        stats.add_in(bytes.len() + 4);
        let Ok(frame) = bincode::deserialize::<Frame>(&bytes) else { break };
        crate::trace::frame(&frame, "tcp.server_decoded", || serde_json::json!({"endpoint":endpoint,"bytes":bytes.len()+4,"silent":silent.load(Ordering::Relaxed)}));
        let ev = match frame {
            Frame::Peer { from, msg } => {
                // A silent node reads and discards: the sender sees no error, only no answer.
                if silent.load(Ordering::Relaxed) {
                    continue;
                }
                Event::Peer(from, msg)
            }
            Frame::Client(msg) => {
                let tx = reply.get_or_insert_with(|| {
                    let (tx, rx) = mpsc::unbounded_channel();
                    tokio::spawn(reply_writer(wr.take().expect("writer unused"), rx, conn.clone(), stats.clone()));
                    tx
                });
                match msg {
                    // The control plane stays reachable so a silent node can still be observed.
                    ClientMsg::Admin(req) => Event::Admin(req, tx.clone()),
                    ClientMsg::Request { id, op } => {
                        if silent.load(Ordering::Relaxed) {
                            continue;
                        }
                        stats.add(MsgClass::ClientIn, bytes.len() + 4);
                        Event::Client { id, op, reply: tx.clone() }
                    }
                    // Directory traffic goes through the same switch, so a silent server's copy
                    // misses updates as it would after a real failure (design log D77). A
                    // subscription is the exception: it is kept and served when the silence ends, as
                    // it would be after a real failure, when the client reconnects and subscribes
                    // again (D145). Otherwise one made during the silence never reached this server.
                    ClientMsg::Dir(msg) => {
                        let subscription = matches!(msg, DirMsg::Subscribe { .. } | DirMsg::Unsubscribe { .. });
                        if silent.load(Ordering::Relaxed) && !subscription {
                            continue;
                        }
                        stats.add(MsgClass::DirIn, bytes.len() + 4);
                        Event::Dir { msg, reply: tx.clone(), conn: conn.clone() }
                    }
                    // The client's choice of plan (design log D84-). A silent server misses it, as it
                    // would after a real failure; the client re-sends until each server acknowledges.
                    ClientMsg::Take { request, worker, attempt, plan } => {
                        if silent.load(Ordering::Relaxed) {
                            continue;
                        }
                        stats.add(MsgClass::ClientIn, bytes.len() + 4);
                        Event::Take { request, worker, attempt, plan, reply: tx.clone() }
                    }
                    ClientMsg::NotTaken { request, worker, attempt, plan } => {
                        if silent.load(Ordering::Relaxed) {
                            continue;
                        }
                        stats.add(MsgClass::ClientIn, bytes.len() + 4);
                        Event::NotTaken { request, worker, attempt, plan }
                    }
                }
            }
            // Claims go to resource clients' listeners, not to servers. A server never takes
            // peer-to-peer traffic either (D100): a peer that has its address by mistake is skipped,
            // and counted, so that "no P2P reached a server" can be shown (D104).
            Frame::P2p(_) => {
                stats.add_p2p_in(bytes.len() + 4);
                continue;
            }
            Frame::Reply(_) | Frame::Claim(_) => continue,
        };
        if let Event::Client { id, .. } = &ev {
            crate::trace::event(*id, "ipc.node_queued", || serde_json::json!({"endpoint":endpoint}));
        }
        if events.send(ev).is_err() {
            break;
        }
    }
    conn.close_read();
}

/// Write the node's replies to one client connection. It ends when every sender is gone or a write
/// fails, not when the client's side closes: a client may half-close after its last request and still
/// read the answers (design log D145; before, 0-9 of 50 such answers arrived).
async fn reply_writer(wr: tokio::net::tcp::OwnedWriteHalf, mut rx: mpsc::UnboundedReceiver<NodeReply>, conn: Arc<ClientConn>, stats: Arc<NetStats>) {
    let mut w = BufWriter::new(wr);
    while let Some(first) = rx.recv().await {
        if crate::trace::enabled() { crate::trace::frame(&Frame::Reply(first.clone()), "tcp.reply_dequeued", || serde_json::json!({})); }
        let n = dir_weight(&first);
        let bytes = encode(&Frame::Reply(first));
        stats.add_out(bytes.len() + 4);
        let ok = write_frame(&mut w, &bytes).await.is_ok();
        conn.written(n);
        if !ok {
            return;
        }
        while let Ok(more) = rx.try_recv() {
            if crate::trace::enabled() { crate::trace::frame(&Frame::Reply(more.clone()), "tcp.reply_dequeued", || serde_json::json!({})); }
            let n = dir_weight(&more);
            let bytes = encode(&Frame::Reply(more));
            stats.add_out(bytes.len() + 4);
            let ok = write_frame(&mut w, &bytes).await.is_ok();
            conn.written(n);
            if !ok {
                return;
            }
        }
        if w.flush().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injected_faults_follow_their_rates_and_stop_on_time() {
        let chaos = Chaos::default();
        assert!((0..1_000).all(|_| chaos.fate(5) == Fate::Send), "off unless switched on");
        chaos.set(100, 200, 1_000);
        let fates: Vec<Fate> = (0..20_000).map(|_| chaos.fate(999)).collect();
        let (dropped, twice) = (fates.iter().filter(|f| **f == Fate::Drop).count(), fates.iter().filter(|f| **f == Fate::SendTwice).count());
        // 10% dropped; of the remaining 90%, 20% sent twice.
        assert!((1_800..2_200).contains(&dropped), "{dropped} of 20000 dropped");
        assert!((3_300..3_900).contains(&twice), "{twice} of 20000 sent twice");
        assert_eq!((chaos.dropped.load(Ordering::Relaxed), chaos.duplicated.load(Ordering::Relaxed)), (dropped as u64, twice as u64));
        assert!((0..1_000).all(|_| chaos.fate(1_000) == Fate::Send), "over when its time is up");
    }

    #[tokio::test]
    async fn frames_of_any_size_round_trip() {
        for len in [0usize, 5, SMALL_FRAME, SMALL_FRAME + 1, 3 * SMALL_FRAME + 17] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let mut wire = Vec::new();
            write_frame(&mut wire, &payload).await.unwrap();
            // Two frames back to back: reading one must not consume the next.
            write_frame(&mut wire, b"next").await.unwrap();
            let mut r = &wire[..];
            assert_eq!(read_frame(&mut r).await.unwrap(), payload, "length {len}");
            assert_eq!(read_frame(&mut r).await.unwrap(), b"next");
        }
    }

    #[tokio::test]
    async fn a_frame_that_announces_more_than_it_sends_is_an_error() {
        // 400 MiB announced, ten bytes sent: the read must fail without trusting the length.
        let mut wire = (400u32 << 20).to_be_bytes().to_vec();
        wire.extend_from_slice(&[7u8; 10]);
        let mut r = &wire[..];
        assert!(read_frame(&mut r).await.is_err());
        // And a length beyond the limit is refused outright.
        let wire = u32::MAX.to_be_bytes().to_vec();
        let mut r = &wire[..];
        assert_eq!(read_frame(&mut r).await.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// A peer that was given a server's address by mistake (design log D100): the server skips its frame
    /// and goes on serving the same connection.
    #[tokio::test]
    async fn a_server_ignores_peer_traffic() {
        use crate::peer::msg::{MsgId, P2pFrame};
        use crate::types::AdminReq;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(serve(listener, tx, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())));
        let mut s = TcpStream::connect(addr).await.unwrap();
        let stray = Frame::P2p(P2pFrame::Ack { from: 9, to: 7, id: MsgId { origin: 7, incarnation: 1, seq: 1 } });
        write_frame(&mut s, &encode(&stray)).await.unwrap();
        write_frame(&mut s, &encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)))).await.unwrap();
        s.flush().await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("an event within 5 s").expect("the server is running");
        assert!(matches!(first, Event::Admin(AdminReq::Status, _)), "the P2P frame was skipped and the connection stayed open");
    }

    // The counters that show the servers carry no P2P (design log D104): every frame read and written,
    // whatever it is, and every P2P frame that reaches a server.

    /// A server on a port of its own: a connection to it, its events, its counters.
    async fn served(silent: bool) -> (TcpStream, mpsc::UnboundedReceiver<Event>, Arc<NetStats>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let stats = Arc::new(NetStats::default());
        tokio::spawn(serve(listener, tx, Arc::new(AtomicBool::new(silent)), stats.clone()));
        (TcpStream::connect(addr).await.unwrap(), rx, stats)
    }

    /// The counters once `cond` holds, waiting up to 5 s.
    async fn counted(stats: &NetStats, cond: impl Fn(&NetCounters) -> bool) -> NetCounters {
        for _ in 0..500 {
            let st = stats.snapshot();
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stats.snapshot()
    }

    async fn next_event(rx: &mut mpsc::UnboundedReceiver<Event>) -> Event {
        tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("an event within 5 s").expect("the server is running")
    }

    fn status_frame() -> Vec<u8> {
        encode(&Frame::Client(ClientMsg::Admin(crate::types::AdminReq::Status)))
    }

    #[tokio::test]
    async fn a_server_counts_every_frame_it_reads() {
        use crate::peer::msg::{MsgId, P2pFrame};
        use crate::types::AdminReq;
        let (mut s, mut rx, stats) = served(false).await;
        let stray = encode(&Frame::P2p(P2pFrame::Ack { from: 9, to: 7, id: MsgId { origin: 7, incarnation: 1, seq: 1 } }));
        let (a, p) = (status_frame().len() as u64, stray.len() as u64);
        for frame in [status_frame(), stray, status_frame()] {
            write_frame(&mut s, &frame).await.unwrap();
        }
        s.flush().await.unwrap();
        for _ in 0..2 {
            assert!(matches!(next_event(&mut rx).await, Event::Admin(AdminReq::Status, _)));
        }
        let st = stats.snapshot();
        assert_eq!(st.wire_in, (3, 2 * (a + 4) + p + 4), "both requests and the stray P2P frame");
        assert_eq!(st.p2p_in, (1, p + 4));
    }

    #[tokio::test]
    async fn a_silent_server_still_counts_what_it_reads() {
        use crate::types::{AdminReq, ClientOp, RequestId};
        let (mut s, mut rx, stats) = served(true).await;
        let id = RequestId { client: 1, seq: 1 };
        let request = encode(&Frame::Client(ClientMsg::Request { id, op: ClientOp::GetStatus(id) }));
        let (r, a) = (request.len() as u64, status_frame().len() as u64);
        write_frame(&mut s, &request).await.unwrap();
        write_frame(&mut s, &status_frame()).await.unwrap();
        s.flush().await.unwrap();
        assert!(matches!(next_event(&mut rx).await, Event::Admin(AdminReq::Status, _)), "the request was skipped");
        let st = stats.snapshot();
        assert_eq!(st.wire_in, (2, r + 4 + a + 4), "a skipped frame still crossed the wire");
        assert_eq!(st.client_in, (0, 0));
    }

    #[tokio::test]
    async fn a_frame_that_does_not_decode_is_counted() {
        let (mut s, _rx, stats) = served(false).await;
        write_frame(&mut s, b"junk").await.unwrap();
        s.flush().await.unwrap();
        assert_eq!(counted(&stats, |st| st.wire_in.0 > 0).await.wire_in, (1, 8));
    }

    #[tokio::test]
    async fn a_server_counts_its_replies() {
        use crate::types::RequestId;
        let (mut s, mut rx, stats) = served(false).await;
        write_frame(&mut s, &status_frame()).await.unwrap();
        s.flush().await.unwrap();
        let Event::Admin(_, reply) = next_event(&mut rx).await else { panic!("an admin request") };
        reply.send(NodeReply::TakeAck { request: RequestId { client: 1, seq: 1 } }).unwrap();
        let m = read_frame(&mut s).await.unwrap().len() as u64;
        assert_eq!(counted(&stats, |st| st.wire_out.0 > 0).await.wire_out, (1, m + 4));
    }

    #[tokio::test]
    async fn a_server_counts_frames_to_other_servers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stats = Arc::new(NetStats::default());
        let (net, _tasks) = PeerNet::start(1, &[(2, addr)], Arc::new(AtomicBool::new(false)), stats.clone(), Arc::new(Chaos::default()));
        net.send(2, PeerMsg::Ping { seq: 1, sent_us: 0 });
        let (mut a, _) = listener.accept().await.unwrap();
        let (mut b, _) = listener.accept().await.unwrap();
        let k = tokio::select! { f = read_frame(&mut a) => f, f = read_frame(&mut b) => f }.unwrap().len() as u64;
        assert_eq!(counted(&stats, |st| st.wire_out.0 > 0).await.wire_out, (1, k + 4));
    }

    /// A large log message that the link cannot get rid of does not hold up a bid or a ping (D172).
    #[tokio::test]
    async fn what_a_request_waits_for_overtakes_the_log() {
        use crate::paxos::PaxosMsg;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (net, _tasks) = PeerNet::start(1, &[(2, addr)], Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default()), Arc::new(Chaos::default()));
        net.send(2, PeerMsg::Paxos(PaxosMsg::Snapshot { index: 1, data: vec![0; 32 << 20] }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        net.send(2, PeerMsg::Ping { seq: 1, sent_us: 0 });
        let (tx, mut rx) = mpsc::unbounded_channel();
        for _ in 0..2 {
            let Ok(Ok((mut s, _))) = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await else { break };
            let tx = tx.clone();
            tokio::spawn(async move {
                let n = s.read_u32().await.unwrap_or(u32::MAX);
                if n < 1_000 {
                    let _ = tx.send(n);
                }
                // The snapshot is never read, and its connection stays open.
                std::future::pending::<()>().await;
            });
        }
        tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("the ping arrives");
    }

    /// What a connection does when the network is cut needs a network (`scripts/netem-lab.sh cutserver:30`); that it is
    /// asked to do it does not.
    #[tokio::test]
    async fn a_connection_to_a_server_gives_up_when_dead() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = dial(&listener.local_addr().unwrap().to_string()).await.unwrap();
        let s = socket2::SockRef::from(&stream);
        assert!(s.keepalive().unwrap());
        #[cfg(target_os = "linux")]
        assert_eq!(s.tcp_user_timeout().unwrap(), Some(Duration::from_millis(DEAD_LINK_MS)));
    }
}
