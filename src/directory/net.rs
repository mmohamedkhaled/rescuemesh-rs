//! The directory and claims over TCP. The cores (`Directory`, `Owner`, `ClaimTable`, `ClaimRound`)
//! do no I/O; this module connects them to the network:
//!
//! - `ClaimNet`: a server's links to resource clients, for its workers' claims;
//! - `ClientHost`: one listener and one heartbeat loop for many simulated clients (the simulation
//!   shortcut, design log D79). Their rows go to all three servers, and a claim for one of their
//!   resources is answered from that client's own claim table;
//! - `DirectClaim`: a user client claiming resources itself, with no server in between.
//!
//! Links are lossy, like the peer links (design log D20): what cannot be sent now is dropped, and the
//! claimer's own timer sends it again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use super::claim::{ClaimRound, ClaimStats, ClaimTable, ConflictStats, Contest, RoundConfig, RoundState};
use super::durable::{DurableStore, SavedOwner};
use super::msg::*;
use super::owner::Owner;
use crate::client::Client;
use crate::net::{encode, read_frame, write_frame, MsgClass, NetStats};
use crate::peer::msg::MAX_P2P_FRAME;
use crate::peer::net::P2pAcceptor;
use crate::types::{ClientOp, ContestReport, Frame, RequestId};
use crate::util::{now_ms, Clock};

const LINK_QUEUE: usize = 4_096;
/// A link with nothing to send for this long is closed; the next claim opens it again.
const LINK_IDLE_MS: u64 = 30_000;
const RECONNECT_MS: u64 = 200;
/// Most resource listeners one server keeps links to at a time.
const MAX_LINKS: usize = 4_096;
/// Requests that carry an owner's contest reports to the servers use `client = REPORT_CLIENT | owner`, so
/// they never share an ID with a user's request (design log D132).
pub const REPORT_CLIENT: u64 = 1 << 62;
/// A report the servers did not record is sent again after this long.
const REPORT_RETRY_MS: u64 = 1_000;

// ---------------------------------------------------------------------------
// A server's links to resources
// ---------------------------------------------------------------------------

/// Called with every answer a resource sends back.
pub type OnAnswer = Arc<dyn Fn(ClaimMsg) + Send + Sync>;

/// A server's links to resource listeners, one per address, opened on first use.
pub struct ClaimNet {
    links: HashMap<String, mpsc::Sender<ClaimMsg>>,
    on_answer: OnAnswer,
    silent: Arc<AtomicBool>,
    stats: Arc<NetStats>,
}

impl ClaimNet {
    pub fn new(on_answer: OnAnswer, silent: Arc<AtomicBool>, stats: Arc<NetStats>) -> Self {
        ClaimNet { links: HashMap::new(), on_answer, silent, stats }
    }

    /// Best-effort send. Dropped while this server is silent, when the queue is full, or when the
    /// resource cannot be reached.
    pub fn send(&mut self, addr: &str, mut msg: ClaimMsg) {
        if self.silent.load(Ordering::Relaxed) {
            return;
        }
        if let Some(tx) = self.links.get(addr) {
            match tx.try_send(msg) {
                Ok(()) | Err(TrySendError::Full(_)) => return,
                // The link closed itself after being idle: open it again.
                Err(TrySendError::Closed(m)) => {
                    msg = m;
                    self.links.remove(addr);
                }
            }
        }
        if self.links.len() >= MAX_LINKS {
            self.links.retain(|_, tx| !tx.is_closed());
            if self.links.len() >= MAX_LINKS {
                return;
            }
        }
        let (tx, rx) = mpsc::channel(LINK_QUEUE);
        let _ = tx.try_send(msg);
        tokio::spawn(claim_link(addr.to_string(), rx, self.on_answer.clone(), self.silent.clone(), self.stats.clone()));
        self.links.insert(addr.to_string(), tx);
    }
}

async fn write_claim(w: &mut BufWriter<OwnedWriteHalf>, msg: ClaimMsg, stats: &NetStats) -> bool {
    let bytes = encode(&Frame::Claim(msg));
    stats.add(MsgClass::Claim, bytes.len() + 4);
    stats.add_out(bytes.len() + 4);
    write_frame(w, &bytes).await.is_ok()
}

async fn claim_link(addr: String, mut rx: mpsc::Receiver<ClaimMsg>, on_answer: OnAnswer, silent: Arc<AtomicBool>, stats: Arc<NetStats>) {
    let mut last_used = Instant::now();
    loop {
        if let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(&addr)).await {
            let _ = stream.set_nodelay(true);
            crate::net::give_up_when_dead(&stream);
            let (mut rd, wr) = stream.into_split();
            let (on, quiet, counts) = (on_answer.clone(), silent.clone(), stats.clone());
            let reader = tokio::spawn(async move {
                while let Ok(bytes) = read_frame(&mut rd).await {
                    // In the server's totals whatever it is, as on its listener (design log D104).
                    counts.add_in(bytes.len() + 4);
                    // A silent server hears nothing, answers included.
                    if let Ok(Frame::Claim(m)) = bincode::deserialize::<Frame>(&bytes) {
                        if !quiet.load(Ordering::Relaxed) {
                            on(m);
                        }
                    }
                }
            });
            let mut w = BufWriter::new(wr);
            'conn: loop {
                let first = match tokio::time::timeout(Duration::from_millis(LINK_IDLE_MS), rx.recv()).await {
                    Ok(Some(m)) => m,
                    // Idle, or the server is shutting down.
                    Err(_) | Ok(None) => {
                        reader.abort();
                        return;
                    }
                };
                last_used = Instant::now();
                if !write_claim(&mut w, first, &stats).await {
                    break;
                }
                while let Ok(more) = rx.try_recv() {
                    if !write_claim(&mut w, more, &stats).await {
                        break 'conn;
                    }
                }
                if w.flush().await.is_err() || reader.is_finished() {
                    break;
                }
            }
            reader.abort();
        }
        // The link is down: drop the backlog rather than deliver it late.
        while rx.try_recv().is_ok() {}
        if rx.is_closed() || last_used.elapsed() >= Duration::from_millis(LINK_IDLE_MS) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(RECONNECT_MS)).await;
    }
}

// ---------------------------------------------------------------------------
// Many simulated clients behind one listener
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct HostConfig {
    pub heartbeat_ms: u64,
    /// From the shared configuration (`SharedConfig::lease_ms`).
    pub lease_ms: u64,
    pub retain_ms: u64,
    /// Remember every grant made, and every release that ended a hold, for tests and audits.
    pub record_grants: bool,
}

impl Default for HostConfig {
    fn default() -> Self {
        HostConfig { heartbeat_ms: 2_000, lease_ms: 1_000, retain_ms: 60_000, record_grants: false }
    }
}

struct Hosted {
    owner: Owner,
    table: ClaimTable,
    /// No heartbeats and no answers, as if the process had died.
    stopped: bool,
}

struct HostState {
    clients: BTreeMap<ClientId, Hosted>,
    clock: Clock,
    cfg: HostConfig,
    /// Every `(resource, request, attempt)` that was granted, if `record_grants` is set.
    granted: BTreeSet<(ResourceRef, RequestId, u32)>,
    /// Every hold that began and every hold a release ended, in order, if `record_grants` is set.
    holds: Vec<HoldEvent>,
    store: Option<DurableStore>,
    storage_error: Option<String>,
    /// The whole host is cut off (`ClientHost::set_cut`, design log D144): as in a partition, its
    /// clients answer no claims (D145).
    cut: bool,
    /// Contest reports on their way to the servers, by `(owner, report number)` (design log D132).
    reporting: BTreeSet<(ClientId, u64)>,
}

/// A hold beginning at an owner (a new grant, not a repeated one) or ended by its holder's release.
/// Recorded with `HostConfig::record_grants`, for tests and audits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldEvent {
    pub item: ResourceRef,
    pub request: RequestId,
    pub attempt: u32,
    pub claimer: Claimer,
    /// `true`: the hold began; `false`: a release ended it.
    pub granted: bool,
}

impl HostState {
    /// Never acknowledge a change the recovered owner could forget. An I/O
    /// error fences this host until it is reopened from its durable checkpoint.
    fn persist(&mut self) -> io::Result<()> {
        if let Some(error) = &self.storage_error {
            return Err(io::Error::new(io::ErrorKind::Other, error.clone()));
        }
        if let Some(store) = &mut self.store {
            let owners: Vec<SavedOwner> = self.clients.values().map(|h| SavedOwner::new(h.owner.row().clone(), &h.table)).collect();
            if let Err(error) = store.save(&owners) {
                self.storage_error = Some(error.to_string());
                return Err(error);
            }
        }
        Ok(())
    }

    /// Answer one claim or release. Returns the answer and the owner's new row, if it changed.
    fn handle(&mut self, msg: &ClaimMsg) -> (Option<ClaimMsg>, Option<Update>) {
        if self.storage_error.is_some() || self.cut {
            return (None, None);
        }
        let now = self.clock.ms();
        let item = msg.item();
        let Some(h) = self.clients.get_mut(&item.owner) else {
            // Nobody here by that ID: say so, so the claimer need not wait for its retries.
            let refused = match msg {
                &ClaimMsg::Claim { item, request, attempt, plan, .. } => {
                    Some(ClaimMsg::Refused { item, request, attempt, plan, reason: RefuseReason::NoSuchItem, version: 0, held_for_ms: 0 })
                }
                _ => None,
            };
            return (refused, None);
        };
        // A stopped client is a dead process: it answers nothing.
        if h.stopped {
            return (None, None);
        }
        // A lease that has run out ends before the claim is looked at, so that `before` is the holder now.
        h.table.expire(&mut h.owner, now);
        let before = h.table.holder_of(item.item);
        let answer = h.table.handle(&mut h.owner, msg, now);
        let released = before.is_some() && h.table.holder(item.item).is_none();
        let update = h.owner.poll(now);
        if self.persist().is_err() {
            return (None, None);
        }
        if self.cfg.record_grants {
            let event = |request, attempt, claimer, granted| HoldEvent { item, request, attempt, claimer, granted };
            match (msg, &answer) {
                (&ClaimMsg::Claim { request, attempt, claimer, .. }, Some(ClaimMsg::Granted { .. })) => {
                    self.granted.insert((item, request, attempt));
                    if before != Some((request, attempt, claimer)) {
                        self.holds.push(event(request, attempt, claimer, true));
                    }
                }
                (&ClaimMsg::Release { request, attempt, claimer, .. }, _) if before == Some((request, attempt, claimer)) && released => {
                    self.holds.push(event(request, attempt, claimer, false));
                }
                _ => {}
            }
        }
        (answer, update)
    }

    /// Contest reports not yet on their way: marked as sent, with the request ID each goes with.
    fn take_reports(&mut self) -> Vec<(ClientId, u64, RequestId, ContestReport)> {
        if self.storage_error.is_some() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for (id, h) in self.clients.iter().filter(|(_, h)| !h.stopped) {
            let incarnation = h.owner.row().incarnation;
            for (n, report) in &h.table.contests.reports {
                if self.reporting.insert((*id, *n)) {
                    let request = RequestId { client: REPORT_CLIENT | *id, seq: (incarnation << 20) | (n & 0xF_FFFF) };
                    out.push((*id, *n, request, report.clone()));
                }
            }
        }
        out
    }

    /// Leases that ran out, and every row that is due: changed, or a heartbeat.
    fn due(&mut self) -> Vec<Update> {
        if self.storage_error.is_some() {
            return Vec::new();
        }
        let now = self.clock.ms();
        let mut out = Vec::new();
        for h in self.clients.values_mut().filter(|h| !h.stopped) {
            h.table.expire(&mut h.owner, now);
            out.extend(h.owner.poll(now));
        }
        if self.persist().is_err() {
            Vec::new()
        } else {
            out
        }
    }
}

/// One listener and one heartbeat loop for many clients in one process. Each client has its own row,
/// version and claim table; they share only the address. Claims are routed by `ResourceRef::owner`.
pub struct ClientHost {
    state: Arc<Mutex<HostState>>,
    addr: String,
    servers: Client,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl ClientHost {
    /// Listen on `listen`. Rows carry `advertise` as the address claims go to, or the address bound
    /// if it is `None`. Rows are sent to the servers `servers` is connected to.
    /// This constructor is ephemeral for simulations. Use `start_persistent`
    /// when stable resource IDs must survive an owner-process restart.
    pub async fn start(listen: &str, advertise: Option<&str>, servers: Client, cfg: HostConfig) -> io::Result<ClientHost> {
        Self::start_internal(listen, advertise, servers, cfg, None, None).await
    }

    /// Like `start`, and a connection whose first frame is P2P goes to the TCP peer link, whole
    /// (design log D103): one address takes claims and direct messages, as `Row::addr` says (D141).
    pub async fn start_with_p2p(listen: &str, advertise: Option<&str>, servers: Client, cfg: HostConfig, p2p: P2pAcceptor) -> io::Result<ClientHost> {
        Self::start_internal(listen, advertise, servers, cfg, None, Some(p2p)).await
    }

    /// Persist grants before replying and preserve holders across owner restart.
    /// Recovered leases are kept for their full original length on the new
    /// monotonic clock. The state directory must survive restart and belongs to
    /// one host at a time. Corruption refuses startup; write/sync failure fences
    /// all future grants. Consumers must still respect lease expiry; this is not
    /// a fencing token enforced by an external physical actuator.
    pub async fn start_persistent(listen: &str, advertise: Option<&str>, servers: Client, cfg: HostConfig, state_dir: &Path) -> io::Result<ClientHost> {
        Self::start_internal(listen, advertise, servers, cfg, Some(DurableStore::open(state_dir)?), None).await
    }

    async fn start_internal(listen: &str, advertise: Option<&str>, servers: Client, cfg: HostConfig, store: Option<DurableStore>, p2p: Option<P2pAcceptor>) -> io::Result<ClientHost> {
        let listener = TcpListener::bind(listen).await?;
        let addr = advertise.map_or(listener.local_addr()?.to_string(), |a| a.to_string());
        if addr.len() > MAX_ADDR {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "address too long for a row"));
        }
        let tick = Duration::from_millis((cfg.heartbeat_ms / 10).clamp(10, 100));
        let saved = store.as_ref().map(DurableStore::load).transpose()?.unwrap_or_default();
        let clock = Clock::new();
        let mut clients = BTreeMap::new();
        for saved in saved {
            let (mut row, mut table) = saved.table();
            let incarnation = row.incarnation.checked_add(1).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "owner incarnation exhausted"))?.max(now_ms());
            row.addr = addr.clone();
            let mut owner = Owner::new(row, incarnation, cfg.heartbeat_ms);
            table.recover(&mut owner, clock.ms());
            table.set_lease_ms(cfg.lease_ms);
            clients.insert(owner.id(), Hosted { owner, table, stopped: false });
        }
        let mut initial = HostState { clients, clock, cfg, granted: BTreeSet::new(), holds: Vec::new(), store, storage_error: None, cut: false, reporting: BTreeSet::new() };
        initial.persist()?;
        let state = Arc::new(Mutex::new(initial));
        let mut tasks = Vec::new();
        let (st, srv) = (state.clone(), servers.clone());
        tasks.push(tokio::spawn(async move {
            let mut sessions = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        sessions.spawn(serve_claims(stream, st.clone(), srv.clone(), p2p.clone()));
                    }
                    _ = sessions.join_next(), if !sessions.is_empty() => {}
                }
            }
        }));
        let (st, srv) = (state.clone(), servers.clone());
        tasks.push(tokio::spawn(async move {
            let mut every = tokio::time::interval(tick);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                every.tick().await;
                let due = st.lock().unwrap().due();
                for u in &due {
                    srv.dir_send(u);
                }
                send_reports(&st, &srv);
            }
        }));
        Ok(ClientHost { state, addr, servers, tasks })
    }

    /// The address in every hosted row.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Start a client: version 1 of a new incarnation (the wall clock in ms, so a client added again
    /// later has a higher one). Its row goes to the servers at once.
    pub fn add(&self, mut row: Row) -> ClientId {
        row.addr = self.addr.clone();
        let id = row.id;
        let update = {
            let mut st = self.state.lock().unwrap();
            let (hb, lease, retain) = (st.cfg.heartbeat_ms, st.cfg.lease_ms, st.cfg.retain_ms);
            if st.store.is_some() && st.clients.contains_key(&id) {
                let now = st.clock.ms();
                let h = st.clients.get_mut(&id).unwrap();
                h.stopped = false;
                h.owner.change(|old| *old = row);
                let held: Vec<u32> = h.owner.row().resources.iter().filter(|it| h.table.holder(it.item).is_some()).map(|it| it.item).collect();
                for item in held {
                    h.owner.set_available(item, false);
                }
                let update = h.owner.poll(now);
                st.persist().expect("persistent owner add failed; host fenced");
                drop(st);
                if let Some(u) = update {
                    self.servers.dir_send(&u);
                }
                return id;
            }
            let incarnation = now_ms().max(st.clients.get(&id).map_or(0, |h| h.owner.row().incarnation + 1));
            let mut owner = Owner::new(row, incarnation, hb);
            let now = st.clock.ms();
            let first = owner.poll(now);
            st.clients.insert(id, Hosted { owner, table: ClaimTable::new(lease, retain), stopped: false });
            st.persist().expect("persistent owner add failed; host fenced");
            first
        };
        if let Some(u) = update {
            self.servers.dir_send(&u);
        }
        id
    }

    /// Change a client's row (zone, capabilities, resources); the new version goes out at once.
    pub fn change(&self, id: ClientId, f: impl FnOnce(&mut Row)) {
        let update = {
            let mut st = self.state.lock().unwrap();
            let now = st.clock.ms();
            let update = st.clients.get_mut(&id).filter(|h| !h.stopped).and_then(|h| {
                h.owner.change(f);
                h.owner.poll(now)
            });
            st.persist().expect("persistent owner change failed; host fenced");
            update
        };
        if let Some(u) = update {
            self.servers.dir_send(&u);
        }
    }

    /// The client says it is going offline, and is removed from this host.
    pub fn leave(&self, id: ClientId) {
        let update = {
            let mut st = self.state.lock().unwrap();
            let update = if st.store.is_some() {
                // Retain holders even when this resource leaves: reusing the ID
                // or restarting must not revoke a lease already in use.
                st.clients.get_mut(&id).filter(|h| !h.stopped).map(|h| {
                    h.stopped = true;
                    h.owner.leave()
                })
            } else {
                st.clients.remove(&id).filter(|h| !h.stopped).map(|mut h| h.owner.leave())
            };
            st.persist().expect("persistent owner leave failed; host fenced");
            update
        };
        if let Some(u) = update {
            self.servers.dir_send(&u);
        }
    }

    /// The client stops without a word: no more heartbeats, no more answers. The servers expire it.
    pub fn stop(&self, id: ClientId) {
        if let Some(h) = self.state.lock().unwrap().clients.get_mut(&id) {
            h.stopped = true;
        }
    }

    /// The client is cut off (design log D144): like `stop`, no heartbeats and no answers to claims,
    /// so the servers expire it, but it keeps its row and can `reconnect`.
    pub fn disconnect(&self, id: ClientId) {
        self.stop(id);
    }

    /// A disconnected client is back: it sends its row at once. A server that expired it takes the
    /// same key back (D77), and so do subscribers' views (D140). Leases that ran out while it was away
    /// end first, so the row it sends is the row as it is now, with a new version if that freed an
    /// item (design log D145).
    pub fn reconnect(&self, id: ClientId) {
        let update = {
            let mut st = self.state.lock().unwrap();
            let now = st.clock.ms();
            let update = st.clients.get_mut(&id).filter(|h| h.stopped).map(|h| {
                h.stopped = false;
                h.table.expire(&mut h.owner, now);
                h.owner.poll(now).unwrap_or_else(|| Update::Publish(h.owner.row().clone()))
            });
            if update.is_some() && st.persist().is_err() {
                None
            } else {
                update
            }
        };
        if let Some(u) = update {
            self.servers.dir_send(&u);
        }
    }

    pub fn row(&self, id: ClientId) -> Option<Row> {
        self.state.lock().unwrap().clients.get(&id).map(|h| h.owner.row().clone())
    }

    /// The IDs of the clients this host holds, in order.
    pub fn ids(&self) -> Vec<ClientId> {
        let mut ids: Vec<ClientId> = self.state.lock().unwrap().clients.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Cut the whole host off, or reconnect it (`Client::set_cut`, design log D144): its heartbeats
    /// are lost meanwhile, so the servers expire its clients, and its clients answer no claims, as in
    /// a partition (D145). On reconnecting, the next heartbeat round sends every row as it is now.
    pub fn set_cut(&self, cut: bool) {
        self.state.lock().unwrap().cut = cut;
        self.servers.set_cut(cut);
    }

    /// Frames this host's link to the servers dropped while cut.
    pub fn cut_dropped(&self) -> u64 {
        self.servers.cut_dropped()
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().clients.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Who holds a resource now, on its owner's clock.
    pub fn holder(&self, item: ResourceRef) -> Option<(RequestId, u32)> {
        let mut st = self.state.lock().unwrap();
        let now = st.clock.ms();
        let h = st.clients.get_mut(&item.owner)?;
        h.table.expire(&mut h.owner, now);
        let holder = h.table.holder(item.item);
        st.persist().expect("persistent owner expiry failed; host fenced");
        holder
    }

    /// Every grant made so far (only with `record_grants`).
    pub fn granted(&self) -> BTreeSet<(ResourceRef, RequestId, u32)> {
        self.state.lock().unwrap().granted.clone()
    }

    /// Every hold that began, and every hold a release ended, in order (only with `record_grants`). The
    /// holds of a plan the client took are never ended by a release: its server keeps the leases and
    /// lets them run out (design log D86).
    pub fn hold_log(&self) -> Vec<HoldEvent> {
        self.state.lock().unwrap().holds.clone()
    }

    /// The contest on a resource, if it is `Reconciling` at its owner (design log D131).
    pub fn contest(&self, item: ResourceRef) -> Option<Contest> {
        let mut st = self.state.lock().unwrap();
        let now = st.clock.ms();
        let h = st.clients.get_mut(&item.owner)?;
        h.table.expire(&mut h.owner, now);
        h.table.contest(item.item).cloned()
    }

    /// What happened to claims made offline, summed over all hosted clients (design log D135).
    pub fn conflict_stats(&self) -> ConflictStats {
        let st = self.state.lock().unwrap();
        let mut s = ConflictStats::default();
        for h in st.clients.values() {
            let t = &h.table.contests.stats;
            s.spec_granted += t.spec_granted;
            s.spec_past_overlap += t.spec_past_overlap;
            s.spec_granted_changed += t.spec_granted_changed;
            s.spec_repeated += t.spec_repeated;
            s.spec_stale += t.spec_stale;
            s.contests_opened += t.contests_opened;
            s.contest_losers += t.contest_losers;
            s.withdrawn += t.withdrawn;
            s.closed_withdrawn += t.closed_withdrawn;
            s.closed_lease += t.closed_lease;
            s.reconciling_ms += t.reconciling_ms;
            s.reconciling_ms_withdrawn += t.reconciling_ms_withdrawn;
            s.refused_contested += t.refused_contested;
            s.ignored_withdrawals += t.ignored_withdrawals;
        }
        s
    }

    /// Contest reports the shared log has not acknowledged yet.
    pub fn pending_reports(&self) -> usize {
        self.state.lock().unwrap().clients.values().map(|h| h.table.contests.reports.len()).sum()
    }

    /// The claim tables' counters, summed over all hosted clients.
    pub fn claim_stats(&self) -> ClaimStats {
        let st = self.state.lock().unwrap();
        let mut s = ClaimStats::default();
        for h in st.clients.values() {
            let t = &h.table.stats;
            s.granted += t.granted;
            s.repeated += t.repeated;
            s.refused_same_request += t.refused_same_request;
            s.refused_held += t.refused_held;
            s.refused_superseded += t.refused_superseded;
            s.refused_unknown += t.refused_unknown;
            s.released += t.released;
            s.ignored_releases += t.ignored_releases;
            s.expired += t.expired;
        }
        s
    }

    /// A new lease length (`SharedConfig::lease_ms`) for grants from now on.
    pub fn set_lease_ms(&self, lease_ms: u64) {
        let mut st = self.state.lock().unwrap();
        st.cfg.lease_ms = lease_ms;
        for h in st.clients.values_mut() {
            h.table.set_lease_ms(lease_ms);
        }
        st.persist().expect("persistent owner configuration failed; host fenced");
    }

    /// An I/O failure stops heartbeats and grants until recovery from disk.
    pub fn storage_error(&self) -> Option<String> {
        self.state.lock().unwrap().storage_error.clone()
    }

    /// Every hosted client leaves, then the listener closes.
    pub fn shutdown(self) {
        let ids: Vec<ClientId> = self.state.lock().unwrap().clients.keys().copied().collect();
        for id in ids {
            self.leave(id);
        }
        for t in &self.tasks {
            t.abort();
        }
    }
}

impl Drop for ClientHost {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// Send each new contest report to the servers, and keep sending it until the shared log holds it
/// (design log D132). The owner forgets a report only then, so a contest is never lost on the way.
fn send_reports(state: &Arc<Mutex<HostState>>, servers: &Client) {
    let reports = state.lock().unwrap().take_reports();
    for (owner, n, request, report) in reports {
        let (st, srv) = (state.clone(), servers.clone());
        tokio::spawn(async move {
            loop {
                if srv.request(request, ClientOp::Reconcile(report.clone())).await.is_ok() {
                    let mut st = st.lock().unwrap();
                    if let Some(h) = st.clients.get_mut(&owner) {
                        h.table.reported(n);
                    }
                    st.reporting.remove(&(owner, n));
                    let _ = st.persist();
                    return;
                }
                tokio::time::sleep(Duration::from_millis(REPORT_RETRY_MS)).await;
            }
        });
    }
}

/// One connection from a claimer: each claim gets its answer on the same connection.
async fn serve_claims(stream: TcpStream, state: Arc<Mutex<HostState>>, servers: Client, p2p: Option<P2pAcceptor>) {
    let (mut rd, wr) = stream.into_split();
    let mut w = BufWriter::new(wr);
    let mut first = true;
    while let Ok(bytes) = read_frame(&mut rd).await {
        let msg = match bincode::deserialize::<Frame>(&bytes) {
            // The first frame decides (D103): a peer's P2P connection goes to the peer link, whole, if
            // this host has one; a frame over the link's own limit closes the connection instead.
            Ok(Frame::P2p(frame)) if std::mem::take(&mut first) && p2p.is_some() => {
                if bytes.len() <= MAX_P2P_FRAME {
                    p2p.unwrap().adopt_after(rd, w.into_inner(), frame);
                }
                return;
            }
            Ok(Frame::Claim(msg)) => msg,
            _ => {
                first = false;
                continue;
            }
        };
        first = false;
        let (answer, update) = state.lock().unwrap().handle(&msg);
        // The owner's row changed (a grant, takeover or release): the servers hear it now, not at
        // the next heartbeat.
        if let Some(u) = update {
            servers.dir_send(&u);
        }
        send_reports(&state, &servers);
        if let Some(a) = answer {
            if write_frame(&mut w, &encode(&Frame::Claim(a))).await.is_err() || w.flush().await.is_err() {
                return;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// A user client claiming directly
// ---------------------------------------------------------------------------

/// A user client claiming resources itself, straight from their owners: the "client to resource"
/// path. The same messages and rules as a server's claims, with `Claimer::Client`.
pub struct DirectClaim {
    pub round: ClaimRound,
    addrs: HashMap<ResourceRef, String>,
    conns: HashMap<String, BufWriter<OwnedWriteHalf>>,
    answers_tx: mpsc::UnboundedSender<ClaimMsg>,
    answers: mpsc::UnboundedReceiver<ClaimMsg>,
    clock: Clock,
    cfg: RoundConfig,
}

impl DirectClaim {
    /// Claim every item (each with its owner's address from the directory) and wait until all are
    /// granted or the round has failed. `round.state()` says which.
    pub async fn run(claimer: ClientId, request: RequestId, attempt: u32, items: &[(ResourceRef, String)], cfg: RoundConfig) -> DirectClaim {
        let clock = Clock::new();
        let refs: Vec<ResourceRef> = items.iter().map(|(r, _)| *r).collect();
        let (round, sends) = ClaimRound::start(request, attempt, 1, Claimer::Client(claimer), &refs, cfg.clone(), clock.ms());
        let (answers_tx, answers) = mpsc::unbounded_channel();
        let addrs = items.iter().cloned().collect();
        let mut c = DirectClaim { round, addrs, conns: HashMap::new(), answers_tx, answers, clock, cfg };
        c.send_all(sends).await;
        let step = Duration::from_millis((c.cfg.retry_ms / 4).max(5));
        while c.round.state() == RoundState::Claiming {
            let out = tokio::select! {
                Some(m) = c.answers.recv() => c.round.on_answer(&m),
                _ = tokio::time::sleep(step) => c.round.tick(c.clock.ms()),
            };
            c.send_all(out).await;
        }
        c
    }

    /// Release everything this claim may hold.
    pub async fn release(&mut self) {
        let out = self.round.release_all();
        self.send_all(out).await;
    }

    /// Whether every item is held now, on this client's own count of the leases.
    pub fn holds_all(&self) -> bool {
        let now = self.clock.ms();
        self.round.state() == RoundState::Held && self.round.items().all(|it| self.round.holds(*it, now))
    }

    async fn send_all(&mut self, msgs: Vec<ClaimMsg>) {
        for m in msgs {
            let Some(addr) = self.addrs.get(&m.item()).cloned() else { continue };
            if !self.conns.contains_key(&addr) {
                let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(&addr)).await else { continue };
                let _ = stream.set_nodelay(true);
                let (mut rd, wr) = stream.into_split();
                let tx = self.answers_tx.clone();
                tokio::spawn(async move {
                    while let Ok(bytes) = read_frame(&mut rd).await {
                        if let Ok(Frame::Claim(m)) = bincode::deserialize::<Frame>(&bytes) {
                            let _ = tx.send(m);
                        }
                    }
                });
                self.conns.insert(addr.clone(), BufWriter::new(wr));
            }
            let w = self.conns.get_mut(&addr).unwrap();
            if write_frame(w, &encode(&Frame::Claim(m))).await.is_err() || w.flush().await.is_err() {
                // Lost; the round sends it again.
                self.conns.remove(&addr);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientConfig;
    use crate::types::ResourceKind;
    use std::sync::atomic::AtomicUsize;
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    fn state_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("rm-persistent-host-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)))
    }

    async fn persistent(path: &Path, cfg: HostConfig) -> ClientHost {
        // Aborting listener tasks releases their connection tasks and OS lock
        // on the next scheduler turn, rather than leaking live claim sessions.
        for _ in 0..100 {
            match ClientHost::start_persistent("127.0.0.1:0", None, Client::connect(&[], ClientConfig::default()), cfg.clone(), path).await {
                Ok(host) => return host,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(e) => panic!("persistent owner startup: {e}"),
            }
        }
        panic!("old persistent owner did not release its OS lock");
    }

    /// A server's claim links count what they write and the answers they read (design log D104): the
    /// claim and the answer cross the wire, so they are in the server's totals.
    #[tokio::test]
    async fn a_server_counts_claims_and_their_answers() {
        let resource = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = resource.local_addr().unwrap().to_string();
        let (item, request) = (ResourceRef { owner: 40, item: 0 }, RequestId { client: 1, seq: 1 });
        let answer = encode(&Frame::Claim(ClaimMsg::Granted { item, request, attempt: 1, plan: 1, lease_ms: 2_000, version: 3 }));
        let d = answer.len() as u64;
        let (tx, mut answers) = mpsc::unbounded_channel();
        let stats = Arc::new(NetStats::default());
        let mut net = ClaimNet::new(Arc::new(move |m| { let _ = tx.send(m); }), Arc::new(AtomicBool::new(false)), stats.clone());
        net.send(&addr, ClaimMsg::Claim { item, request, attempt: 1, plan: 1, claimer: Claimer::Server(1) });
        let (mut s, _) = resource.accept().await.unwrap();
        let c = read_frame(&mut s).await.unwrap().len() as u64;
        write_frame(&mut s, &answer).await.unwrap();
        s.flush().await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(5), answers.recv()).await.expect("the answer within 5 s");
        assert!(matches!(got, Some(ClaimMsg::Granted { .. })));
        let st = stats.snapshot();
        assert_eq!(st.wire_out, (1, c + 4), "the claim");
        assert_eq!(st.wire_in, (1, d + 4), "the answer");
    }

    #[tokio::test]
    async fn persistent_owner_restart_preserves_a_grant_even_with_shorter_new_leases() {
        let path = state_dir();
        let cfg = HostConfig { lease_ms: 2_000, ..HostConfig::default() };
        let host = persistent(&path, cfg).await;
        host.add(resource(40, ResourceKind::Pump));
        let item = ResourceRef { owner: 40, item: 0 };
        let r1 = RequestId { client: 1, seq: 1 };
        let r2 = RequestId { client: 2, seq: 1 };
        let first = DirectClaim::run(1, r1, 1, &[(item, host.addr().to_string())], RoundConfig::default()).await;
        assert!(first.holds_all());
        let old_incarnation = host.row(40).unwrap().incarnation;
        drop(host);
        let recovered = persistent(&path, HostConfig { lease_ms: 10, ..HostConfig::default() }).await;
        assert!(recovered.row(40).unwrap().incarnation > old_incarnation);
        assert_eq!(recovered.holder(item), Some((r1, 1)));
        // Re-adding a row or leaving/rejoining cannot erase an outstanding hold.
        recovered.leave(40);
        recovered.add(resource(40, ResourceKind::Pump));
        assert!(!recovered.row(40).unwrap().resources[0].available);
        let other = DirectClaim::run(2, r2, 1, &[(item, recovered.addr().to_string())], RoundConfig::default()).await;
        assert_eq!(other.round.state(), RoundState::Failed);
        assert!(first.holds_all(), "old consumer's valid lease still exists");
        drop(other);
        drop(recovered);
        drop(first);
        tokio::time::sleep(Duration::from_millis(10)).await;
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn persistent_write_failure_returns_no_grant_and_fences_following_claims() {
        let path = state_dir();
        let host = persistent(&path, HostConfig::default()).await;
        host.add(resource(41, ResourceKind::Medic));
        // A real filesystem create failure, without mocks or changing other data.
        std::fs::create_dir(path.join("owners.next")).unwrap();
        let item = ResourceRef { owner: 41, item: 0 };
        let cfg = RoundConfig { retry_ms: 10, tries: 2 };
        let claim = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(item, host.addr().to_string())], cfg).await;
        assert_eq!(claim.round.state(), RoundState::Failed);
        assert!(claim.round.refusals().is_empty(), "no successful response may precede durability");
        assert!(host.storage_error().is_some());
        let durable = host.state.lock().unwrap().store.as_ref().unwrap().load().unwrap();
        assert!(durable[0].table.holder(0).is_none(), "unacknowledged hold was not in the old checkpoint");
        drop(claim);
        drop(host);
        tokio::time::sleep(Duration::from_millis(10)).await;
        std::fs::remove_dir_all(path).unwrap();
    }

    fn resource(id: ClientId, kind: ResourceKind) -> Row {
        let item = ResourceItem { item: 0, kind, quantity: 1, available: true };
        Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: 3, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] }
    }

    /// Two user clients claim one pump directly over TCP: one is granted, the other refused, and
    /// after a release the second gets it.
    #[tokio::test]
    async fn two_claimers_for_one_resource_over_tcp() {
        let servers = Client::connect(&[], ClientConfig::default());
        let cfg = HostConfig { lease_ms: 5_000, record_grants: true, ..HostConfig::default() };
        let host = ClientHost::start("127.0.0.1:0", None, servers, cfg).await.unwrap();
        host.add(resource(40, ResourceKind::Pump));
        let pump = ResourceRef { owner: 40, item: 0 };
        let items = vec![(pump, host.addr().to_string())];
        let (r1, r2) = (RequestId { client: 1, seq: 1 }, RequestId { client: 2, seq: 1 });

        let mut first = DirectClaim::run(1, r1, 1, &items, RoundConfig::default()).await;
        assert_eq!(first.round.state(), RoundState::Held);
        assert!(first.holds_all());
        let second = DirectClaim::run(2, r2, 1, &items, RoundConfig::default()).await;
        assert_eq!(second.round.state(), RoundState::Failed);
        assert_eq!(second.round.refusals()[0].reason, RefuseReason::Held);
        assert_eq!(host.holder(pump), Some((r1, 1)));
        assert!(!host.row(40).unwrap().resources[0].available, "the row shows the pump taken");

        first.release().await;
        for _ in 0..100 {
            if host.holder(pump).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(host.holder(pump), None, "released by the holder");
        let third = DirectClaim::run(2, r2, 1, &items, RoundConfig::default()).await;
        assert_eq!(third.round.state(), RoundState::Held);
        assert_eq!(host.granted(), [(pump, r1, 1), (pump, r2, 1)].into_iter().collect());
        let s = host.claim_stats();
        assert_eq!((s.granted, s.refused_held, s.released), (2, 1, 1));
    }

    /// A claim for an owner the listener does not host is refused at once. A stopped client answers
    /// nothing, so the claim is sent `tries` times and then given up.
    #[tokio::test]
    async fn unknown_and_stopped_owners() {
        let servers = Client::connect(&[], ClientConfig::default());
        let host = ClientHost::start("127.0.0.1:0", None, servers, HostConfig::default()).await.unwrap();
        let cfg = RoundConfig { retry_ms: 20, tries: 3 };
        let request = RequestId { client: 1, seq: 1 };
        let ghost = ResourceRef { owner: 99, item: 0 };
        let c = DirectClaim::run(1, request, 1, &[(ghost, host.addr().to_string())], cfg.clone()).await;
        assert_eq!(c.round.refusals()[0].reason, RefuseReason::NoSuchItem);

        host.add(resource(41, ResourceKind::Medic));
        host.stop(41);
        let started = Instant::now();
        let c = DirectClaim::run(1, request, 1, &[(ResourceRef { owner: 41, item: 0 }, host.addr().to_string())], cfg).await;
        assert_eq!(c.round.state(), RoundState::Failed);
        assert!(c.round.refusals().is_empty(), "no answer, so no refusal either");
        assert!(started.elapsed() >= Duration::from_millis(40), "given up only after its tries");
    }

    /// Review of 2026-11-17, problem 10: a host cut off with `set_cut` is partitioned, so its clients
    /// answer no claims; once reconnected they answer again.
    #[tokio::test]
    async fn a_cut_host_answers_no_claims() {
        let servers = Client::connect(&[], ClientConfig::default());
        let host = ClientHost::start("127.0.0.1:0", None, servers, HostConfig::default()).await.unwrap();
        host.add(resource(41, ResourceKind::Medic));
        let cfg = RoundConfig { retry_ms: 20, tries: 3 };
        let item = ResourceRef { owner: 41, item: 0 };
        host.set_cut(true);
        let c = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(item, host.addr().to_string())], cfg.clone()).await;
        assert_eq!(c.round.state(), RoundState::Failed, "a cut host granted a claim");
        assert!(c.round.refusals().is_empty(), "no answer at all, as in a partition");
        host.set_cut(false);
        let c = DirectClaim::run(1, RequestId { client: 1, seq: 2 }, 1, &[(item, host.addr().to_string())], cfg).await;
        assert_eq!(c.round.state(), RoundState::Held);
    }

    /// Review of 2026-11-17, problem 11: a client that reconnects publishes its row as it is now. A
    /// lease that ran out while it was disconnected has freed the item.
    #[tokio::test]
    async fn a_reconnected_client_publishes_its_row_as_it_is_now() {
        use crate::types::ClientMsg;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let servers = Client::connect(&[listener.local_addr().unwrap().to_string()], ClientConfig::default());
        let cfg = HostConfig { heartbeat_ms: 200, lease_ms: 300, retain_ms: 60_000, record_grants: false };
        let host = ClientHost::start("127.0.0.1:0", None, servers, cfg).await.unwrap();
        host.add(resource(41, ResourceKind::Medic));
        let (mut srv, _) = listener.accept().await.unwrap();
        let item = ResourceRef { owner: 41, item: 0 };
        let c = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(item, host.addr().to_string())], RoundConfig { retry_ms: 20, tries: 3 }).await;
        assert_eq!(c.round.state(), RoundState::Held);
        host.disconnect(41);
        // The lease (300 ms) runs out while the client is disconnected; read what was sent before.
        let quiet = Instant::now() + Duration::from_millis(600);
        while let Ok(Ok(_)) = tokio::time::timeout_at(quiet.into(), read_frame(&mut srv)).await {}
        host.reconnect(41);
        let row = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let bytes = read_frame(&mut srv).await.unwrap();
                if let Ok(Frame::Client(ClientMsg::Dir(DirMsg::Update(Update::Publish(r))))) = bincode::deserialize::<Frame>(&bytes) {
                    if r.id == 41 {
                        return r;
                    }
                }
            }
        })
        .await
        .unwrap();
        assert!(row.resources[0].available, "the first row after reconnecting shows a lease that ran out: {row:?}");
    }
}
