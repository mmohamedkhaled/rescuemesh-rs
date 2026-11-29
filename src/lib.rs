//! RescueMesh: a three-peer cloud for simulated smart-campus emergency coordination.
//!
//! Module map (and the Phase 1 role that owns each):
//! - `net`, `util`, `types`  transport, framing, shared types            (A)
//! - `paxos`                 the shared log: per-slot Paxos, any peer proposes, no
//!                           coordinator; storage, catch-up, snapshots    (B, C)
//! - `sm`, `planner`         replicated state machine, response planner  (D)
//! - `select`, `loadmon`     worker election by metric bids              (E)
//! - `client`, `stats`       client middleware, experiment statistics    (F)
//! - `node`                  the event loop that ties them together
//! - `peer`                  peer-to-peer messages between clients (Phase 2, student 1)
//! - `raft`                  Raft, the earlier design: kept for comparison only, not used by rm-node
//! - `baseline`              Bully and ring elections from the survey, for comparison only
//! - `peer`                  Phase 2, the peers' side: claims made offline and reconciliation (student 4)

pub mod baseline;
pub mod client;
pub mod directory;
pub mod loadmon;
pub mod net;
pub mod node;
pub mod paxos;
pub mod peer;
pub mod planner;
pub mod raft;
pub mod select;
pub mod sm;
pub mod stats;
pub mod trace;
pub mod types;
pub mod util;
