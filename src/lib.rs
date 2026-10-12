//! RescueMesh: a three-peer cloud for simulated smart-campus emergency coordination.
//!
//! Module map (and the Phase 1 role that owns each):
//! - `net`, `util`, `types`  transport, framing, shared types            (A)
//! - `raft`                  election, replication, storage, snapshots   (B, C)
//! - `sm`, `planner`         replicated state machine, response planner  (D)
//! - `select`, `loadmon`     worker election by metric bids              (E)
//! - `client`, `stats`       client middleware, experiment statistics    (F)
//! - `node`                  the event loop that ties them together
//! - `baseline`              Bully and ring elections from the survey, for comparison only

pub mod baseline;
pub mod client;
pub mod loadmon;
pub mod net;
pub mod node;
pub mod planner;
pub mod raft;
pub mod select;
pub mod sm;
pub mod stats;
pub mod types;
pub mod util;
