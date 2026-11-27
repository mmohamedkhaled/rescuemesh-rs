//! the peer side of phase 2: what runs on a client machine next to the cloud client.
//!
//! files and who owns them (docs/phase2-work-distribution.md):
//! - `pending`  updates held for a peer that is offline            (student 3, d120-d129)
//! - `offline`  the local log of an offline client and reconnection (student 3, d120-d129)
//!
//! the transport (`msg`, `net`, `sim`, student 1), gossip (student 2), reconciliation (student 4) and
//! the incident view (student 6) join this module when their branches merge. until then `offline`
//! talks to them through small traits with stubs, as the work plan says.

pub mod offline;
pub mod pending;
