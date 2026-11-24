//! The peers' side of Phase 2 (design log D100-D159). Each student owns some of these modules
//! (`docs/phase2-work-distribution.md`); the transport and the shared contract (student 1) are added
//! here as they arrive.
//!
//! - `reconcile`: claims made offline, conflicts and their resolution (student 4, D130-D139).

pub mod reconcile;
#[cfg(test)]
mod reconcile_sim;
