# Phase 2 integration: what is connected, and what is left

Kept by role 6 (integration, design log D159). State on 2026-12-01, branch `p2-integration`: every
role's Phase 2 branch is merged (students 1 to 5), and everything builds and passes (370 library unit
tests, 16 end-to-end suites; GitHub CI green). The whole tree also type-checks for Windows (`cargo
check --target x86_64-pc-windows-gnu --all-targets`); the Windows test run itself is still to do.

## Connected

| From | To | How | Test |
|---|---|---|---|
| Student 3's reconnection | Student 6's incident view | `impl offline::IncidentSink for IncidentView` (D159) | `tests/p2_integration.rs` |
| Student 3's offline claims | Student 4's reconciliation | the offline log keeps the contract's `OfflineClaim` (row key, lease, `acted`); `reconcile::LiveReconciler` implements `offline::Reconciler`: Held, Refused, Reconciling or Expired per claim (D138-D139, students 3 and 4) | `an_offline_peer_claims_restarts_reconnects_and_reconciles_through_its_offline_log` (`tests/claims.rs`); the demo's scenario 3 |
| The workload's peers | Student 2's dissemination | `PeerWorld` tells a zone through `peer::gossip`: the split list, or random push with `--gossip random` (D113, student 2) | student 2's tests in `peer::gossip` and `peer::workload`; `tests/gossip_cross_pending.rs` |
| The workload's peers | Student 1's `PeerHost`: the TCP link and the rows on one address | `rm-load --peers N --p2p tcp` (D103, D159) | `tests/p2_link_cross.rs`; `rm-load` runs |
| Student 4's `rm-conflict`, student 3's `offline_peer` | the demo | scenarios 4 and 3 of `scripts/demo-phase2.sh` | the whole demo, run end to end |

The two hand-offs this file proposed on 2026-11-29 are done:

- the owners joined the two `OfflineClaim` types themselves, as proposed (D139);
- student 1 built `PeerHost` (D103), which `rm-load` now uses.

Over TCP an offline peer is out of coverage on its row and its link together (`PeerHost::set_online`).
Its process keeps running, as on the fake network.

## Left

1. **The workload's held updates (students 3 and 6).** `peer::workload` still keeps its own simplest
   store for what the link gave up on: the newest envelope per incident and kind, per receiver. Student
   3's `peer::pending` is the real one. Swapping it in changes what the campaign measures, so it needs
   a comparison run before and after.
2. **Held updates travel on their own protocol (students 1 and 3).** Student 3's held-update store
   talks over a small TCP protocol of its own (`pending::net`), not in the contract's envelopes over
   `PeerLink`. It works and is tested. Moving it onto the contract would let one listener carry
   everything. It is a choice for students 1 and 3, not a defect.
3. **Reviews the owners asked for** (each entry's "Left to the team"):
   - student 5 reviews the `serve_claims` hookup (D103);
   - student 3 reviews the changes to `offline.rs` (D139).
4. **On the lab PCs:**
   - the campaign (`tools/p2_campaign.sh` with `NODES`);
   - student 2's dissemination tests (`docs/p2-gossip-lab-test-plan.md`);
   - student 1's `rm-p2pbench`;
   - the Windows test run.
