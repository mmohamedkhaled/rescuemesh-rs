# `rm-load --p2p tcp` before and after `PeerHost` (2026-12-01)

A check of one change, not a campaign. It shows that moving the workload's TCP peers into role 1's
`PeerHost` (design log D159, addendum of 2026-12-01) keeps what the workload measures.

- **before:** the binaries of merge `2e1d245`: role 2's dissemination is on, and the peers' rows sit in
  a second host next to a bare `TcpLinks`. An offline peer is removed from the link (`remove_peer`).
- **after:** the same tree with the change. The peers live in `PeerHost`, and an offline peer is out of
  coverage (`set_online`) on its row and its link together.

The logs say `2e1d245-dirty` on both sides, because the change was in the working tree. The "before"
binaries were built from the merge itself, before the change.

Both sides ran `EXPERIMENTS=phase2 RUNS=3 P2P=tcp tools/p2_campaign.sh`: 16 Phase 1 users and 1,000
peers, 20 s, one after the other, on the same shared 32-core machine (load average 29 to 40).
`checks.txt` checks every run against its raw data. All 12 runs are OK.

| | before | after |
|---|---|---|
| summaries delivered | 194,134/194,134; 195,025/195,025; 190,859/190,859 | 190,049/190,049; 190,193/190,193; 193,076/193,076 |
| P2P p50 / p99 | 5 / 3,014-3,015 ms | 4 / 3,011-3,012 ms |
| held, then received from the store | 1,026-1,658, 359-617 | 210-243, 207-238 |
| held-update latency, min / p50 | 3.1-3.3 s / 5.4-5.7 s | 6.0 s / 6.9-7.1 s |
| repairs by the reporter (dissemination) | 352-755 | 206-274 |
| frames dropped, as `rm-load` counts them (`p2p_lost`) | 0 | 38,626-42,574, all `offline` |
| Phase 1 p50 / p99, phase2 | 9.2-10.8 / 64-70 ms | 8.9-9.4 / 64-67 ms |
| Phase 1 p50 / p99, phase2-noreport | 6.8-7.0 / 16-24 ms | 6.7-7.2 / 21-27 ms |

**Why the held updates changed.** Before, an offline peer was removed from the link. The workload put
its unfinished sends into the store at once (`PeerWorld::stop_peer`), and they went out again when it came
back 3 s later. Now its process keeps running out of coverage, so a send ends only at the link's give-up
time (`give_up_ms`, 6 s), as on the fake network. Until then the sender keeps resending, so a peer back
within 3 s can get the summary straight from the sender. Only a send that reaches its give-up goes
through the store, so fewer do, and each takes at least 6 s.

**Why the drops appeared.** Frames to or from an out-of-coverage peer are now dropped and counted
(`dropped_offline`, D103), as `SimLinks` counts its own. Before, a frame for a removed peer was counted
only by the link's core (`not_served`), which the workload's drop count does not include. No summary
was lost on either side.
