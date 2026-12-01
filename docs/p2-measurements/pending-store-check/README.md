# The workload's held updates in role 3's pending store, before and after (2026-12-01)

A check of one change, not a campaign. Since 2026-12-01 the workload keeps what the link gave up on
in student 3's `peer::pending::PendingStore` (design log D159, addendum), in place of its own simple
store. This shows the workload still measures the same things.

- **before:** commit `89d444b`. One store of the workload's own, per receiver: the newest envelope per
  incident and kind, at most 256, the oldest dropped first, sent again and forgotten at once.
- **after:** the same tree with the change (`89d444b-dirty` in its log). There is one `PendingStore` per
  sending peer, with student 3's limits (256 updates or 64 KiB per receiver, 4 MiB in all, two minutes
  at most, an incident's TTL). A hand-over is the store's `collect`, then its `ack` only once the link
  delivered every envelope of it; a failed one stays held for the next try.

Both sides ran `EXPERIMENTS=phase2 RUNS=3 P2P=tcp tools/p2_campaign.sh`: 16 Phase 1 users and 1,000 peers
over the TCP link in `PeerHost`, 20 s, one after the other, on the same shared 32-core machine (load
average 32 to 37). `checks.txt` checks every run against its raw data. All 12 runs are OK.

| | before | after |
|---|---|---|
| summaries delivered | 201,643/201,643; 198,570/198,570; 191,017/191,017 | 199,807/199,807; 196,069/196,069; 187,998/187,998 |
| P2P p50 / p99 | 4 / 3,010-3,011 ms | 4 / 3,010 ms |
| held, sent again, received from the store | 261-303, 257-302, 254-298 | 199-261, 199-261, 199-260 |
| held: refused or replaced as obsolete | 1-11 | 0 |
| held: dropped by a limit, age or TTL; left at the end | 0; 0 | 0; 0 |
| held-update latency, min / p50 / p99 | 6.0 s / 7.1-7.3 s / 10.6-10.9 s | 6.0 s / 7.0-7.1 s / 9.6-10.8 s |
| repairs by the reporter (dissemination) | 284-325 | 208-267 |
| Phase 1 p50 / p99, phase2 | 7.7-8.3 / 55-64 ms | 7.1-7.8 / 55-62 ms |
| Phase 1 p50 / p99, phase2-noreport | 6.8 / 19-33 ms | 6.5-6.9 / 16-19 ms |

**What changed, and why.** Nothing the campaign judges: every summary arrives on both sides, at the same
P2P times, and nothing is left held. The counts of the store differ in one way. The old store had one
slot per receiver, incident and kind, whoever sent it, so the acknowledgements of two listeners to the
same reporter shared one slot and the second counted as obsolete. Each sender now holds its own, and no
update was obsolete in these runs. The other differences are within what three runs on a shared machine
vary by.
