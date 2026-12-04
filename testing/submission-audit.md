# CSCE 4411 course requirements audit

Source: Group 205's supplied eight-page *RescueMesh: A Cloud-P2P Environment for Smart-Campus Emergency Response and Resource Coordination*, Fall 2026. Baseline `61b5c37`. The candidate changes the resource-advertisement path, remote pending handovers, the demo and the lab verification. Use the patch and lab run name to identify the tested implementation.

| Course pages and requirement | Implementation and verification |
|---|---|
| 2–3. Synthetic data, incident, resource and assignment records, idempotent identifiers | `src/types.rs`, `src/sm.rs` and `src/directory/{msg,claim}.rs` hold reporter, zone, category, severity, timestamps, TTL, status, kind, quantity, availability, holder and lease interval. `RequestId`, owner row incarnation/version and peer message sequence serve different retry scopes. Tests cover conditional commands, late completions and lease expiry. |
| 2–5. Three cloud peers, transparent dispatch, useful planning, distributed election, measured load and parallelism | Client middleware multicasts. Metric bidding elects workers. The planner combines severity/age, route costs, compatible available resources and matching. The replicated log records outcomes. See `src/{client,select,planner,node}.rs`, report sections on architecture and worker election, and `tests/{cluster,direct}.rs`. Client tasks, connection tasks, planner threads and durable log writer are distinguished in the report. |
| 3–5. Failure election, random silence up to 20 seconds, in-flight work, duplicate suppression, rejoin and convergence | `src/node.rs`, `src/node/direct.rs`, `src/paxos/`, and the direct-mode demo. Historical physical evidence includes the 20-second outage; the Phase 2 campaign includes a five-second active-worker silence. |
| 4–5. Replicated discovery, three query types, registration, delayed/duplicate/expired heartbeat, reconstruction and zone moves | `src/directory/`, `tests/directory.rs`, `tests/directory_roles.rs`; demo 5 and physical dir-lab query, converge, recovery and expiry. Consistency is eventual. |
| 2–5. Direct incident and assignment payloads, resource offers, owner grants | IncidentChange carries optional plan. ResourceOffer carries a current resource catalogue. Scenario 1 exercises offers, receipts and claims. The new peer-host integration test obtains a real lease after cloud shutdown. The resource-offers lab case uses a single peer on each client PC, so a peer-sourced claim crosses machines. |
| 4–5. Multiple zones, deduplication, bounded forwarding, acknowledgments | `Query::Listening`, subscribed zones, split lists, seen IDs, hop bound and one repair. Tests cover real TCP and pending-store interaction. Compare T3–T7 and the sweep. Offers fan out once per distinct destination with zero receiver forwards. |
| 3–5. Offline behavior, limits, obsolescence, speculative state, reconciliation | `src/peer/{pending,offline,state,workload}.rs`, `tests/offline.rs`, demo 3. Age, byte/item limits, overwrite rules and restart protocol appear in the report. Cross-host retries use the receiver's current discovery endpoint. |
| 3–5. Time-limited resource and task claims, deliberate conflict, visible reconciliation | `tests/claims.rs`, `tests/cross_offline_reconcile.rs`, demo 4, 20 physical resource and three task runs. An acted-on conflict stays visible until withdrawal or lease end. The soak checks silent double ownership. |
| 4–5. Physical topology, increasing clients and nine demo scenarios | `scripts/demo-direct.sh` 1–4, `scripts/demo-phase2.sh` 1–6, and `scripts/lab-all.sh`. Six physical hosts and separate roles are verified by SSH. Each workload process multiplexes simulated users as tasks; several instances can run with distinct listener ports. A live presentation and each student's oral defense remain team activities. |
| 5–6. Repeated data, request mean/median/p95/p99, throughput, election overhead, fairness, failover, recovery, CPU/RSS/queues/network | Historical Phase 1 campaigns and `docs/phase1-status.md`; Phase 2 campaigns include repeated comparisons with raw request rows and independent recomputation. Report figures and cited tables identify the workload and machine layout. |
| 5. Discovery latency/convergence; P2P latency, duplicate rate and forwarding cost; offline delay and conflict counts by type | `docs/directory-measurements.md`, `docs/gossip-measurements/`, `docs/offline-measurements/`, `docs/report/sections/claims-reconciliation.tex` and physical lab outputs. Each report identifies simulated, loopback and physical evidence. |
| 4, 6–8. Survey, shared design log, git history, protocols, error handling, timeouts/retries, ownership, changed decisions, Rust and library attribution | Phase 0 survey and Phase 1 report submission attachments were located separately. The branch intentionally excludes those private files. The integrated report summarizes the survey choice, alternatives, protocol decisions and technology attribution. Detailed decisions are in `docs/design-log.md`. |
| 6–8. Final report, methodology, raw-data description, charts, analysis and contributions | `docs/report/rescuemesh.pdf` and reproducible LaTeX include separate descriptions for six roles using the code history and repository contributions. The course cover permits 4–6 members; page 6 asks for every member. Identity-to-role confirmation belongs to the team. |
| 7. In-class grading details | The supplied description says additional details are given in class. Comparison covers the written requirements. |

## Findings of the audit (D160)

| Finding | State |
|---|---|
| Resource offers went through the directory only, not directly between peers | Built: `Body::ResourceOffer`, demo scenario 1, lab step `resource-offers` |
| Offers trusted the sender's clock; a refused item was asked for again at every turn | Fixed, with tests and mutation entries |
| Held updates and their acknowledgements did not reach a peer of another process | Fixed, with tests and mutation entries |
| A returning server was expected to bid 2 s before it could: every request waited 20 ms | Fixed; before and after in `docs/p2-measurements/returning-server-ab/` |
| `lab-all.sh` stopped fetching at the first PC that did not answer | Fixed |
| `p2-dir-lab.sh` removed `rm-ctl` in its mutation step; its six measuring steps failed in the baseline's lab run | Fixed (a rebuild after that step); the lab run of `f68c10d` measured all six (`docs/p2-measurements/lab-f68c10d/dir-lab/`) |
| One `p2-peer` mutation entry was missed on a fast machine (`three_hosts_with_no_fault...`) | Fixed |
| One `p2-directory` mutation entry was caught only sometimes (known issue 18; missed in 8 of 8 runs on the final code) | Fixed in `49de71b`: a test that meets the race every time; caught in 7 of 7 runs |
| T6: one process does not keep up with 1,000 peers in four zones (9% delivered) | Open, a limit of the load generator (`docs/known-issues.md`, item 19). Lab step `t8` runs the same 1,000 peers as three processes, and passes: 2.00 envelopes per listener, no repair, nothing unacknowledged |
| Stress in the lab campaign: 2 to 99 of about 438,000 summaries per run not delivered at the end | Reported as a FINDING by the checker, in the report's results and limits |
| Election duration and queue behaviour were not measured, only frequency and messages | Measured on the lab PCs (D161, `docs/p2-measurements/lab-c7ce859-5pc/election.md`): 0.18-0.19 ms up to 96 users; 19.7 ms at 256 users, from the backpressure rule (known issue 20) |
| The final build had not run under the project's fault model with Phase 2 traffic | Run: 23 agreed random silences of up to 20 s with 16 users and 1,000 peers, 199,175 requests, 0 failed, replicas equal |
| The demonstrations had not run from end to end on the lab PCs; scenario 5 of Phase 2 asked when nobody was online | Run on five PCs. Three problems that one machine does not show were found and fixed (`14f264b`); the run after the fixes prints none (`docs/p2-measurements/lab-demo-14f264b/`). Student 5 has not reviewed the new scenario 5 |
| Detailed use cases, absent owners, error handling, survey criteria, network traffic and the link from measurements to decisions were missing from the report, or only implied | Written |
| `a_server_that_was_slow_gets_work_again` failed once in three suite runs at `nice 15` on a busy machine | Needs free CPU time, on the baseline too (known issue 22); `docs/p2-measurements/final-checks-c7ce859/` |
| PC .146 went off on 2026-12-03 at 13:05 | The repeated link lab stopped at 14 passed checks; its FAIL rows are "no cluster". The election lab and the demonstrations ran on the other five PCs |
| Packet loss and delay on the lab PCs (`tc`) | Run once on the final code (2026-12-04, D175), with a temporary rule that allowed only `tc` without a password and was removed afterwards: student 1's loss and delay scenarios (4 of 4 pass), student 5's expiry, tuning and link (pass), and `scripts/link-lab.sh` (10 conditions, no failed request) |

## Findings of the hardening (D162 to D172)

Found by making conditions worse than the campaigns did: offered load beyond capacity, hostile frames, real loss, delay and cuts
between containers, power loss, and a proposer with a slow disk.

| Finding | State |
|---|---|
| Beyond capacity (2,000 a second and more on the lab) nearly nothing was answered in time, and the servers did not recover within a minute | Fixed: a full server says so, what nobody has room for is refused, critical incidents last (D162; `scripts/overload-lab.sh`, `docs/p2-measurements/lab-hardening-5pc/`) |
| A record of a taken plan was lost if the server that forwarded it to the log restarted (known issue 15) | Fixed (D163) |
| One thread carried all peers of a load process (issues 17, 19, T6) | `--peer-threads`; two threads carry T6 (D164; lab step `t9`) |
| A plan that could not be confirmed was made again every 5 s (issue 21) | Fixed (D165) |
| A server believed `AlreadyTaken` from a server that does not exist | Fixed; `tests/hostile.rs`, 48 seeds (D166) |
| With 20 ms or more between the servers, the bid window closed before any bid could arrive, and all three planned each request | Fixed (D169) |
| With a round trip above 200 ms, and with loss, the log made almost no progress | Fixed up to 240 ms, where it lags by seconds (D168; known issue 24) |
| Servers that proposed at the same moment collided again and again, and the same ones lost | Fixed (D170): 44% more throughput at 96 users with the log in the request path, p99 164 instead of 1,122 ms |
| A proposer whose disk was slow and then lost power could use a ballot twice; a server forgot that it had lost its disk after a second restart | Fixed, with a test that fails on the code before (D171; 30,000 seeds) |
| A client waited for an answer beyond its own deadline (up to one retry interval) | Fixed, with a test |
| Large log messages shared a connection with the bids, so a lost packet of the one held up the other | Fixed (D172) |
| After a long cut, TCP's own retries left a client without answers for 20 s more | Fixed (D173) |
| Failover was shown by counts only, not by the interrupted requests' IDs; a server back from a silence listed outcomes the others had forgotten (`OUTCOMES INCOMPLETE` in the lab demonstration) | Both fixed (D174): `scripts/failover-ids.sh` names each interrupted request and the plan it was answered with (50 of 50 on the lab PCs) |
| Loss and delay on the lab network had never run | Run once with a temporary rule for `tc` only (D175) |

Evidence: `docs/p2-measurements/lab-61b5c37/` (the baseline on the six PCs), `docs/p2-measurements/lab-f68c10d/`
(the final code on them: every step passes but `sheet`, which carries the T6 verdict; `peer-lab` ran on the
baseline only),
`docs/p2-measurements/extended-61b5c37/` (its mutation check and its campaign on one machine),
`docs/p2-measurements/returning-server-ab/`, `docs/p2-measurements/lab-c7ce859-5pc/` and `docs/p2-measurements/lab-demo-14f264b/` (the election
lab and the demonstrations), `docs/p2-measurements/final-checks-c7ce859/` (mutations, a 20,000-seed soak and repeated
suites), `docs/p2-measurements/final-e62fb37/` (the `phase2` level of `scripts/test-all.sh` on the final sources in a clean
clone, 18 of 18 steps passed, 566 Rust tests passed, 0 failed), and, before the last fixes of the load generator and the
demonstrations, `docs/p2-measurements/final-49de71b/`: the `phase2` level of
`scripts/test-all.sh` on the final code in a clean clone, 18 of 18 steps passed, 566 Rust tests passed, 0
failed and 2 ignored; and every Phase 2 mutation entry, 250 of 251 caught on `d101ff6` and the last one on
`49de71b` (those two differ in documents, one test with its `cfg(test)` hook, and one mutation entry). The
baseline and the candidate have separate results; a number of the one is not quoted for the other.

The baseline and candidate require separate result summaries. A shell stage can finish successfully despite a measured finding. Inspect the lab sheet, conflict summary, campaign checks, peer summary.tsv and directory summary before declaring a pass. Directory false expiry under injected packet loss and physical peer loss/delay require approved noninteractive traffic control on the client PCs. Application-level disconnection exercises a different fault.
