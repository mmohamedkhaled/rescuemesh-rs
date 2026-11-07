# Distributed-system coverage and explicit boundaries

The goal is broad, reproducible coverage with separate evidence for models,
real TCP tests, and physical machines. No finite campaign exhausts all network
schedules, hardware faults, workloads, and timing combinations. Passing a test
establishes its stated invariant under its stated fault model.

The earlier [six-PC report](physical-audit-2026-11-03/verification.md) contains
204 verified trials. The [directional resilience extension](physical-audit-2026-11-03/resilience/report.md)
records 108 additional executions: an 81-trial original matrix and all 27 direct
conditions repeated after the diagnostic correction. Its qualifying 81-trial
matrix uses the original Raft/Paxos cases and corrected direct cases. Six original
inventory findings remain explicit. See the [verification](physical-audit-2026-11-03/resilience/verification.md)
for counts and scope; a plan count alone is not a result.

The [performance campaign](physical-audit-2026-11-03/performance/verification.md)
adds 171 executions: 138 scale/stress/recovery/soak cases, 27 actual server-membership
comparisons, and six complete historical Raft diagnostic retests. The original
batch retains four misleading live status index/hash findings. The reproduced
one-field diagnostic correction passes all six recovery retests; original and
corrected performance observations remain separate. The qualifying condition
matrix has 165 cases, with 540 stopped-storage copies audited across all executions.

| Aspect | Automated evidence | Physical coverage / boundary |
|---|---|---|
| Agreement safety | Raft log-prefix / one-leader-per-term assertions; Paxos one-value-per-slot and canonical applied order | Final equal-index fingerprints; stopped retained-WAL replay. Historical live Raft status mixed queued and consumed apply frontiers; original findings and corrected diagnostic retests remain explicit |
| Directed partitions | Every one of the 64 directed three-peer graphs, including cycles, one-way cuts, and full isolation | Every bidirectional minority, directed cycle cuts, and outbound isolation of every peer, using fixed-destination TCP frame proxies |
| Quorum availability | 512 Raft configurations: 64 graphs × two disk models × all four pre-vote/check-quorum combinations. 128 Paxos configurations: 64 graphs × two disk models | During each bidirectional cut, the minority log stops while the majority advances; convergence after healing. Direct plans have a separate availability boundary |
| Elections and coordinator transfer | Raft term/vote persistence, pre-vote, quorum checking, transfer, competing candidacies | Earlier transfers and flag variants; extension restarts every peer and all peers together. Current Paxos/direct binaries have no Raft coordinator |
| Delivery anomalies | Reordering, delay, loss, duplication, stale terms/ballots, retained promises and retry tests | Earlier 10% drop/duplicate trials; extension proves 40 ms per-frame delay, 5% loss and 10% duplication on all six directed links |
| TCP stream integrity | Partial header/body, invalid enum, oversized length, fragmented and coalesced messages; valid requests still work afterwards | These integration tests also run on lab machines; physical proxy checks complete-frame boundaries. No NIC or kernel fault injection |
| Persistence | Sync-gated acknowledgements; crash models discard unsynced writes; snapshot validation; torn-WAL recovery at every byte boundary of a short fixture | SIGKILL and restart from original WAL; all-three simultaneous outage; retained-history audit. SIGKILL is not loss of power or volatile disk cache |
| Catch-up and compaction | Paced catch-up, compaction, snapshot installation, lost-disk quarantine | Earlier six fenced forced-snapshot trials prove actual installation beyond a captured highest-seen slot; performance workloads compact every 2000 slots and measure readiness/catch-up separately from service return |
| Idempotency | Random command replay; repeated conditional assignments/completions; 24 concurrent callers on independent connections share one request ID and outcome | Per-request arithmetic and complete direct taken-plan inventories checked. Deduplication remains bounded by retention |
| Reads and consistency | Cloud GetStatus after completion, plus each possible minority must time out instead of answering without its barrier; heal and read again | This targets cloud read-after-completion and quorum boundaries; it is not a general history-based proof of all API linearizability. Direct status can answer from local outcome records |
| Stale workers and conflicts | Attempt, resource version, claimant and plan fencing; partial claim release; generated claim-network tests | Earlier failed/slow workers and real claims; extension rolling crashes and healed partitions. Resource fulfilment is counted separately from request transport success |
| Directory convergence | Incarnation/version order, missed heartbeat repair, expiry, leave tombstones, subscription overflow, zone updates | Earlier query populations 100/1000/5000, lossy updates, recovery; native owners republish during the extension |
| Clocks and leases | Local clock offsets from 0 to 10^12 ms preserve expiry intervals; stale release after expiry cannot free the next holder | No host clocks are changed. Established-SSH exchanges retain offset bounds at sampled instants; native marker/setup and recovery-bin uncertainty remain explicit. Arbitrary skew/drift is not qualified |
| Owner restart | Explicit characterization shows new incarnation and lost in-memory holders | **Open limitation:** owner grants are not persisted/fenced across owner restarts. Cloud-peer crash results do not establish crash-safe owner leases |
| Resource exhaustion | Missing kinds, unmet requirements, matching uniqueness, lease release and expiry | Earlier resource shortages plus 5 s leases in extension; raw unmet-plan counts remain visible |
| Configuration changes | Invalid/stale configuration and selection-evidence version checks | 60 s runs change metric → random → static → metric under load; cloud runs also offer resources. Three 60 s trials per engine are not a multi-day soak |
| Load, contention and backpressure | Priority handling, catch-up shedding, worker cancellation, waiter cleanup, client cancellation/deadline tests | Three-repeat user scaling through 1536 users for each policy/engine; 90-second stress at 3072 users; throughput, tails, retries, fulfillment, CPU/RSS and fairness. Closed-loop users do not establish open-loop overload stability or a global memory bound |
| Physical membership scale | General membership vectors and quorum rules | Three/four/five server PCs with one fixed 1024-user load generator, three repetitions per engine/count; more servers also add compute. This is fixed membership per trial, not live membership changes |
| Sustained operation | Retention/cleanup behavior and sampled resources | A ten-minute, higher-effort soak per engine; throughput trends and RSS growth are reported. One trial per engine has no confidence interval and is not multi-day endurance |
| Client acceptance | First-plan selection, Take retransmission, NotTaken, duplicate replies, concurrent callers, deadline cleanup | Every direct trial checks acknowledgement/conflict counters and identical complete taken-plan inventories. A client crash before Take still needs a fallback |
| Algorithm baselines | Metric/random/static selection; Bully and Chang–Roberts simulation | Raft, Paxos cloud and direct bidding are physically exercised; Bully/ring are simulation-only comparison algorithms |
| Operational containment | Dedicated roots and ports, guarded process identities, preserved failed attempts, raw SHA-256 digests | No package/OS upgrades, global kills, firewall edits, existing-team data changes, or credentials in evidence. Owned processes are checked stopped after campaigns |

Not implemented or qualified: dynamic membership/joint consensus, Byzantine
fault tolerance, authenticated/encrypted peer/admin protocols, multi-datacenter
WAN behavior, real switch isolation, machine power cuts, SSD failure/write-cache
behavior, disk-full/permission failure, long-term clock drift, resource-owner
crash-safe grants, and a multi-day endurance run. These require separate
implementation or dedicated hardware/fault facilities, rather than being
inferred from successful short lab trials.

## Reproduce the new checks

```sh
cargo test --locked --release
python3 -m unittest discover -s tools -p 'test_*.py'
python3 -m unittest discover -s dashboard -p 'test_*.py'
node --test dashboard/flow_math.test.cjs
```

`cargo test --release --lib every_directed_partition_graph -- --nocapture`
runs the 640 bounded protocol configurations. The graph mask order is
`1→2, 1→3, 2→1, 2→3, 3→1, 3→2`. Raft seeds are `80000 + mask + flags*64`;
Paxos seeds are `90000 + mask`. Async disks delay completion by up to 60 virtual
milliseconds and lose unsynced writes on restart. Graphs heal before the test
requires progress; lack of availability during an arbitrary directed cut is
not treated as a safety violation. Proposals accepted by a stale Raft leader
are not assumed committed. Every test run checks the healed committed marker
and the earlier durable prefix on all three nodes.

For the physical extension, prepare a fresh `rescuemesh-rs-campaign-*` directory
on every lab PC, containing the previously pinned `raft/target/release` and
`direct/target/release` binaries and their identities. Put `physical_campaign.py`,
`physical_resilience.py`, `frame_proxy.py` in `ROOT/tools` on the control PC and
`frame_proxy.py` on all cloud peers. Put `verify_run.py` at
`ROOT/direct/tools/verify_run.py`. Existing SSH keys are used, never passwords in
scripts. Check the main/claim/proxy ports are free; never run two physical
campaigns on the same hardware at once.

```sh
python3 ROOT/tools/physical_resilience.py --root ROOT --port 17501 --repeats 3
python3 tools/physical_resilience_report.py --evidence ROOT/evidence \
  --out docs/physical-audit-2026-11-03/resilience
python3 tools/physical_storage_audit.py --evidence ROOT/evidence \
  --raft-binary PINNED_RAFT_AUDITOR --direct-binary target/release/rm-audit-log \
  --applied-prefix-on-gap --out docs/physical-audit-2026-11-03/resilience/storage-audit.json
```

Ports `17501` (nodes), `17502–17504` (client claim listeners), and
`17512–17514` (loopback peer proxies) belong only to this campaign. Each cloud
node's own address remains the physical node port; other peer addresses point
to its local fixed-destination routes. The proxy's short Unix control socket
lives under `ROOT/p`, below the portable 103-byte path limit. Fault records name
source and destination separately. Unix control stays local; no host firewall
changes are needed. The first attempted root `...resilience01` failed during
setup because a longer socket path exceeded the OS limit; no engine trial ran
there. That evidence is preserved; the corrected campaign uses `...resilience02`.

The browser check needs optional local Playwright and Chromium, never installed
on the lab machines. Start `python3 dashboard/server.py --port 8765`, then run
`python3 dashboard/flow_browser_check.py --live`. It visits 21 walkthroughs,
152 outer steps, 108 internal stages across the three explanations, editable decisions, playback, SVG
export, keyboard/mobile/reduced-motion behavior, and actual local engine state.
The `--live` option starts and stops only the local dashboard cluster.

The corrected direct retest is run with `tools/physical_inventory_retest.py`,
using an exported source commit on all six hosts, 300000 ms retention, and the
same users, effort, workers, snapshots and seeds. `physical_followup.py` waits
for the original controller to complete, builds and runs all 239 Rust tests on
each PC, records source/binary identities, then launches that retest.
`physical_resilience_verify.py` combines the independent audits, requires every
planned replacement, checks physical source/test identities and stopped-process
evidence, and retains the original findings in the final verification.
## Autonomous 24-hour extension

The [24-hour attempt](physical-audit-2026-11-03/autonomous-24h/README.md) started
3 November at 15:35 Africa/Cairo and stopped early at 16:16 after 30 trials:
29 passed and one Raft forced-snapshot harness case failed on a missing
`max_slot_seen` status field. It did not complete 24 hours or its planned long
soaks. Original results, final audits and downloadable raw evidence are retained;
planned cases are not counted as completed coverage. See the [results index](testing-results.md).

## Focused replacement

The [shorter campaign](physical-audit-2026-11-03/focused-30m/README.md) completed
30/30 fresh physical trials in 24m 15.7s within a 30-minute workload limit.
It tests forced snapshots first for Raft/Paxos/Direct, followed by scale,
3,072-user stress, actual peer/leader crash recovery, total peer isolation,
minority partitions, link delay/loss/duplication, full-cluster restart and
90-second steady runs. All 30 independent analyses have zero findings; all
90 stopped stores pass retained-history replay; scoped cleanup is confirmed
on every host. The formerly failing status schema is covered by 41 harness
checks and automatic GitHub CI. Short steady runs do not establish endurance;
the original failed campaign and the earlier broader matrices remain separate.
