# Physical performance verification

Completed **171 distributed physical trials / 459 native client streams**, with **5,578,317 in-window completions and zero failed requests**. This includes the original 138 performance trials, 27 membership trials and all six Raft recovery conditions repeated after correcting a historical status diagnostic. Successful late answers: 119,214. Plans with unmet needs: 16,430.

The original 165-trial batch contains **161 strict independent passes and four preserved diagnostic findings**. It is not relabeled as 165 original passes. The qualifying correctness matrix uses 159 original cases and all six corrected Raft recovery cases: **165 conditions / 441 streams / 5,220,258 measured completions**. Original performance estimates and corrected retest estimates are presented separately; they are not pooled as extra repetitions.

## Historical Raft diagnostic finding

During a busy event batch, Raft advances its internal apply frontier when it queues application work. The historical status API paired that frontier with the hash of the state machine before the node consumed the queued work. The original observations therefore do not bind the reported index to the hashed state; they do not establish same-state-index divergence. The isolated regression reproduces index 1 paired with the hash of state-machine index 0. Its original failure and corrected pass are retained in [the retest evidence](raft-status-retest/).

The correction changes only `NodeStatus.applied` from `self.raft.applied_index()` to `self.sm.applied`. All six hosts built and passed the regression. Final collection independently checks the actual binary hashes and that the historical source differs only by this field and the added regression. All six recovery conditions—not only the four findings—were repeated with the same workloads, seeds, faults, persistence and resource settings. Every corrected retest passes full raw-request, fault-delivery, live state-pair, final convergence and storage audits. Current Paxos/direct source already reports the state-machine index and includes its corresponding regression.

Original diagnostic findings:

- `0038-raft-quorum-recovery-metric-u128-r1`
- `0044-raft-crash-recovery-metric-u128-r1`
- `0091-raft-quorum-recovery-metric-u128-r3`
- `0123-raft-crash-recovery-metric-u128-r3`

## Physical measurements and containment

User scale covers 12, 96, 384 and 1536 closed-loop users across three client PCs, with three repetitions for every engine/policy/load condition. Stress runs use 3072 users for 90 seconds. Recovery trials inject six-second peer isolation or owned-process SIGKILL and original-WAL restart. Each engine receives a ten-minute, higher-effort soak. Separate membership tests hold one client at 1024 users while adding servers from three to four to five; each condition has three repetitions. Confidence intervals use complete trials, never client streams or individual requests. Single soaks have no interval.

All **540 stopped storage copies** received native retained-history audits: 414 primary, 108 membership and 18 diagnostic retest. Two full Paxos-tail replays refused a gap beyond the captured applied prefix; those refusals remain in the JSON. Both separately bounded observed prefixes match their captured hashes. Unresolved storage findings: zero. Compacted history and whether every retained Raft tail record was committed remain outside the audit.

All owned clients, nodes, proxies and controllers were checked stopped on all six hosts, and campaign ports were free. Actual binaries/source hashes were compared with original provenance and the explicit historical diagnostic patch. No OS/package upgrades, root network changes or unrelated checkout modifications were used. Large raw WALs remain on the lab PCs/controller; local analysis retains requests, status/events, exact commands, source identities and audit hashes.

The initial performance01 attempt retains nine completed preliminary trials and a tenth case's missing-proxy deployment failure before any fault workload. The corrected full batch is performance02. Preliminary duplicate seeds are excluded from condition statistics. Earlier 204-trial and 108-execution campaigns are preserved separately.

## Visual verification and remaining limits

Chromium inspected **189 method/example/chapter combinations and 1323 frames**, including deterministic backward seeks, changing geometry/calculations, timing/narration editing, JSON round trips, exact SVG export, focus, keyboard, mobile and reduced motion. The reference walkthrough/live check covers 21 walks, 152 steps and 108 calculation stages and starts/stops an actual local cluster. No browser errors or explanatory-page engine mutations occurred. A short recorded playback is retained locally with the screenshots.

These are finite experiments. Recovery combines one-second completion bins, sampled admin responses and native marker/setup/clock uncertainty; clock exchanges bound offsets only at sampled instants. Native loads are closed-loop and do not qualify open-loop overload behavior. Ten-minute soaks do not establish multi-day endurance; retained outcomes intentionally grow memory within their retention horizon. Direct replies can precede background durable recording. Resource-owner grants remain volatile and unfenced across owner restart. No power-loss, Byzantine, arbitrary clock-drift or general history-linearizability claim is made.
