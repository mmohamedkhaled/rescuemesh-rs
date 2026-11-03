# Current lab and publication status

This historical check predates the [completed focused replacement](../focused-30m/README.md):
the harness was subsequently repaired and all 30 shorter physical trials passed.
The observations below remain the original 22:59 capture.

**Checked: 3 November 2026, 22:59:00 Africa/Cairo (20:59:00 UTC).**
This is a read-only status refresh, backed by [the machine-readable probe](current-status.json).
No new trials or animation revisions were performed during this refresh.

**No active campaign was detected on the six lab PCs. The 24-hour attempt remains
aborted after 30 trials: 29 passed and one failed in the test harness.** All six
PCs are reachable. The current campaign's native/proxy process probes are empty;
a separate scan across the dedicated campaign-directory prefix also found no
native processes or campaign Python scripts. The historical supervisor, guard
and analysis-waiter PIDs no longer exist. These are sampled process observations,
not a continuous monitoring service.

| Item | Verified status |
|---|---|
| Endurance attempt | Started 15:35:10; cleanup/auditing finished 16:16:48 on 3 November; 41m 37.7s elapsed |
| Trials | 30 executed; 29 passed; one harness error; no additional trials since publication |
| Native measured completions | 2,228,398, including 52,075 from the incomplete failed trial |
| Request outcomes | 0 failed requests; 12,305 successful late replies; 3,946 plans with unmet needs |
| Independent full-trial analysis | 29 analysed; failed snapshot trial lacks a final convergence check |
| Retained storage | Prior audit: 96 stopped copies; zero full-replay refusals or unresolved failures |
| Long soaks | Planned one-hour soaks and remaining matrix did not run; no completed 24-hour result |
| Restart | No automatic restart; no replacement campaign started |

The stopping error remains `KeyError('max_slot_seen')` in
`0030-raft-forced-snapshot-metric-r1`. The shared forced-snapshot harness expects
a Paxos-only status field from historical Raft, which exposes `last_index`.
This is a harness failure; it does not establish a Raft safety violation or a
successful snapshot-recovery result. The [original failure](failed-trial/result.json)
and [final report](README.md) remain preserved.

Before a new endurance campaign can supply the missing coverage, the snapshot
harness needs a protocol-appropriate frontier check and physical recovery
validation. A replacement run must have its own identity and report; it must not
overwrite or silently resume this aborted attempt.

The previously published animation review reached **9.5/10 in each of six
internal rubric categories** after five revision rounds. Its evidence includes
189 scenes / 1,323 sampled frames, 54 deterministic close-ups, 180 layout checks
and a source-matched 135-second local review movie. The score is an internal
review judgment; intended-audience testing has not been performed. See the
[rubric and review](../../animation-review-2026-11-03/iterations.md).

All earlier physical campaigns and their distinct coverage remain linked in the
[test results index](../../testing-results.md). Their original findings and
corrected retests are retained separately.

The [raw evidence release](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-autonomous24h01)
still contains ten assets, including six archive parts totaling **515,210,004
bytes**, with **1,633 original files**. This refresh rechecked all six published
part sizes and GitHub SHA-256 digests against the [committed manifest](archive.json).
The release assets and original trial evidence were unchanged.
