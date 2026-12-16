# The final code on one machine (D160)

Commit `49de71b`, 2026-12-03, a shared 32-core Linux machine whose other jobs used about 24 cores.

| File | What |
|---|---|
| `test-all-phase2.txt` | `scripts/test-all.sh phase2` on a clean clone: 18 of 18 steps passed; 566 Rust tests passed, 0 failed, 2 ignored (the soak and a measurement, run only when asked for; the soak is the step `claims-soak`) |
| `campaign-smoke-checks.txt` | every campaign experiment once, each recomputed from its raw rows: 8 OK, no finding |
| `mutation-p2-*.txt` | every Phase 2 mutation group on `d101ff6`: 250 of 251 caught |
| `mutation-client-after.txt` | the one that was missed, with the test of `49de71b` |

**The missed one.** `reconnecting_after_a_cut_always_subscribes_again` (known issue 18) needs two threads to
meet at one moment; on this busy machine it missed its mutation in 8 of 8 runs. `49de71b` adds a test that
makes the race happen every time, and points the entry at it: caught in 7 of 7 runs, and all 15 entries of
`src/client.rs`, Phase 1's included, are caught. `49de71b` differs from `d101ff6` in documents, in that test with its
`cfg(test)` hook, and in that mutation entry; the other entries were not run again.
