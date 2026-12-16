# Checks on one machine, 2026-12-03 (sources of `c7ce859`; the library and the servers are those of `49de71b`)

The machine was busy with other work (load average 30 to 43 on 32 threads).

| File | What it is |
|---|---|
| `mutation-*.txt` | mutation groups on the final sources: `phase1` 99 of 99, `p2-directory` 39 of 39, `p2-integration` 53 of 53 caught |
| `soak-20000-seeds.txt` | the claims soak with 20,000 seeds: 2,980,086,000 checks, no item held silently by two |
| `suite-three-runs.txt` | the whole Rust suite three times at `nice 15`: 566 passed and 0 failed in runs 2 and 3; run 1 stopped at one failure, `a_server_that_was_slow_gets_work_again` |
| `direct-tests-normal-priority.txt` | `tests/direct.rs` 40 times on the final code and 40 on the baseline `61b5c37`, alternating, at normal priority: all 80 passed |
| `direct-tests-nice15.txt` | the same at `nice 15`, 120 times each: 22 runs of the final code and 9 of the baseline had a failure (exact test, p = 0.02) |
| `slow-server-test-alone-nice15.txt` | only `a_server_that_was_slow_gets_work_again`, at `nice 15`, 100 times each in balanced order: 11 failures (final), 12 (baseline) |

So the failures need a machine without free CPU time, and that test by itself fails equally on both versions. The
difference with the whole file is not explained for certain. The eight tests share one process; those with a
silence answer more requests per second on the final code (they no longer wait the bid window after a return), which
leaves less CPU time to the others. Known issue 22.
