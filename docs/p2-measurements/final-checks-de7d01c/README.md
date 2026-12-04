# Every mutation entry on the final code (2026-12-03 and 04)

`python3 tools/mutation_check.py --group G` for every group, in a copy of the final sources (`de7d01c`; the later commits
change documents and tools only), on one machine shared with other work. Each entry breaks one rule; a named test must
fail. Every entry was caught: 401 of 401.

| Group | Entries | Caught |
|---|---|---|
| `phase1` | 99 | 99 |
| `p2-directory` (role 5) | 39 | 39 |
| `p2-peer` (role 1) | 92 | 92 |
| `p2-claims` (role 4) | 31 | 31 |
| `p2-offline` (role 3) | 22 | 22 |
| `p2-integration` (role 6) | 53 | 53 |
| `p2-gossip` (role 2) | 14 | 14 |
| `p2-hardening` (D162-D174) | 51 | 51 (one entry did not compile at first; rewritten so that it does, then caught) |

The same day, `scripts/test-all.sh phase2` on a clean clone of `992db72` passed 18 of 18 steps with 607 Rust tests
(`../final-992db72/`).
