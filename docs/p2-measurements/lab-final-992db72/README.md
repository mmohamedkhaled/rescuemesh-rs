# The final code on the six lab PCs (2026-12-03 and 04)

Builds: `992db72` (D162-D173), and `de7d01c` (the same, with D174: each interrupted request named by ID, and an outcome the
log forgot listed by no server). The later commits change documents and tools only. Home-folder paths are replaced by `~`.

| Folder | What | Result |
|---|---|---|
| `peer-lab/` | Student 1's link tests (`scripts/p2-peer-lab.sh`), once, 10-minute soak, PC .146 back | 18 pass, the frozen process a known limit, 4 skipped (loss and delay: see `tc-de7d01c/`) |
| `overload/` | `scripts/overload-lab.sh`, a refused request told at once, one run per rate | as before: at 10,000 a second about 1,160 answered a second, 90% of severity 4-5, recovered in 5 s |
| `election-lab/` | `scripts/election-lab.sh election periodic demo` | election as before; 24 agreed outages in 200,135 requests, none failed; in the demonstration one `OUTCOMES INCOMPLETE` (explained and fixed in D174) |
| `lab-all/` | `scripts/lab-all.sh --skip peer-lab` on the six PCs | every step passes; `sheet` fails by design on T6 at 1,000 peers on one thread (T9, the same on four threads, delivers 100%); the campaign's 3 findings are 55, 57 and 1 of about 430,000 summaries |
| `stress/` | the campaign's stress experiment with 1 and 4 peer threads, five runs each | 707 to 786 requests a second, none failed; 4 threads: every summary delivered in all five runs |
| `engines/` | Raft against the final leaderless log in the request path, five rounds | Raft twice as fast at 8 users, the same from 96 users on (report, "Raft and the final leaderless log") |
| `failover-ids-de7d01c/` | `scripts/failover-ids.sh`: the agreed random silences, each interrupted request by its ID | 5 outages, 50 interrupted, 50 answered with another server's plan, none failed |
| `demo-de7d01c/` | both demonstrations on `de7d01c` | no problem in any scenario |
| `tc-de7d01c/` | the tests that need `tc`, with a temporary rule for `tc` only (D175) | student 1: 4 of 4; student 5: tuning and link pass; `scripts/link-lab.sh`: 10 conditions, no failed request |

The raw request rows of `failover-ids-de7d01c/` and `tc-de7d01c/link-lab/` are in their `raw.tar.gz`; the others' raw rows
(tens of MB) stay on the lab PCs and are not in the repository.
