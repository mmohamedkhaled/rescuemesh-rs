# The baseline's long tests on one machine

`scripts/test-all.sh everything`, the steps `mutation-p2`, `mutation-phase1` and `campaign`, on commit
`61b5c37` (2026-12-02), in a copy of the tree. Other jobs used about 24 of the 32 cores during the campaign.

- `mutation-phase1.txt`: 99 of 99 caught.
- `mutation-p2.txt`: 232 of 233 caught. Missed: `three_hosts_with_no_fault_deliver_everything_once`, whose
  cause is fixed in the final code (D160).
- `checks.txt`: 50 campaign runs, each recomputed from its raw rows: none differs. 41 are clean and 9 have a finding:
  four of the five runs with 2,000 peers (70 to 99.97% of the owed summaries delivered at the end) and the
  five stress runs (82 to 85%). One process simulates all the peers and this machine was busy
  (`docs/known-issues.md`, item 17); on the lab PCs the stress runs delivered all but 2 to 99 of about
  438,000.
