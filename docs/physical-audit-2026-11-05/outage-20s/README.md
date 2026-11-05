# Server outages of up to 20 seconds on six physical PCs, 5 November 2026

**Completed: 04:15–05:04 Africa/Cairo on 5 November 2026.** Twelve measured runs in
Direct mode injected **32 server outages**: 9 fixed 20-second outages of the busiest
server and 23 outages of 2.0–18.8 seconds whose victim and length the servers chose
themselves. **Zero failed requests** in 1,863,403 measured completions. After every
run all three servers held the same state at the same applied index and the same
record of which plan each client took. One earlier attempt at the random-outage test
injected no outage because of a harness configuration race; it is kept below as a
failed attempt and is not counted.

The project text's failure model is one server, chosen by the servers, silent for a
random interval of up to 20 seconds. Earlier physical campaigns kept a server down
for at most about 11 s (crash and network-cut recovery tests 5.2–8.8 s, forced-snapshot
tests about 1–11 s), and their random agreed faults lasted at most 1.5 s; random
outages of up to 20 s had only been run on one laptop, with the earlier Raft and
shared-log cloud designs.

[Raw request evidence (GitHub release)](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261105-outage20s01),
[per-run results](results.json), [per-outage measurements](outage-gaps.json)
([table](outage-gaps.txt)), [final consistency checks](checks/), and the controller
output of [Test A with the first Test B attempt](run-log-a-and-b.txt) and of
[the Test B rerun](run-log-b2.txt).

## What ran

Cloud servers: `10.7.57.146`, `10.7.57.18`, `10.7.57.72`. Client PCs: `10.7.57.215`
(also the controller), `10.7.57.225`, `10.7.57.21`. Wired campus LAN.

- **Code.** Direct directory mode (`--resources directory`). `rm-node`, `rm-load` and
  `rm-ctl` were copied on each PC from
  `~/rescuemesh-rs-campaign-20261104-autonomous8h01/direct/target/release`, the
  Direct build of the eight-hour campaign (node source revision `60e1a26`). Its
  per-PC binary hashes are in
  [the eight-hour source identities](../../physical-audit-2026-11-04/autonomous-8h/source-identities.json);
  the copies were made with `cp -p` and were not hashed again at run time.
- **Settings**, as in the published campaigns: 2 planner threads per server, effort
  300, metric policy, 500 ms leases, 30-minute retained outcomes, snapshots every
  2,000 entries, 1,000 simulated resource clients per client PC, 10 s warm-up,
  closed-loop users with no think time, a fresh cluster for every run, port 18401.
- **Test A.** The busiest server (`rm-load --silence-node worker`) ignores all
  traffic for exactly 20 s, starting 15 s into an 80-second measured run. 16, 64
  and 128 users per client PC (48, 192, 384 in total), three repetitions each.
- **Test B.** Every 30 s the servers agree on a random victim that is silent for a
  random 1–20 s (`rm-ctl config --fault-period 30000 --fault-max 20000`), during a
  240-second measured run. Same three loads, one run each.
- **After each run** the random outages are switched off, the controller waits until
  all three servers are back and caught up, and `rm-ctl check` compares the state
  hash at one applied index and every server's record of the taken plans.

The runner is [`scripts/outage-20s.sh`](../../../scripts/outage-20s.sh); the per-outage
analysis is [`tools/physical_outage_report.py`](../../../tools/physical_outage_report.py).

## Results

| Test | Users per client PC | Runs | Outages (length) | Answers/s, whole run | Failed requests | Slowest 1% of answers, whole run | Longest wait for an answer during an outage | Returning server caught up in | Servers agree afterwards |
|---|---:|---:|---|---:|---:|---:|---:|---:|---|
| A | 16 | 3 | 3 (20 s) | 1,330–1,392 | 0 | 110–112 ms | 20–23 ms | 153–232 ms | 3/3 |
| A | 64 | 3 | 3 (20 s) | 1,322–1,333 | 0 | 484–487 ms | 20–28 ms | 145–263 ms | 3/3 |
| A | 128 | 3 | 3 (20 s) | 1,327–1,333 | 0 | 1,167–1,318 ms | 26–28 ms | 211–242 ms | 3/3 |
| B | 16 | 1 | 7 (5.0–16.3 s) | 1,252 | 0 | 115 ms | 20–34 ms | 29–881 ms | 1/1 |
| B | 64 | 1 | 8 (3.3–18.8 s) | 1,248 | 0 | 512 ms | 19–30 ms | 48–2,427 ms | 1/1 |
| B | 128 | 1 | 8 (2.0–17.7 s) | 1,250 | 0 | 1,290 ms | 20–32 ms | 38–3,101 ms | 1/1 |

"Longest wait" is the longest time any one client PC went without a successful
answer, from the start of an outage until 1 s after the victim reported it had caught
up. Measured the same way, the 5 s before each outage gave 13–23 ms, and the three
runs without any outage gave 25–31 ms over their whole measured window. The slowest
1% is the highest p99 of the three client PCs.

Around each outage (all 32; [details](outage-gaps.txt)):

| Users per client PC | Answers/s before → during | Slowest 1% of answers before → during |
|---:|---|---|
| 16 | 1,353–1,536 → 897–1,049 | 109–119 → 117–134 ms |
| 64 | 1,360–1,449 → 911–1,001 | 328–518 → 718–1,031 ms |
| 128 | 1,367–1,468 → 897–999 | 971–1,712 → 1,370–1,711 ms |

## Findings

1. **No visible interruption.** During every outage the two remaining servers kept
   answering every client PC; no PC waited longer than 34 ms, the same as normal
   operation. Work the silent server already held was re-bid by the others once they
   suspected it (11–182 re-bids per Test A run, 126–932 per Test B run, from client
   PC 1's counters).
2. **Capacity drops to about two-thirds and returns.** With one of three servers
   silent, answers per second fell from about 1,400 to 900–1,050 and recovered after
   each outage. Queued requests waited longer: at 64 users the slowest 1% took about
   twice as long during outages. Over a whole Test B run, with a server missing for
   65–72 of 250 seconds, the cluster answered about 1,250 requests/s against about
   1,430 in the outage-free runs (13% less).
3. **Catch-up was fast in 30 of 32 outages** (29–881 ms; the largest catch-up,
   5,325 entries, took 232 ms). Two took 2,427 ms and 3,101 ms although they
   replayed only 2,231 and 2,033 entries. In both, the returning server's event
   loop logged a `slow_events` record about every 100 ms for 2–3 s, most of them for
   a single event that took about 100 ms. The cause is not established.
4. **Expected costs of a silent server.** Clients re-sent `Take` to the silent server
   26,950–29,185 times per Test A run and 49,220–72,032 times per Test B run; every
   one was acknowledged in the end (`unacknowledged 0`). The silent server's own
   records reached the background log up to 16.8–20.8 s late, the length of its
   silence ([known issues](../../known-issues.md), Direct mode).
5. **Wrong suspicions only at the highest load.** At 128 users per client PC, Test B
   recorded 4 wrong suspicions of a busy server; the lower loads and Test A recorded
   none. No request failed.
6. **Harness failure: the first Test B attempt injected no outage.** `rm-ctl config`
   reads the current configuration version, sends version + 1 and returns without
   waiting for it to be applied. The runner sent the campaign settings and, within
   milliseconds, the fault settings; both carried version 2, so the servers ignored
   the second as a duplicate. Those three runs (`B-u16`, `B-u64`, `B-u128` in
   [results.json](results.json), test `B-first-attempt`) had zero outages, zero
   failures and consistent final state; they are used only as the outage-free
   reference above. The runner now makes one configuration change per cluster,
   waits until all three servers report it and stops unless the fault settings are in
   effect; Test B was then rerun (`B2-*`). Test A ran with the first runner version,
   which changed the configuration once per cluster and is unaffected. The same
   `rm-ctl` behaviour can drop an operator's second command if two are typed in quick
   succession; `rm-ctl` itself is unchanged.

## Limitations

- **All three loads were at full planning capacity** (about 1,320–1,430 answers/s
  in total): closed-loop users with no think time saturate two planner threads per
  server even at 16 users per client PC. The loads differ in queue length, not
  throughput. Lighter, unsaturated loads were not tested.
- Test A has three repetitions per load and Test B one run per load; no confidence
  intervals are given.
- An outage is the node's application-level silence: it ignores all traffic and keeps
  its process and write-ahead log. This is not a power cut, process crash, disk loss
  or network-card failure.
- Stopped node stores were not replay-audited; each run started from an empty
  cluster and the next run removed the previous data.
- Outage windows come from the victim's event log; the PCs' clocks agree to within
  tens of milliseconds. Each wait is measured on one client PC's own clock, so its
  length does not depend on clock agreement.
- Direct returns a plan before the background log records it; these outages do not
  test a crash between that reply and its recording.

## Raw evidence

[Release `physical-evidence-20261105-outage20s01`](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261105-outage20s01)
holds `rm-outage-20s.tar.gz` (31,207,489 bytes, SHA-256
`b99c4d50e4983012a4585360eec77d1af7f1eb88cc88c10e39a700210a3f1b5e`): 468 files,
121,641,300 bytes uncompressed. `raw-files.json` lists each file's size and SHA-256.
It contains, for every run, each client PC's `requests.csv` (every request),
`summary.json`, `timeline.csv`, `nodes_timeline.csv`, `run-start.json` and
`nodes_after.json`; every server's `events.jsonl`; the full client output and
consistency checks; and both controller logs. Client PC `10.7.57.215` is under
`rm-outage-20s/results/`, the other two under `rm-outage-20s/results-from-<address>/`.
Binaries are excluded.

```bash
sha256sum -c SHA256SUMS && tar xzf rm-outage-20s.tar.gz
python3 tools/physical_outage_report.py rm-outage-20s docs/physical-audit-2026-11-05/outage-20s
```

## Reproduce

On the controller (`10.7.57.215`), from the checkout `~/rescuemesh-rs-src` with its
`lab.env`:

```bash
nohup bash scripts/outage-20s.sh > ~/rm-outage-20s.log 2>&1 </dev/null &
TESTS=B B_LABEL=B2 nohup bash scripts/outage-20s.sh > ~/rm-outage-20s-b2.log 2>&1 </dev/null &   # Test B only
```

The runner refuses to start while any test process runs on the six PCs or its ports
are taken. It reads the campaign binaries but writes only to `~/rm-outage-20s`, and
uses ports 18401 and 18411–18413.
