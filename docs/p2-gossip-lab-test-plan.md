# Lab test plan: zone dissemination (student 2) on the six PCs

> **Note from role 6 (integration), 2026-12-01.** `p2-gossip` is merged into `p2-integration`, so test
> that branch: it has every role's work. `scripts/lab-all.sh` runs T1 to T7 below from the laptop in one
> command, together with the other roles' lab steps, and fills in the results sheet of section 4 from
> the runs' `summary.json` files (`tools/lab_sheet.py`). The steps below stay the reference for what each
> test checks.

This plan tests the zone dissemination of student 2 (design log D110-D115) on the six lab PCs: three cloud
PCs and three client PCs. It covers the build to test, the setup, seven tests in order, and what to send back.
Plan for about two hours. Every test says what to run, what to look for, and what counts as a pass.

**What dissemination does, in one paragraph.** When a peer reports an incident, the reporter sends the summary
to every other peer that listens to the incident's zone, peer to peer and without the cloud. The reporter splits
the zone's listener list into F parts (`--fanout`) and sends the summary to each part's first member, along with
the rest of that part. Each receiver acknowledges to the reporter, then splits its own part again and forwards.
After 7 s, the reporter sends the summary directly, once, to any listener that has not acknowledged (a "repair").
So with no failures, each listener costs two messages: one summary and one acknowledgement. Random push
(`--gossip random`) is the textbook alternative, kept only for comparison.

## 1. The build to test

- Branch `p2-gossip`, commit `2501b3a` or later.
- On your laptop: `git fetch && git checkout p2-gossip && git pull`.
- The lab PCs cannot clone the repository (it is private), so `deploy` copies it from your laptop (step 2.3).

## 2. Setup

Use the README section "Running on the six demo machines" and `docs/physical-testing.md` for SSH keys and the
PCs themselves. Below, CLOUD1-3 and CLIENT1-3 are the six PCs in your SSH config, and `<CLIENTn-IP>` is the
lab-network (10.7.57.x) address of client PC n. The account is shared with other groups, so use a folder of
your own (`REMOTE_DIR`). Never put a password in a file.

**2.1 On your laptop, in the repository:**

```bash
export CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3          # node 1, 2, 3 in order
export CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3
export NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001
export REMOTE_DIR=rescuemesh-p2gossip
export NODE_FLAGS="--system-cpu --resources directory"
```

**2.2 Check that every PC is reachable:** `for h in CLOUD1 CLOUD2 CLOUD3 CLIENT1 CLIENT2 CLIENT3; do ssh $h hostname; done`

**2.3 Copy and build on all six:** `scripts/ssh-cluster.sh deploy` (a few minutes; it builds in release mode).

**2.4 Check the clocks:** `scripts/ssh-cluster.sh clocks`. Write the largest offset on the results sheet.

**2.5 Start the three cloud nodes:** `scripts/ssh-cluster.sh start`, then `scripts/ssh-cluster.sh ctl status`.
All three nodes must show as ready.

**2.6 On each client PC,** open a terminal in tmux (`ssh CLIENTn`, `tmux new -s rm`, `cd ~/rescuemesh-p2gossip`)
and set the same `NODES` there:

```bash
export NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001
export ME=<this PC's 10.7.57.x address>
```

Every `rm-load` command below runs in that folder on a client PC. Each `rm-load` writes its results to the
folder given with `--out`.

## 3. The tests

### T1. Unit tests and the mutation check on a lab PC (10 min)

On CLIENT1:

```bash
cargo test --release --lib peer::gossip
cargo test --release --lib peer::workload
cargo test --release --test gossip_cross_pending
python3 tools/mutation_check.py --group p2-gossip
```

**Pass:** every test passes (11 in `peer::gossip`, including the storm of 1,000 peers; 1 in
`gossip_cross_pending`), and the mutation check prints `CAUGHT` 10 times and no `MISSED`.

### T2. Reproduce the sweep on lab hardware (2 min)

The sweep runs on virtual time with fixed seeds, so its numbers do not depend on the machine. On CLIENT1:

```bash
cargo run --release --example gossip_sweep -- /tmp/sweep-lab.csv
diff /tmp/sweep-lab.csv docs/gossip-measurements/sweep.csv && echo IDENTICAL
```

**Pass:** `IDENTICAL`. Any difference is a finding: save `/tmp/sweep-lab.csv` and send it back.

### T3. One client PC over real TCP, split list then random push (5 min)

This checks the protocol on real sockets against the real cloud, with every peer in one process. That is the
only case where the delivery ratio counts every listener (see the note under T4). On CLIENT1 only:

```bash
target/release/rm-load --nodes $NODES run --users 0 --peers 300 --peer-zones 4 --peer-mix 100,0,0,0 \
  --peer-think-ms 2000 --resource-clients 500 --claims-listen 0.0.0.0:7400 --claims-advertise $ME:7400 \
  --p2p tcp --p2p-listen 0.0.0.0:7500 --p2p-advertise $ME:7500 \
  --gossip split --fanout 3 --hop-limit 4 --duration 30 --seed 1 --label t3-split --out results/lab/t3-split
```

Then run the same command with `--gossip random`, `--label t3-random` and `--out results/lab/t3-random`.

Two printed lines matter:
- `peers: ... over tcp; ... delivered to A/B (ratio) ... duplicates D of received`
- `dissemination (split): E envelopes for L listeners (X per listener), D duplicates, R repairs, U unacknowledged after the repair`

**Pass (split):** delivered A equal to B (ratio 1.0000); 2.00 envelopes per listener; 0 duplicates; 0 repairs;
0 unacknowledged.
**Expected (random):** a ratio below 1, many duplicates. This run is a record for comparison, not a pass or
fail.

### T4. Three client PCs over TCP, one zone spread across PCs (10 min)

This is the main lab test. Each client PC runs 200 peers in the same 4 zones, so every zone has listeners on
all three PCs, and summaries and acknowledgements cross the network between PCs. Start the three commands
within 5 seconds of each other (prepare them in the three tmux windows, then press Enter in each). Use a
different `--seed` on each PC:

```bash
target/release/rm-load --nodes $NODES run --users 0 --peers 200 --peer-zones 4 --peer-mix 100,0,0,0 \
  --peer-think-ms 2000 --resource-clients 300 --claims-listen 0.0.0.0:7400 --claims-advertise $ME:7400 \
  --p2p tcp --p2p-listen 0.0.0.0:7500 --p2p-advertise $ME:7500 \
  --gossip split --fanout 3 --hop-limit 4 --duration 40 --seed <n> --label t4-split --out results/lab/t4-split
```

**Pass, on each of the three PCs:** 2.00 envelopes per listener (anything from 1.95 to 2.05 is fine,
because of incidents still in flight when the run stops), 0 duplicates, 0 repairs, 0 unacknowledged.

**Important: do not judge T4 by `delivered to A/B`.** Each `rm-load` can only look at the peers it hosts
itself. A listener on another PC counts as "not delivered" in this process's ratio even when it received the
summary, so the ratio will be about one third to one half. The acknowledgements are the real check: every
listener, on every PC, acknowledges to the reporter, and `0 unacknowledged after the repair` means every
listener on every PC got the summary. Write the ratio down anyway.

Then repeat with `--gossip random`, `--label t4-random` and `--out results/lab/t4-random`, as the comparison.

### T5. A client PC crashes in the middle of a run (10 min)

This checks the repair and the bound on real machines. Same as T4 (split list), but with `--duration 60` and
`--label t5-crash` / `--out results/lab/t5-crash`. About 30 seconds after starting, on CLIENT3, in a second
tmux window:

```bash
pkill -9 -f 'rm-load.*t5-crash'
```

CLIENT3's 200 peers stop at once, in the middle of forwarding, exactly the failure the repair exists for.

**Pass, on CLIENT1 and CLIENT2:**
- both runs finish normally and print their summaries;
- `repairs` is above 0: the reporters noticed the missing acknowledgements and sent directly;
- envelopes per listener stay at or below 4: the bound (4n + F) holds even with a crash;
- `unacknowledged` is above 0 and comes only from CLIENT3's peers, which can no longer acknowledge. The
  printout cannot show which PC a listener was on, so record the number as it is.

### T6. Scale on one client PC (15 min)

This measures cost against zone size over real TCP. On CLIENT1, as in T3 (split list), with `--peers` set to
100, 500 and 1000 (labels `t6-split-100`, `t6-split-500`, `t6-split-1000`), and the same three with
`--gossip random`. Before each run, check `scripts/ssh-cluster.sh ctl status` from the laptop and wait until
the queues are empty.

**Pass (split):** for every size, delivered A equal to B, 2.00 envelopes per listener, 0 duplicates. Record the
P2P p50 and p99 and the cloud's report p99 for each run. If the cloud's report p99 goes above about one second,
the cloud is overloaded: note it, because the P2P times are then not the protocol's (design log D114 saw this
on one machine).

### T8. A thousand peers over three client PCs (2 min)

T6 with 1,000 peers puts all of them in one process, whose one world thread does not keep up with a report
every 2 s in zones of 250 (`docs/known-issues.md`, item 19). T8 runs the same 1,000 peers as three processes,
so that the protocol is measured rather than the harness: as T4 (split list), with `--peers 334`, label
`t8-spread`, on the three client PCs at once, seeds 1-3.

**Pass, on every PC:** as T4. About 2.00 envelopes per listener, 0 duplicates, 0 repairs, 0 unacknowledged. The
delivery ratio is not judged, for the reason given under T4.

### T9. A thousand peers in one process, on four threads (1 min)

T6 with 1,000 peers once more, split list, with `--peer-threads 4` (design log D164), label `t9-threads`, on CLIENT1.
The peers live in four worlds of their own, each with its own thread and listener (ports 7500 to 7503 must be free), and talk
over TCP as peers of different PCs do.

**Pass:** as T6: delivered A equal to B, 2.00 envelopes per listener, 0 duplicates.

### T7. The demonstration, as it will be shown (5 min)

On CLIENT1, with the cloud from step 2.5 still running:

```bash
NODES=$NODES CLAIMS_ADVERTISE=$ME:7400 CLAIMS_LISTEN=0.0.0.0:7400 PAUSE=0 scripts/demo-phase2.sh 2
```

**Pass:** the split list's `delivered to X/X` with the ratio 1.0000, and `dissemination (split)` at about 2 per
listener with 0 duplicates. Random push shows duplicates and a ratio below 1. Note how long it took and
whether anything on screen was unclear for a viewer.

### When you finish

From the laptop: `scripts/ssh-cluster.sh stop`. On each client PC, close tmux (`tmux kill-session -t rm`).

## 4. Results sheet

Copy this into your reply and fill it in. "Ratio" is the `delivered to` ratio; "per listener" is from the
dissemination line.

| Test | PC | Ratio | Per listener | Duplicates | Repairs | Unacknowledged | P2P p50 / p99 (ms) | Pass? |
|---|---|---|---|---|---|---|---|---|
| T3 split | CLIENT1 | | | | | | | |
| T3 random | CLIENT1 | | | | — | — | | record |
| T4 split | CLIENT1 | (not judged) | | | | | | |
| T4 split | CLIENT2 | (not judged) | | | | | | |
| T4 split | CLIENT3 | (not judged) | | | | | | |
| T4 random | CLIENT1-3 | (not judged) | | | — | — | | record |
| T5 crash | CLIENT1 | (not judged) | | | | | | |
| T5 crash | CLIENT2 | (not judged) | | | | | | |
| T6 split 100 / 500 / 1000 | CLIENT1 | | | | | | | |
| T6 random 100 / 500 / 1000 | CLIENT1 | | | | — | — | | record |
| T8 1,000 over three PCs | CLIENT1-3 | (not judged) | | | | | | |

Also: T1 (tests passed, mutation check 10/10 caught), T2 (IDENTICAL or not), T7 (pass, and remarks), the
largest clock offset from step 2.4, the PCs used for each role, and the date.

## 5. What to send back

- The filled results sheet.
- The `results/lab/` folder from each client PC: `scp -r CLIENTn:rescuemesh-p2gossip/results/lab results-lab-clientn`
  from the laptop. Each run folder has `summary.json` (every number above, under `peers`), `peers.csv` and
  `requests.csv`.
- The full printed output of every run (copy the terminal, or add `| tee results/lab/<label>.txt` to each
  command).
- Anything that failed: the command, the full output, and which PC.

## 6. If something goes wrong

| Symptom | Likely cause | What to do |
|---|---|---|
| `--peers needs directory mode` | `--resource-clients` missing | keep `--resource-clients` above 0 on every client PC |
| T4 shows repairs and unacknowledged listeners on every PC | the PCs cannot reach each other on port 7500 | from CLIENT1: `nc -zv <CLIENT2-IP> 7500` while CLIENT2's run is going; check `--p2p-advertise` is the 10.7.57.x address, not 127.0.0.1 |
| Reports time out, or `ctl status` shows a node not ready | the cloud is not up, or `NODES` differs between PCs | `scripts/ssh-cluster.sh stop`, then `start`, and check `NODES` on every PC |
| `already has results/...` or a label clash | the folder exists from an earlier try | use a new label and folder (`-2` suffix) |
| Port 7400 or 7500 in use | an earlier `rm-load` is still running | `pkill -f rm-load` on that PC, then run again |
| P2P p99 of several seconds in T6 | the cloud or the PC is overloaded | record the cloud's report p99 and the PC's load (`uptime`); try `--peer-think-ms 4000` |
