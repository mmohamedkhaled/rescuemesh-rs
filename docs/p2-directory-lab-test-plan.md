# Lab test plan: discovery, presence and the cloud side (student 5) on the six PCs

This plan is for whoever runs student 5's tests on the six lab PCs: three cloud PCs and three client
PCs. Everything runs from one command on a laptop, `scripts/p2-dir-lab.sh`. It deploys the build, runs
each test in order, prints PASS or FAIL where a test has a pass rule, and puts everything to send back
in one folder. Plan for about three hours, most of it unattended.

**What is tested, in one paragraph.** The directory says who is online, where, with what, and who
listens to which zone (design log D77-D83). Student 5 added subscriptions (a client keeps a live view
from all three servers), subscribed zones, the "changes since" read, and client-side faults (D140-D145).
So far all of it has run only on one machine. This plan measures it on real PCs:
- discovery query time and presence convergence;
- push latency with one connection per peer;
- false expiries under client-link loss, with independent client connections;
- the heartbeat tuning test;
- the option A/B comparison (D94).

## 1. Before you start

- **The build.** Branch `p2-directory`, the latest commit. On the laptop:
  `git fetch && git checkout p2-directory && git pull`.
- **The PCs.** SSH keys to the six PCs, as in the README section "Running on the six demo machines"
  and `docs/physical-testing.md`. Rust must be on the PCs: the deploy step builds there.
- **Passwordless sudo for `tc` on CLIENT1.** The expiry, tuning and link tests put packet loss on its
  network link. Without it those three are skipped, and the summary says so. Everything else still runs.
- **Nothing else on the PCs.** Nobody else may run tests on the PCs meanwhile. Ports 7001 (cloud) and
  7100-7103 (clients) must be free.
- **The laptop.** It needs `bash`, `rsync`, `ssh` and `python3`, as for `scripts/ssh-cluster.sh`.

## 2. Run it

On the laptop, in the repository:

```bash
export CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3          # node 1, 2, 3 in order (names from your SSH config)
export CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3
export NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001   # the lab-network addresses
scripts/p2-dir-lab.sh all 2>&1 | tee lab-run.log
```

It uses its own folder on the PCs (`~/rescuemesh-p2dir`), so it does not touch other groups' files. It
stops the nodes and removes any packet loss when it ends, also after Ctrl+C.

**If it stops part way** (a lost connection, a reboot): run only the steps that are left, by name, in
the same order. For example:

```bash
scripts/p2-dir-lab.sh check expiry tuning link ab 2>&1 | tee -a lab-run.log
```

Run `check` first every time: it finds out whether sudo works. Each run makes a new results folder.
Send them all.

## 3. The steps

| Step | Time | What it does | Pass rule |
|---|---|---|---|
| `check` | 1 min | Every PC answers over SSH; sudo for `tc` on CLIENT1; the PCs' clocks | Six PCs reachable |
| `deploy` | 5-10 min | Copies the checkout to the six PCs and builds there | The build succeeds on all six |
| `unit` | 5 min | Student 5's unit and end-to-end tests, on CLIENT1 | No test fails |
| `mutation` | 40 min | `tools/mutation_check.py --group p2-directory` on CLIENT1: each fix removed in turn, its test must fail | 39 of 39 caught |
| `query` | 3 min | Discovery query time with 1,000 and 5,000 clients | A measurement |
| `converge` | 5 min | Presence convergence: one client updates until all three copies hold it, at 0% and 20% loss | A measurement |
| `recover` | 3 min | Node 2 silent for 20 s, then the time until its copy matches the others | A measurement |
| `push` | 5 min | A row changes 100 times; latency to 10, 100, 1,000 and 3,000 subscribers of its zone, each with its own connection | A measurement |
| `expiry` | 50-120 min | 1,000 clients that never stop, on 100 independent hosts; loss of 0, 5, 15 and 30% on CLIENT1's link for 30 s; heartbeat/expiry 500/1,500, 1,000/3,000 and 2,000/6,000 ms. Every expiry counted is a false one | A measurement |
| `tuning` | 10 min | At the chosen 2,000/6,000 ms: loss of 1, 5 and 10% | No false expiry at 1% and 5% |
| `link` | 1 min | `ssh-cluster.sh link` on a real PC: a timed cut heals by itself, and a later fault is not ended by the earlier one's timer | Both hold |
| `ab` | 10 min | Option A (`--record background`) against no recording (`--record off`), load from the three client PCs, 5 runs each, interleaved | A measurement |

"A measurement" means there is no pass rule: student 5 compares the numbers with the earlier ones (D83,
D144) and with the other settings.

## 4. What to send back

- The whole results folder: `results/lab-p2dir/<date-time>/`. Zip it. Its `summary.md` has one line per
  test with PASS, FAIL, SKIP or DONE. The tables, the raw CSVs, the nodes' event logs and the clocks are
  next to it.
- `lab-run.log`, everything the script printed.
- A few lines of notes: anything unusual. For example, a PC that was slow or busy, another group on the
  network, a step you ran again, or an error you saw.

Do not fix anything in the code, and do not rerun a FAIL to make it pass. A FAIL is a result: send it
as it is.

## 5. If something goes wrong

| Symptom | What to do |
|---|---|
| `check` says a PC is not reachable | Fix SSH to that PC (`ssh CLIENT1 true` must work without a password), then run again. |
| `deploy` fails | `deploy.txt` in the results folder has the last lines of the build. Usually Rust is missing on a PC (`rustup`), or the disk is full. |
| "the nodes did not come up" | Another program may hold port 7001 on a cloud PC (`ss -ltnp \| grep 7001`). Stop it if it is yours, or ask. Then run the remaining steps. |
| The expiry, tuning and link steps say SKIP | There is no passwordless sudo for `tc` on CLIENT1. Ask the lab admin, or send the results as they are. |
| A step hangs for more than 20 minutes | Press Ctrl+C (the script stops the nodes and heals the link). Note it, then run the remaining steps by name. |
