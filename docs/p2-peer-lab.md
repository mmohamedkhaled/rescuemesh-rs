# Lab tests of the P2P link (student 1)

This is everything needed to run student 1's lab tests on the six PCs and send the results back. You
do not need to know the P2P code: one script does every step and checks every run as it ends. Design
log D105 explains why the tests are built this way.

The tests cover student 1's part: the TCP peer link, `PeerHost`, and the claim that the servers carry
no P2P traffic. They need only code that is already merged (the link, PeerHost, the bench, and the
directory). Nothing in them waits on another student's part.

## The short version

On -04 (10.7.57.215), the control PC:

```bash
cd ~/rescuemesh-rs-src
git fetch && git checkout <the branch or commit you were given>
. ./lab.env
nohup bash scripts/p2-peer-lab.sh >~/rm-p2-peer.log 2>&1 </dev/null &
tail -f ~/rm-p2-peer.log          # Ctrl+C stops watching, not the test
```

It takes about **2.5 hours** and needs nobody at the keyboard. At the end, the last two lines of the
log name two files: send both back (by USB stick, or `scp` to your laptop):

```
~/rm-p2-peer/results/<date-time>.tar.gz
~/rm-p2-peer/results/<date-time>.tar.gz.sha256
```

## Before you start

| Check | How | Why |
|---|---|---|
| Nobody else is using the six PCs | Ask; the other team also uses these PCs (port 7001) | Other traffic would mix with the measurements. The script also refuses to start if it sees our programs or our ports in use. |
| You can reach all six from -04 without a password | `ssh 10.7.57.146 true` (and .18, .72, .225, .21, .215) | The script drives the other five over SSH with the key in `lab.env`. |
| `lab.env` is there | `ls ~/rescuemesh-rs-src/lab.env` | It sets the SSH key and the addresses. |
| The checkout has the lab tests | `ls ~/rescuemesh-rs-src/scripts/p2-peer-lab.sh` | The repository is private and the shared account keeps no GitHub login: `git fetch` asks for a username and a token each time. Do not store them. A `git bundle` copied from a laptop works too. |
| Optional: passwordless `sudo` on the three client PCs | `ssh 10.7.57.225 sudo -n true` | With it, a "cut" really cuts the PC's network (`tc netem`), and the loss and delay scenarios run. Without it, the processes cut themselves off and the loss and delay scenarios are skipped (marked `SKIPPED`). Either way the run is valid; the README says which was used. Do not change any sudo settings to get it. |

The script copies the sources to `~/rm-p2-peer` on all six PCs and builds them there. It never
touches the other team's folders (`~/rescuemesh`, `~/RescueMesh*`) or our older ones.

## The layout

| PC | Address | Role in these tests |
|---|---|---|
| -28 | 10.7.57.146 | server 1 |
| -29 | 10.7.57.18 | server 2 |
| -30 | 10.7.57.72 | server 3 |
| -04 | 10.7.57.215 | client PC 1, and the control PC that runs the script |
| -06 | 10.7.57.225 | client PC 2 |
| -03 | 10.7.57.21 | client PC 3 |

- **Servers:** the three servers run `rm-node` in directory mode on port 18701. A fresh cluster
  (empty data) is started for every run.
- **Peers:** each client PC runs one process that hosts the peers. Each PC's peers talk directly to
  the other two PCs' peers, so all three client-to-client paths carry P2P traffic. The servers are
  used only to find the other peers.
- **Ports:** the peers use ports 18711–18732. Everything lives in `~/rm-p2-peer` on each PC.

## What runs, and what passes

Every scenario except the soak runs 3 times. **Pass** means the script's own check said so; you do
not judge anything by eye.

**0. The tests themselves**

| # | What happens | Passes when |
|---|---|---|
| 0.1 | `cargo test` of the link's test files on all six PCs: the contract, SimLinks, TCP link, PeerHost, the bench, this check, and student 6's cross-test of the link | Every test passes on every PC |

**1–3. Discovery, no P2P at the servers, latency** (tool: `rm-p2pbench`)

The bench puts 10 pinger peers on one client PC and 10 echo peers on another. The pingers find the
echoers through the servers. Then three windows of 20 s each run:
- **idle:** heartbeats only;
- **direct:** pings and answers peer to peer;
- **via the servers:** the same pings, sent as directory updates through the servers.

Every server's byte counters are read around each window.

| # | What happens | Passes when |
|---|---|---|
| 1.1 | Peers on each client PC register and find the other PCs' peers by a zone query. Measured in the 4.1 runs | Every host knows every other host's peers within 5 s |
| 2.1 | The bench on each client-PC pair in turn: 1→2, 2→3, 3→1 | No P2P frame reaches a server, and the servers' bytes during the direct window grow by at most 5% of the P2P bytes. The tool prints `the servers carried no P2P: yes` and exits 0 |
| 2.2 | The bench at 20, 80 and 320 pings a second per pair (16× the traffic) | The same, at every rate |
| 3.1, 3.2 | Round-trip p50/p95/p99, direct against through the servers, taken from 2.1 and 2.2 | Recorded; direct is expected to be lower |

**3.3–6. The link's promises under faults** (tool: `rm-p2pcheck`)

Each client PC hosts 20 peers. Every peer sends 5 numbered messages a second, in turn, to the other
two PCs' peers, for 40 s. Then there is a 12 s quiet period so that every send ends. Each process logs
every send, every ending (delivered or gave up) and every receipt. After the run, `rm-p2pcheck verify`
reads the three PCs' logs and the times of the faults, and checks four rules:

1. **At most once:** no peer received the same message twice (unless its process restarted in
   between).
2. **One ending per send:** every send ended exactly once, as delivered or gave up. A killed process
   may leave sends with no ending.
3. **Delivered while reachable:** a send was delivered if no cut, freeze or kill touched either PC
   from just before it until 6 s after it (the link's give-up time), and the receiver was running.
   Loss and delay are not excuses, because the PCs stay reachable through them. A process whose own
   loop did not run for over 0.5 s (a stall of the PC) counts as frozen for that time. It records the
   stall itself, and `check.txt` says how many there were.
4. **Delivered means received:** an acknowledged message is in the receiver's log.

A run passes only if rule 3 applied to at least one send. If every send was excused, for example
because a PC stalled the whole time, the run checked nothing, and it says so.

Faults start 10 s into the sends and always hit client PC 3 (or server 2).

| # | Fault | Passes when |
|---|---|---|
| 4.1 | None | All four rules hold; nothing gives up |
| 4.2 | Client PC 3 cut off for 3 s, shorter than the give-up | All four rules hold: the link's resends cover the cut |
| 4.3 | Client PC 3 cut off for 15 s, longer than the give-up | All four rules hold; sends during the cut may give up |
| 4.4 | 5%, then 20%, packet loss on PC 3 for 20 s (needs `tc`) | All four rules hold, and nothing is excused |
| 4.5 | 100 ms, then 1 s, extra delay on PC 3 for 20 s (needs `tc`) | All four rules hold; out-of-order arrivals counted |
| 4.6 | The peer process on PC 3 killed, and started again 3 s later on another port | All four rules hold. Its partners find its new address through the servers, and it receives again |
| 4.7 | No sends for 40 s (past the link's 30 s idle close), then sends again (a 60 s run) | All four rules hold after the reconnection |
| 4.8 | The process on PC 3 frozen for 5 s, then resumed | **Known limit, not pass or fail:** duplicates are counted but allowed. A frozen receiver with frames in its kernel buffer can receive a copy twice (D102) |
| 5.1 | Server 2 silent for 20 s (the project's failure model) | All four rules hold; p99 latency within 10% of 4.1 |
| 5.2 | Server 2's process stopped, and restarted 5 s later | The same |
| 5.3 | All three servers stopped | All four rules hold: peers that found each other need no cloud |
| 5.4 | Server 2 silent for 20 s, and the process on PC 3 killed and restarted during it | All four rules hold. PC 3 registers through the other two servers, and the others find it again |
| 6.1 | 300 peers on each client PC (900), 1 message a second each | All four rules hold; memory recorded |
| 6.2 | **Soak (once, 30 min):** every minute, a random fault on a random client PC: a cut of 1–20 s, or (with `tc`) 10% loss for 20 s | All four rules hold for the whole half hour |

A cut with `tc` stops all of the PC's outgoing packets, its SSH too, so -03 does not answer SSH during
a cut. That is expected; the cut ends on its own.

## Reading the results

The results folder has:

- `README.md`: every table, written by `tools/p2_peer_report.py`, with figures if matplotlib is
  installed. This is what goes into the report.
- `summary.tsv`: one line per run, with `PASS`, `FAIL`, `SKIPPED`, `KNOWN-LIMIT` or `ERROR`.
- `log.txt`: the script's own log, the same as `~/rm-p2-peer.log`.
- `env.txt`, `clocks.txt`, `fault-mode.txt`: the machines, how far apart their clocks were, and
  whether `tc` was used.
- One folder per run, for example `4.3-cut15s-r2/`:
  - `run.json`: what ran;
  - `check.txt`: the checker's verdict in words;
  - `check.json`: every count the README uses;
  - `faults.csv`: when each fault started and ended;
  - `logs/`: each process's `events.csv` and `meta.json`, the raw data;
  - `nodes_after.json`: the servers' counters after the run.

  A bench run has `bench.txt` and `bench.json` instead.

A `FAIL` is a result, not something to fix on the spot. Send the results back as they are.

## Options

| Variable | Default | Meaning |
|---|---|---|
| `REPEATS` | 3 | runs of each scenario |
| `QUICK=1` | off | one run of each, shorter windows, a 3-minute soak (about 35 minutes) |
| `ONLY` | all | for example `ONLY="4.3 5.1"`: only these scenarios |
| `DEPLOY=0` | 1 | skip copying and building (already done in an earlier run of the script) |
| `FAULTS` | auto | `tc`, `app` or `auto` (`tc` where `sudo -n` works on all three client PCs) |
| `SOAK_MIN` | 30 | length of the soak |

To try the whole procedure on one Linux machine first, with every host on loopback:
`LOCAL=1 QUICK=1 bash scripts/p2-peer-lab.sh`.

## If something goes wrong

| What you see | What to do |
|---|---|
| `Stop: something else is running` | Someone else is using the PCs. Wait, or ask them. The script has changed nothing yet. |
| `Stop: no rm-p2pcheck ... on <PC>` | The build failed on that PC. The log shows the last lines of the build; send them. |
| `the cluster did not become ready in 30 s` | That run is marked `FAIL` and the script goes on to the next one. If it happens on every run, a cloud PC is down: check it with `ssh 10.7.57.146 true` (and .18, .72). |
| `tc cut on client 3 failed` | `sudo -n` stopped working mid-run. Rerun with `FAULTS=app`. |
| You must stop early | `pkill -f p2-peer-lab.sh`, then `. ./lab.env; REMOTE_DIR=rm-p2-peer NODES=10.7.57.146:18701,10.7.57.18:18701,10.7.57.72:18701 CLOUD_HOSTS=10.7.57.146,10.7.57.18,10.7.57.72 scripts/ssh-cluster.sh stop`. The processes on the client PCs end on their own within a minute. Send back whatever is in the results folder. |
| To rerun only what failed | `DEPLOY=0 ONLY="4.3" nohup bash scripts/p2-peer-lab.sh >~/rm-p2-peer-2.log 2>&1 </dev/null &`. It writes a new results folder; send both. |

## What these tests do not show

- **App-mode cuts are weaker evidence.** Without `tc`, a "cut" is the process dropping its own
  traffic both ways. The connections stay open, so connection resets and reconnection backoff are not
  exercised. Those are covered by the repository's TCP tests (`tests/peer_tcp.rs`, through a proxy)
  and by student 1's cross-test.
- **Clocks.** Times come from four PCs' clocks, which NTP keeps within about 35 ms. Rule 3 adds 1 s
  on each side of every window to cover that, so a send that met a fault in that second is excused.
- **Delivery latency** is send to `Delivered`, which is the time until the acknowledgement is back,
  measured on the sender's clock. It is not a one-way time.
- **Other students' parts** (dissemination, held updates, claims, the incident view) do not run here.
  They are in their own tests and in student 6's campaign.
