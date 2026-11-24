# RescueMesh local simulation dashboard

This website runs the actual Rust three-peer cloud, workload generator, and client middleware. The Python server manages its own local processes and serves HTML/CSS/JavaScript without a frontend build step. The JSON adapter uses existing Rust operations; election, replication, planning, lease, and recovery rules are unchanged.

## Start and stop

From the repository root on Ubuntu/Linux:

```sh
python3 dashboard/launcher.py --no-browser
```

Open **http://127.0.0.1:8765**. The launcher builds changed Rust executables and
reuses an already running dashboard. **Start cluster** launches three cloud peers
on free loopback ports, avoiding an existing manually started cluster. Python
3.10+, Rust/Cargo and the platform’s Rust build toolchain are prerequisites. The
website needs no Python web packages, Node build or remote account.

**Stop cluster** stops dashboard-owned cloud peers and workloads while retaining
results. To stop the website too, run:

```sh
python3 dashboard/launcher.py --stop
```

Closing a browser tab leaves the local server running. `--port 8766` selects a
different port; omit `--no-browser` to open the browser automatically. For
foreground output, run `python3 dashboard/server.py`. Logs and results stay in
ignored `dashboard/runtime/`.

On Windows, double-click `dashboard/start.cmd` (and `dashboard/stop.cmd` to stop),
or run `python dashboard\launcher.py` from the checkout. Windows builds require
the Rust/MSVC toolchain.

## Use the workspace

1. **Overview:** inspect each peer (ready, syncing, silent; there is no coordinator), eligibility, chosen/applied slots, costs, queues, and live accepted-plan throughput. Inject slow-worker delay, silence, CPU load, agreed faults, or loss/duplication. **Check replicas** compares full fingerprints after work settles.
2. **Simulated clients:** configure named groups with independent concurrency, think time, request mix, resources, duration, and workload seed. Multiple groups can run together. **Adjust load** cancels the previous run and restarts that group; cancelled runs stay recorded but are excluded from numerical comparisons.
3. **Interactive client:** choose a synthetic client, offer resources, submit category/zone/severity, and inspect the worker, actions, resource versions, and campus route. **Retry same request** preserves its ID and operation. This inspector is cleared when fresh cluster state starts.
4. **Experiments:** choose scenarios, policies, user levels, repetitions, duration/request budget, planner effort, and fault conditions. Each run starts from fresh cloud state. Repetition seeds start at the requested seed and are reused across compared policies. Conditions are shuffled within each repetition to reduce run-order bias. Scheduled faults and slowdowns require timed runs, because a request budget could end before the injection or outlast the condition. Periodic runs must leave time for a fault and recovery. Campaigns lock manual interventions and can be cancelled.
5. **Results:** compare completed runs; inspect latency distributions, worker timelines, queues, fairness, message overhead, failures, recovery, CPU, and conflicts. Download SVG figures, summary CSV, or a ZIP of each native run's raw data and settings.
6. **PDF requirements:** review the mapping to the supplied brief, survey, algorithm slides, and overview. Discovery, P2P, and offline reconciliation are identified as unimplemented Phase 2 engine features.

## Live physical telemetry and request traces

**Lab monitor** (`/#lab`) connects to the six-PC controller over existing SSH,
reads current generator/peer/host files, and labels live, stale and recorded
observations separately. Optional native request observations can be played
through middleware, TCP, IPC, planning and log application, including actual
priority terms. Start/stop controls on its local tab affect only the local
cluster. See [setup, sampling and measurement limits](../docs/dashboard-live-observability.md)
and the [six-PC verification](../docs/physical-audit-2026-11-05/observability/README.md).

## Flow Studio

**How it works** (`/#flow`) opens nine illustrated component chapters with a
scrubbable, deterministic timeline. They cover the incident and priority score,
client middleware, TCP byte framing, task/thread/process IPC, weighted worker
selection, agreement, routing and matching, resource authority, and durable
recovery. The page supports **three paths** (direct directory, current Paxos
cloud and historical Raft cloud) and **seven examples** (normal work, imbalance,
server failure, recovery, quorum loss, retries and resource conflict).

Choose a chapter, then use **Play scene**, the six beat buttons, or the time
slider. Change an input while paused to recalculate at the same time. **Focus**
expands the Studio; its own Method/Example selectors stay available. Click an
illustrated calculation to inspect it, drag to pan, or use zoom and **Fit**.
Space plays/pauses, left/right arrows step beats, and Escape exits focus. Reduced
motion disables camera travel and expansion transitions; manual inspection is
still available.

**Timing & narration** changes scene duration (6–90 seconds) and a beat’s title,
explanation and calculation caption. **Save example / Open example** round-trip
all inputs, the path/example, timings, narration and current time in JSON.
**Frame** downloads the exact current illustrated frame as a standalone SVG.
**Calculation reference** and **End-to-end request path** below the Studio retain
formulas, protocol steps, the system map and source references. See the detailed
[Flow Studio guide](../docs/dashboard-flow-studio.md).

These are **worked illustrations**, separate from observed engine state. They
make no control API calls and do not reconfigure the running cluster. The live
panel polls the actual local engine independently. **Six-PC report**,
**Directional faults** and **Performance & recovery** link to retained physical
evidence, including latency, stress, scaling and recovery measurements.

`flow_studio_browser_check.py` checks 189 method/example/chapter combinations,
1,323 timeline frames, reversible seeks, editable calculations, timing/narration,
JSON and SVG export, keyboard use, reduced motion and responsive layouts. With
optional existing Playwright and Chromium:

```sh
FLOW_BROWSER_EXECUTABLE=/path/to/chromium \
  python3 dashboard/flow_studio_browser_check.py --record
node --test dashboard/flow_math.test.cjs
```

`--record` also saves a playback montage. Artifacts stay under ignored
`dashboard/test-artifacts/flow-studio/`. The older `flow_browser_check.py` still
checks all 21 end-to-end walkthroughs (152 steps). Its optional `--live` starts
and stops a dashboard-owned local cluster and checks that a Raft explanation
never relabels the observed Paxos engine.

## Measurement semantics

- Live throughput counts **accepted incident plans**, derived from replicated counters. Completed-run throughput also counts resource offers. These have different denominators.
- Authoritative summaries and CSV files come from `rm-load`. Charts do not invent missing measurements.
- Histograms exclude warm-up, failed requests, and answers outside the native measured-window allowance. Negative-zero start times count as warm-up.
- Confidence intervals use Student-t critical values across independent completed repetitions, not individual requests. A single repetition has no interval. Different campaigns, scenarios, startup settings, effort, weights, and traffic conditions are separated. Exploratory client runs are not pooled into independent campaign statistics.
- Concurrent exploratory groups have their own request logs, throughput and latency. Native node counters (CPU, elections, messages and queues) describe the shared cluster over that group's window; they include overlapping groups. Controlled campaigns run one workload at a time.
- Native node sampling runs every 500 ms. The dashboard additionally polls `AdminReq::Sample` about once a second to avoid serializing full fingerprints. Monitoring has overhead and belongs in the methodology description.
- Windows RSS is unavailable from the engine and is displayed as unavailable. Live CPU is normalized process use relative to the peer's worker pool, rather than a separate machine's CPU counter.
- Consistency results include how many ready replicas were compared at the same applied index; a two-peer check is not presented as a three-peer result.
- Recovery counters come from the native post-drain timing sample. The later replica check may wait for additional catch-up, so a false recovery flag and a later three-peer match can both be correct. The extensive report retains censored recovery outcomes and compares them with saved event logs. An accepted transfer request is also distinct from an observed takeover; bounded transfer attempts can be abandoned.
- CPU burn affects this shared host. Slow-worker delay is useful for isolated local imbalance tests. Loss/duplication is injected at the peer-message layer; packet reordering and physical disk isolation are outside these controls.
- Workloads are synthetic and closed-loop. Three peers on this PC do not establish six-physical-machine validation.
- The native generator records workload seeds, but resource seeding and protocol timers also use time/randomness. Runs are comparable experiments, not bit-for-bit deterministic replays. Preserve settings and logs when interpreting results.

## Checks

```powershell
cargo test --release
python -m unittest discover -s dashboard -p test_server.py -v
node --check dashboard/static/app.js
```

With Playwright and Chromium available in a test environment, start the server and run `python dashboard/browser_check.py`. It drives actual local nodes and leaves small real test runs in the result library. Those runs exercise the application; they do not replace large-scale experiments. Screenshots and exports go to ignored `dashboard/test-artifacts/`.

The HTTP server binds only to localhost. Process-control requests require same-origin JSON. Arguments are validated and passed as executable argument lists without a shell. Shutdown stops only the processes this dashboard created. The application has no cloud publication or connection to other local projects.

## Reproduce the extensive evaluation

`evaluation-plan.json` contains the saved synthetic conditions: randomized policy comparisons,
scale, slow workers, 20-second coordinator silence, periodic agreed faults, loss/duplication,
leadership transfer, pre-vote/durability variants, and ten-minute retention observations. It is
a long sequential campaign on this PC. Start the dashboard and run:

```powershell
python -B dashboard/audit_campaigns.py --plan dashboard/evaluation-plan.json --out dashboard/runtime/my-evaluation
```

The runner uses the dashboard HTTP API and independently recomputes every run with
`tools/verify_run.py`. It stops on failed requests, divergent replicas, numeric disagreement,
or a scheduled condition that was not observed. The server retains every raw result.
The optional installed `psutil` module adds separate OS working-set and host-load samples;
the dashboard itself still requires only Python's standard library.

If verification is interrupted while its recorded campaign continues, repeat the same command
with `--resume-active`. It verifies already completed runs and continues observing that campaign;
it does not restart the native workloads. Configuration mismatches are rejected. Keep the original
audit index when diagnosing an interrupted run.

Run `audit_protocol.py` separately after performance experiments, with no active workloads,
for 30 cold starts, 30 quorum-loss trials, and 30 delayed-old-worker trials. It changes the local cluster:

```powershell
python -B dashboard/audit_protocol.py --out dashboard/runtime/my-protocol-check
```

`rm-audit-log` is a read-only audit tool for a **stopped** node's `raft` directory. It replays
the retained log from its snapshot and checks completion preconditions. It does not recheck
compacted history or prove that every persisted tail entry was committed. Keep those limits
when interpreting its counts.

The evaluation report is available from **Results → Evaluation report** once generated.
Native engine metrics remain distinct from OS measurements and from the local report's
statistical summaries. The report and its figures are standalone artifacts under
`docs/dashboard-audit-2026-10-20/`.

An interim publication includes only completed, verified conditions and labels remaining work.
Use `audit_report.py --interim` for such a checkpoint; it must not be presented as a completed
evaluation. Current source includes the ballot-deadline fix and its deterministic regression;
the broad original measurements retain their original native-binary revision.

The report generator additionally requires matplotlib. After the evidence and protocol audits
are complete, generate its tables and figures with `audit_report.py --evidence EVIDENCE_ROOT --out OUTPUT`.
The evidence root contains subdirectories with the campaign runner's `audit.json` indexes.
With the updated dashboard running, `python -B dashboard/audit_browser_check.py` checks the
actual 30-repeat durability variants, condition-preserving CSV export, chart colors, report
assets and mobile layout, then prints `report.pdf` using optional Playwright/Chromium.

## The wall: six screens in a row

`http://127.0.0.1:8770/` is now the wall. Each lab machine shows its own screen, and the six screens form one long
picture: a request leaves PC4's screen, crosses the screens in between, and arrives on S1's. Two cables run across
all six: the server mesh at the top (bids, shared log) and client-to-server RPC at the bottom.

- **Client screens (PC4, PC5, PC6):** send one request, start a load with a countdown that ends when it ends, run a
  test case, and watch the client middleware: request ID, encoded bytes, the 1 s wait, the first plan, `Take`.
- **Server screens (S1, S2, S3):** inbox, the six measurements and three bids (the winner lit), planner and claim, and
  this server's copy of the shared log. A silent server is covered in red stripes.
- **Messages:** a readable card at the sending socket, turned into bytes (bincode), flown along the cable, turned
  back into a card at the receiving socket. Messages that a server never received are drawn "not delivered".
- **Test cases** (client screens): one request step by step, a busy server, a 20 s failure, a victim chosen by the
  servers, lost and duplicated messages, and a ramp from 16 to 512 users. Each ends with a state check.

Every screen reads the same trace and draws it 3 s behind real time on its own clock. The live server measures each
server's clock against its own on every poll, so the screens stay in step without the machines' clocks agreeing.
Only requests sent from the page are drawn slowly, with a caption; during a load, one traced request is drawn every
two seconds, the same one on every screen.

On one computer, `scripts/live-demo.sh` shows all six in a 3 x 2 grid; the buttons at the top right open one screen.
On the lab machines, give every page the same screen order, left to right:

```bash
python3 dashboard/live.py --machine PC4 --nodes host1:7001,host2:7001,host3:7001 --advertise <this machine>:7400 --wall PC4,PC5,PC6,S1,S2,S3
python3 dashboard/live.py --machine S1  --nodes host1:7001,host2:7001,host3:7001 --wall PC4,PC5,PC6,S1,S2,S3
```

The earlier single-page view is still at `/classic`.

## Live view

A separate page that watches three running servers and shows requests moving between them. It starts no servers
of its own, so the same page works on one computer and on the six lab machines.

- **Overview tab:** all six machines. Bright dots are real requests. Click one, or a request in the bottom row: it
  grows into a card with that request's real bids, plan, `Take` messages and shared-log slots.
- **S1, S2, S3 tabs:** one server's bid measurements, counters, planned requests and copy of the log.
- **PC4, PC5, PC6 tabs:** one client machine's traced requests, answer times and which servers answered.
- **Freeze screen** (or the space bar) stops the screen so that it can be read; the system keeps running. The mouse
  on a list of requests holds that list still.

On one computer, which then plays all six machines:

```bash
scripts/live-demo.sh      # then open http://127.0.0.1:8770; Ctrl-C stops everything
```

On the six lab machines (not yet tried there), start the servers with the trace from any one of them, then run the
page on each machine. Each opens on its own tab.

```bash
scripts/ssh-cluster.sh deploy            # builds everything on every machine; deploy-bin copies only rm-node and rm-ctl
scripts/ssh-cluster.sh start --resources directory --trace-every 16

python3 dashboard/live.py --machine S1  --nodes host1:7001,host2:7001,host3:7001       # also S2, S3
python3 dashboard/live.py --machine PC4 --nodes host1:7001,host2:7001,host3:7001 --advertise <this machine>:7400   # also PC5, PC6
```

Then open http://127.0.0.1:8770 on that machine.

What is real and what is drawn:

- **Real:** every number and card comes from the servers. `--trace-every N` makes each server record every N-th
  request (`src/node/trace.rs`), read through the control channel. Requests sent from the page are always traced.
  A client machine's requests carry its number in their client ID (`rm-load --client-tag`).
- **Drawn:** only some requests are drawn, one after another, and slowly, so that they can be followed and clicked. Dim dots
  stand for the crowd and carry no data. Each card shows the real times. The counters always show the real totals.
- **Measure with the trace off.** It is off unless `--trace-every` is given, and its cost has not been measured.
- A machine's hardware shows only on that machine's own page. Server CPU and memory are read from Linux, so another
  system says "not reported".
- `failed` in the top bar comes from `rm-load`'s summary, when a load started from the page finishes.
