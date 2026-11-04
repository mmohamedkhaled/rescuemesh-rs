# Independently paced physical overload sweep

Status: **queued**. Recorded trial results: **0**. Missing analysis remains explicit through failed full-arrival accounting.

Each fresh cluster receives a 15s/100-rps baseline, a 20s target pulse, then 120s/100-rps recovery probes and a 70s drain. Rates are aggregate across three client PCs. Three repetitions are planned per method/rate. Every planned arrival is accounted for, including generator misses.

| Method | Target RPC/s | Rep | Actual RPC starts/s | Completions/s during pulse | Target timeouts | Generator misses | p99 response ms | Recovery confirmed s | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|

Actual input is application RPC starts, not a server-acceptance count. Middleware multicasts to three peers and retries. Server received-frame counters include retried requests and direct Take/NotTaken messages. Explicit server overload rejection is unobservable; internal rejected-command events are reported separately. Successful-response percentiles exclude failures, whose counts and raw records remain explicit. Recovery requires low-rate probes and sampled server backlog to return to baseline bounds for three consecutive 5s windows; a client timeout alone is not recovery.

Full arrival accounting and pacing qualification are separate from performance success. Raw CSVs, source/binary identities, sample times, missed observations, faults/guard stops, final convergence checks and stopped stores remain on the controller. The short pulses do not establish sustained 10k/20k capacity, power-loss safety, Byzantine behavior or general history linearizability.
