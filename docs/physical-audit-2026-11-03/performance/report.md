# Physical performance, scale and recovery

Status: **completed-with-findings**. 165 / 165 trials audited; 441 client streams; 5,221,538 in-window completions; 0 failed requests; 116,919 successful late answers; 16,407 incident plans with unmet needs. 4 trial audit findings and 0 unreadable trial records. Source/provenance findings: 0.

Primary-campaign membership remains three servers. User scale is 12, 96, 384 and 1536 across three client PCs; stress uses 3072 users. Scale windows are 20 seconds, stress 90 seconds, recovery 50 seconds, and each soak 10 minutes. The primary campaign contains 108 scale trials, 9 stress trials, 18 recovery trials and 3 soak trials. A separate 27-trial experiment varies membership across three, four and five physical servers at a constant 1024 users on one dedicated client. Finite measured results and original raw evidence are kept separately from earlier correctness campaigns.

## Observed performance

Point ratios below compare observed means. They have no ratio confidence interval and do not establish a universal method ranking. Wider trial intervals and the full condition table should be read alongside them.

- Raft cloud, metric: highest observed mean 1,444.7 completed/s at 384 users ± 39.6 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 96 users. From 12 to 1536 users, throughput changed 1.57× and p99 changed from 34.7 to 3,910.5 ms (112.73×). At the largest observed load, worker shares were 35.1% / 34.8% / 30.2%; Jain fairness 0.995; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Raft cloud, random: highest observed mean 1,361.4 completed/s at 384 users ± 130.8 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 96 users. From 12 to 1536 users, throughput changed 1.41× and p99 changed from 22.2 to 3,879.1 ms (175.01×). At the largest observed load, worker shares were 35.3% / 33.9% / 30.8%; Jain fairness 0.996; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Raft cloud, static: highest observed mean 490.6 completed/s at 12 users ± 42.3 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 12 users. From 12 to 1536 users, throughput changed 0.84× and p99 changed from 29.3 to 3,200.3 ms (109.23×). At the largest observed load, worker shares were 0.0% / 0.7% / 99.3%; Jain fairness 0.338; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Raft cloud: 3→5 physical servers changed mean throughput from 1,340.6 to 1,865.8 completed/s (1.39×), and mean trial p99 from 2,729.2 to 1,837.3 ms (0.67×). Jain fairness at 5 servers: 0.996. All three repetitions are present at each membership.
- Raft cloud, 3072 users: 1,308.3 completed/s, mean trial p99 8,147.7 ms, 0 failed and 9213 successful late answers across 3 trial(s); 9213 requests were unanswered at the measured boundary. Fully fulfilled incident plans: 1,308.3/s. Late answers are retained separately from failed requests.
- Raft cloud, one 10.0-minute effort-3000 run: first/last 60-second throughput 157.7 / 157.7 completed/s (0.0% change). All-server RSS first/last 27.0 / 185.1 MiB, peak 199.8 MiB; observed RSS fit 15.35 MiB/min. This includes state retained for 30 minutes and does not identify a memory leak; one run provides no confidence interval.
- Paxos cloud, metric: highest observed mean 1,060.6 completed/s at 384 users ± 85.5 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 96 users. From 12 to 1536 users, throughput changed 2.72× and p99 changed from 222.3 to 7,399.3 ms (33.29×). At the largest observed load, worker shares were 12.8% / 38.7% / 48.5%; Jain fairness 0.818; fully fulfilled incident plans 99.7%. Complete three-repetition scale set.
- Paxos cloud, random: highest observed mean 969.7 completed/s at 1536 users ± 49.4 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 384 users. From 12 to 1536 users, throughput changed 2.59× and p99 changed from 107.9 to 5,683.8 ms (52.66×). At the largest observed load, worker shares were 24.7% / 37.4% / 37.9%; Jain fairness 0.966; fully fulfilled incident plans 99.8%. Complete three-repetition scale set.
- Paxos cloud, static: highest observed mean 488.1 completed/s at 12 users ± 43.6 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 12 users. From 12 to 1536 users, throughput changed 0.85× and p99 changed from 29.2 to 3,173.0 ms (108.74×). At the largest observed load, worker shares were 0.0% / 0.6% / 99.4%; Jain fairness 0.337; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Paxos cloud: 3→5 physical servers changed mean throughput from 1,001.3 to 1,336.5 completed/s (1.33×), and mean trial p99 from 5,160.7 to 3,614.8 ms (0.70×). Jain fairness at 5 servers: 0.864. All three repetitions are present at each membership.
- Paxos cloud, 3072 users: 747.2 completed/s, mean trial p99 17,981.8 ms, 0 failed and 9215 successful late answers across 3 trial(s); 9215 requests were unanswered at the measured boundary. Fully fulfilled incident plans: 740.3/s. Late answers are retained separately from failed requests.
- Paxos cloud, one 10.0-minute effort-3000 run: first/last 60-second throughput 156.2 / 156.7 completed/s (0.3% change). All-server RSS first/last 34.9 / 202.3 MiB, peak 234.0 MiB; observed RSS fit 15.74 MiB/min. This includes state retained for 30 minutes and does not identify a memory leak; one run provides no confidence interval.
- Direct directory, metric: highest observed mean 1,463.5 completed/s at 384 users ± 102.3 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 12 users. From 12 to 1536 users, throughput changed 0.98× and p99 changed from 61.5 to 3,776.3 ms (61.43×). At the largest observed load, worker shares were 34.8% / 33.7% / 31.5%; Jain fairness 0.997; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Direct directory, random: highest observed mean 1,388.6 completed/s at 1536 users ± 41.2 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 12 users. From 12 to 1536 users, throughput changed 1.08× and p99 changed from 60.0 to 3,172.2 ms (52.90×). At the largest observed load, worker shares were 35.0% / 34.2% / 30.8%; Jain fairness 0.996; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Direct directory, static: highest observed mean 479.6 completed/s at 12 users ± 44.9 (95% trial interval). The smallest tested load reaching 90% of that observed point maximum was 12 users. From 12 to 1536 users, throughput changed 0.84× and p99 changed from 49.7 to 3,285.9 ms (66.08×). At the largest observed load, worker shares were 0.0% / 0.8% / 99.2%; Jain fairness 0.339; fully fulfilled incident plans 100.0%. Complete three-repetition scale set.
- Direct directory: 3→5 physical servers changed mean throughput from 1,369.3 to 1,974.6 completed/s (1.44×), and mean trial p99 from 2,712.5 to 1,880.0 ms (0.69×). Jain fairness at 5 servers: 0.995. All three repetitions are present at each membership.
- Direct directory, 3072 users: 1,322.9 completed/s, mean trial p99 8,232.8 ms, 0 failed and 9212 successful late answers across 3 trial(s); 9212 requests were unanswered at the measured boundary. Fully fulfilled incident plans: 1,322.9/s. Late answers are retained separately from failed requests.
- Direct directory, one 10.0-minute effort-3000 run: first/last 60-second throughput 156.7 / 157.4 completed/s (0.5% change). All-server RSS first/last 33.7 / 371.6 MiB, peak 399.0 MiB; observed RSS fit 37.56 MiB/min. This includes state retained for 30 minutes and does not identify a memory leak; one run provides no confidence interval.

## Condition measurements

| Engine | Condition | Policy | Servers / clients | Users | n | Completed/s mean ± 95% CI | Trial p99 mean (ms) | Fully fulfilled plans/s | Failed |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| direct | crash-recovery | metric | 3 / 3 | 384 | 3 | 1,313.2 ± 39.1 | 1,239.6 | 1,313.2 | 0 |
| direct | membership-scale | metric | 3 / 1 | 1024 | 3 | 1,369.3 ± 21.2 | 2,712.5 | 1,369.3 | 0 |
| direct | membership-scale | metric | 4 / 1 | 1024 | 3 | 1,734.4 ± 67.6 | 2,213.9 | 1,731.3 | 0 |
| direct | membership-scale | metric | 5 / 1 | 1024 | 3 | 1,974.6 ± 61.8 | 1,880.0 | 1,952.5 | 0 |
| direct | quorum-recovery | metric | 3 / 3 | 384 | 3 | 1,313.3 ± 65.5 | 1,281.2 | 1,313.3 | 0 |
| direct | scale | metric | 3 / 3 | 384 | 3 | 1,463.5 ± 102.3 | 1,021.9 | 1,463.5 | 0 |
| direct | scale | metric | 3 / 3 | 96 | 3 | 1,444.3 ± 38.3 | 233.9 | 1,444.2 | 0 |
| direct | scale | metric | 3 / 3 | 12 | 3 | 1,416.0 ± 50.1 | 61.5 | 1,416.0 | 0 |
| direct | scale | metric | 3 / 3 | 1536 | 3 | 1,387.0 ± 134.1 | 3,776.3 | 1,386.9 | 0 |
| direct | scale | random | 3 / 3 | 384 | 3 | 1,376.4 ± 148.3 | 1,321.4 | 1,376.4 | 0 |
| direct | scale | random | 3 / 3 | 96 | 3 | 1,382.6 ± 125.0 | 315.4 | 1,382.5 | 0 |
| direct | scale | random | 3 / 3 | 12 | 3 | 1,282.6 ± 42.8 | 60.0 | 1,282.6 | 0 |
| direct | scale | random | 3 / 3 | 1536 | 3 | 1,388.6 ± 41.2 | 3,172.2 | 1,388.6 | 0 |
| direct | scale | static | 3 / 3 | 384 | 3 | 450.9 ± 6.3 | 851.7 | 450.9 | 0 |
| direct | scale | static | 3 / 3 | 96 | 3 | 473.9 ± 35.9 | 340.6 | 473.9 | 0 |
| direct | scale | static | 3 / 3 | 12 | 3 | 479.6 ± 44.9 | 49.7 | 479.6 | 0 |
| direct | scale | static | 3 / 3 | 1536 | 3 | 402.6 ± 42.5 | 3,285.9 | 402.6 | 0 |
| direct | soak | metric | 3 / 3 | 48 | 1 | 157.3 | 631.2 | 157.3 | 0 |
| direct | stress | metric | 3 / 3 | 3072 | 3 | 1,322.9 ± 53.1 | 8,232.8 | 1,322.9 | 0 |
| paxos | crash-recovery | metric | 3 / 3 | 384 | 3 | 941.2 ± 20.6 | 2,578.8 | 933.8 | 0 |
| paxos | membership-scale | metric | 3 / 1 | 1024 | 3 | 1,001.3 ± 45.2 | 5,160.7 | 989.4 | 0 |
| paxos | membership-scale | metric | 4 / 1 | 1024 | 3 | 1,143.0 ± 110.7 | 5,519.5 | 1,108.0 | 0 |
| paxos | membership-scale | metric | 5 / 1 | 1024 | 3 | 1,336.5 ± 104.3 | 3,614.8 | 1,271.2 | 0 |
| paxos | quorum-recovery | metric | 3 / 3 | 384 | 3 | 878.0 ± 49.4 | 3,007.0 | 872.1 | 0 |
| paxos | scale | metric | 3 / 3 | 384 | 3 | 1,060.6 ± 85.5 | 2,691.0 | 1,049.6 | 0 |
| paxos | scale | metric | 3 / 3 | 96 | 3 | 997.7 ± 38.5 | 1,279.0 | 994.8 | 0 |
| paxos | scale | metric | 3 / 3 | 12 | 3 | 337.9 ± 11.9 | 222.3 | 337.9 | 0 |
| paxos | scale | metric | 3 / 3 | 1536 | 3 | 919.0 ± 230.0 | 7,399.3 | 916.1 | 0 |
| paxos | scale | random | 3 / 3 | 384 | 3 | 962.2 ± 23.1 | 1,661.1 | 960.5 | 0 |
| paxos | scale | random | 3 / 3 | 96 | 3 | 837.7 ± 63.6 | 443.1 | 837.5 | 0 |
| paxos | scale | random | 3 / 3 | 12 | 3 | 374.6 ± 11.3 | 107.9 | 374.6 | 0 |
| paxos | scale | random | 3 / 3 | 1536 | 3 | 969.7 ± 49.4 | 5,683.8 | 968.1 | 0 |
| paxos | scale | static | 3 / 3 | 384 | 3 | 476.8 ± 64.8 | 807.1 | 476.8 | 0 |
| paxos | scale | static | 3 / 3 | 96 | 3 | 485.8 ± 44.4 | 206.4 | 485.8 | 0 |
| paxos | scale | static | 3 / 3 | 12 | 3 | 488.1 ± 43.6 | 29.2 | 488.1 | 0 |
| paxos | scale | static | 3 / 3 | 1536 | 3 | 417.0 ± 49.6 | 3,173.0 | 417.0 | 0 |
| paxos | soak | metric | 3 / 3 | 48 | 1 | 156.8 | 598.0 | 156.8 | 0 |
| paxos | stress | metric | 3 / 3 | 3072 | 3 | 747.2 ± 619.7 | 17,981.8 | 740.3 | 0 |
| raft | crash-recovery | metric | 3 / 3 | 384 | 3 | 1,288.0 ± 32.4 | 988.0 | 1,287.9 | 0 |
| raft | membership-scale | metric | 3 / 1 | 1024 | 3 | 1,340.6 ± 39.5 | 2,729.2 | 1,340.5 | 0 |
| raft | membership-scale | metric | 4 / 1 | 1024 | 3 | 1,670.3 ± 68.3 | 2,183.3 | 1,668.4 | 0 |
| raft | membership-scale | metric | 5 / 1 | 1024 | 3 | 1,865.8 ± 17.1 | 1,837.3 | 1,855.8 | 0 |
| raft | quorum-recovery | metric | 3 / 3 | 384 | 3 | 1,098.9 ± 231.9 | 3,857.6 | 1,098.8 | 0 |
| raft | scale | metric | 3 / 3 | 384 | 3 | 1,444.7 ± 39.6 | 896.2 | 1,444.4 | 0 |
| raft | scale | metric | 3 / 3 | 96 | 3 | 1,433.3 ± 68.1 | 207.2 | 1,433.1 | 0 |
| raft | scale | metric | 3 / 3 | 12 | 3 | 859.4 ± 10.6 | 34.7 | 859.4 | 0 |
| raft | scale | metric | 3 / 3 | 1536 | 3 | 1,348.7 ± 104.7 | 3,910.5 | 1,348.6 | 0 |
| raft | scale | random | 3 / 3 | 384 | 3 | 1,361.4 ± 130.8 | 1,291.1 | 1,361.2 | 0 |
| raft | scale | random | 3 / 3 | 96 | 3 | 1,340.0 ± 113.5 | 336.9 | 1,340.0 | 0 |
| raft | scale | random | 3 / 3 | 12 | 3 | 959.6 ± 5.4 | 22.2 | 959.6 | 0 |
| raft | scale | random | 3 / 3 | 1536 | 3 | 1,349.2 ± 38.1 | 3,879.1 | 1,349.1 | 0 |
| raft | scale | static | 3 / 3 | 384 | 3 | 468.8 ± 45.6 | 810.8 | 468.8 | 0 |
| raft | scale | static | 3 / 3 | 96 | 3 | 484.3 ± 89.4 | 210.0 | 484.3 | 0 |
| raft | scale | static | 3 / 3 | 12 | 3 | 490.6 ± 42.3 | 29.3 | 490.6 | 0 |
| raft | scale | static | 3 / 3 | 1536 | 3 | 410.6 ± 43.9 | 3,200.3 | 410.6 | 0 |
| raft | soak | metric | 3 / 3 | 48 | 1 | 157.3 | 596.8 | 157.3 | 0 |
| raft | stress | metric | 3 / 3 | 3072 | 3 | 1,308.3 ± 28.6 | 8,147.7 | 1,308.3 | 0 |

## Recovery observations

| Engine / fault / repetition | Recorded control interval (s) | Post-restore throughput criterion confirmed (s) | Post-restore throughput + latency criterion (s) | Longest completion gap (ms) |
|---|---:|---:|---:|---:|
| direct / quorum-recovery / 1 | 6.26 | 3.25 | 3.25 | 5.8 |
| direct / crash-recovery / 1 | 6.20 | 5.80 | 5.80 | 5.5 |
| paxos / crash-recovery / 1 | 6.20 | 3.80 | 5.80 | 36.2 |
| paxos / quorum-recovery / 1 | 6.30 | 3.23 | 4.23 | 6,671.9 |
| raft / quorum-recovery / 1 | 6.29 | 8.23 | 9.23 | 6,664.8 |
| raft / crash-recovery / 1 | 6.21 | 3.79 | 3.79 | 268.8 |
| raft / quorum-recovery / 2 | 6.29 | 13.24 | 14.24 | 6,598.3 |
| raft / crash-recovery / 2 | 6.23 | 3.77 | 3.77 | 307.8 |
| paxos / crash-recovery / 2 | 6.22 | 3.78 | 3.78 | 217.0 |
| direct / quorum-recovery / 2 | 6.25 | 3.26 | 3.26 | 7.2 |
| paxos / quorum-recovery / 2 | 6.30 | 4.23 | 4.23 | 6,567.8 |
| direct / crash-recovery / 2 | 6.21 | 4.79 | 4.79 | 6.8 |
| raft / quorum-recovery / 3 | 6.27 | 3.26 | 3.26 | 6,631.3 |
| direct / quorum-recovery / 3 | 6.25 | 3.26 | 3.26 | 17.5 |
| paxos / crash-recovery / 3 | 6.20 | 8.80 | 8.80 | 36.2 |
| direct / crash-recovery / 3 | 6.24 | 5.76 | 5.76 | 4.9 |
| paxos / quorum-recovery / 3 | 6.27 | 4.25 | 4.25 | 6,749.0 |
| raft / crash-recovery / 3 | 6.24 | 4.76 | 4.76 | 251.3 |

## Clock alignment at sampled instants

- `clock-audit-stream-early.json`: raw exchange intervals independently bound the maximum possible pairwise clock offset at 2.737 ms for that sampled batch. This is not a continuous campaign-wide drift bound.
- `clock-audit-stream-final.json`: raw exchange intervals independently bound the maximum possible pairwise clock offset at 3.033 ms for that sampled batch. This is not a continuous campaign-wide drift bound.

## Audit findings

- `0038-raft-quorum-recovery-metric-u128-r1`: Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application
- `0044-raft-crash-recovery-metric-u128-r1`: Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application
- `0091-raft-quorum-recovery-metric-u128-r3`: Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application
- `0123-raft-crash-recovery-metric-u128-r3`: Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application

## Methodology and limits

This campaign uses three physical server PCs and three physical client PCs. Scaling changes closed-loop concurrent users, not replica membership or geographic distribution. At saturation, closed-loop clients wait rather than maintain an independently scheduled arrival rate; these latency results do not measure open-loop queueing or correct for coordinated omission.

Each scaling condition has three fresh-cluster repetitions, paired workload seeds by repetition, and shuffled trial order. Latency percentiles pool successful in-window requests from the three clients within each trial. Condition estimates average independent trial values; two-sided 95% Student-t intervals use n=3 and two degrees of freedom. Client streams and individual requests are not independent repetitions. Intervals can be wide and do not establish a universal method ranking. Soak conditions have one run each and no confidence interval.

Native requests carry start_ms relative to the end of their own warm-up. An additive run-start.json marker records a Unix-millisecond timestamp before users spawn. The report aligns each client by load_started_unix_ms + warmup_ms. The marker is captured after output-directory creation, whereas the monotonic request clock starts just before that creation; this unmeasured local setup offset is an additional alignment uncertainty. NTP-synchronized status, sampled clock-offset bounds and marker granularity do not establish exact request-wall alignment or a continuous drift bound. Recovery timing includes these uncertainties, controller/SSH delay, and one-second bins. SIGKILL timestamps are recorded after the remote signal command returns, not at the exact kernel termination instant. Restart timestamps likewise follow the remote launch command, rather than marking the exact process start. Proxy control timestamps bound the gradual application and removal of the six directed cuts.

Throughput sums the three independently recomputed client completion rates. Successful requests must start in the measured window and finish by its end (native CSV rounding tolerance: 1 ms). Successful answers after the window are counted separately. Boundary-censored requests include all requests still unanswered at window close, including eventual failures. Failed requests, warm-up failures, retries and unmet resource needs are retained; zero request failures does not mean every incident obtained all requested resources. Fully fulfilled plans/s counts incident responses with zero unmet needs, excluding offer responses.

Recovery uses complete one-second bins in the intersection of the three measured client windows. The baseline is the last ten available complete seconds before injection. Service return requires three consecutive bins at or above 90% of that trial's prefault completion rate; latency return requires three bins with a nonempty p95 at or below twice its prefault pooled p95. Both window start and its confirming end are recorded. After-restore searches start at the first complete bin following final restore. A null result means the finite observed window did not demonstrate that criterion, not infinite recovery. Ready, eligibility and prefault-watermark catch-up are separate sampled admin observations. Catching a prefault index is not catching a moving live frontier. Final convergence is checked only after load ends.

Resource use comes from client1's node sampler only, avoiding triplicate cluster samples. CPU is process CPU time differentiated over sampled wall time, expressed as utilized cores; reset intervals are excluded. For restart trials this is the mean over observed non-reset intervals, rather than a whole-trial average that includes downtime. Observed CPU seconds and sampled durations are retained per node. RSS is sampled resident memory, not allocator usage, and log_bytes measures retained log size, not disk write bandwidth or total storage including snapshots. Missing-node samples are excluded from whole-cluster memory peaks. Soak RSS trend is an observed linear fit, not proof of a memory leak.

All methods use two planner workers per server, 500 ms leases, 30 minute retained outcomes, 3000 seeded cloud resources or 1000 owners per directory client, and snapshot interval 2000. Scale/stress/recovery effort is 300; ten-minute soak effort is 3000 and must not be pooled with the lighter workload. Fault trials alone use fixed-destination frame proxies. Peer isolation leaves clients, admin and resource owners reachable, and does not emulate a NIC or switch failure. SIGKILL preserves the original WAL directory; it is not a power-loss or disk-loss test.

The separate membership experiment varies physical server PCs from three to four to five, while holding one dedicated sixth-PC client at 1024 closed-loop users, effort 300, 3000 resources, and 25 measured seconds after five warm-up seconds. Each configuration has three independently restarted repetitions. The controller PC also hosts server four when membership is four or five. More servers also add planner workers and physical CPU capacity; this measures the deployed system as membership grows, not consensus overhead in isolation. One client can become a bottleneck. These results are kept separate from the three-client user-scaling conditions.

Raft node source is pinned to 09c328a2ab3f842f3c4a012ccea4804a463f6686; Paxos/direct nodes are pinned to 60e1a26ba763796314a6731cfeb410b213971be7. Native load clients only add the timing marker; per-host binary and source hashes are retained. This compares these implementations and request paths, not a controlled consensus-only microbenchmark. Direct replies can precede background replicated durability. Resource-owner grants remain volatile across owner restart and are not fenced across incarnations. These experiments neither prove history linearizability nor crash-safe owner leases. Retained WAL replay has its own scope and results in storage-audit.json; final equal-state fingerprints alone do not prove durable history.
