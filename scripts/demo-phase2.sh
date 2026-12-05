#!/usr/bin/env bash
# The Phase 2 demonstration (design log D154): one scenario per student, in directory mode. Each
# scenario prints what to look for. Scenarios 3, 4 and 6 run their owners' own demonstrations; 1 runs
# the workload over student 1's TCP link; 2 runs dissemination (student 2) with the split list and then
# random push for comparison. Each student may replace the body of their own function (keep its name, its
# number and the `say` line) and says "what to look for" in the same way.
#
#   scripts/demo-phase2.sh            all six scenarios on a fresh local three-node cluster
#   scripts/demo-phase2.sh 6          only scenario 6 (the cluster must already be up)
#   scripts/demo-phase2.sh 2 6        scenarios 2 and 6
#
#   1  direct P2P exchange                                    student 1 (D100-D109)
#   2  zone dissemination without a broadcast storm           student 2 (D110-D119)
#   3  an offline peer                                        student 3 (D120-D129)
#   4  a conflicting claim and the Reconciling state          student 4 (D130-D139)
#   5  peer discovery                                         student 5 (D140-D149)
#   6  scale and stress, and a client that crashes before Take   student 6 (D150-D159)
#
# For the lab PCs, start rm-node on each cloud machine with --resources directory and set
#   NODES=host1:7001,host2:7001,host3:7001 CLAIMS_LISTEN=0.0.0.0:7400 CLAIMS_ADVERTISE=<this machine>:7400 \
#     P2P_LISTEN=0.0.0.0:7500 P2P_ADVERTISE=<this machine>:7500 scripts/demo-phase2.sh
#
# Environment: RM_BIN (default target/release; set it to skip the build), NODES, OUT
# (results/demo-phase2), USERS (12), PEERS (500), RESOURCE_CLIENTS (2000), RM_DATA (data),
# RM_BASE_PORT (7001), PAUSE (seconds between scenarios, default 3; 0 for none).
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${RM_BIN:-target/release}
BASE=${RM_BASE_PORT:-7001}
NODES=${NODES:-127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))}
OUT=${OUT:-results/demo-phase2}
USERS=${USERS:-12}
PEERS=${PEERS:-500}
RC=${RESOURCE_CLIENTS:-2000}
PAUSE=${PAUSE:-3}
CLAIMS=()
[[ -n "${CLAIMS_LISTEN:-}" ]] && CLAIMS+=(--claims-listen "$CLAIMS_LISTEN")
[[ -n "${CLAIMS_ADVERTISE:-}" ]] && CLAIMS+=(--claims-advertise "$CLAIMS_ADVERTISE")
P2P=()
[[ -n "${P2P_LISTEN:-}" ]] && P2P+=(--p2p-listen "$P2P_LISTEN")
[[ -n "${P2P_ADVERTISE:-}" ]] && P2P+=(--p2p-advertise "$P2P_ADVERTISE")
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
load() { "$BIN/rm-load" --nodes "$NODES" run --resource-clients "$RC" "${CLAIMS[@]+"${CLAIMS[@]}"}" "$@"; }
say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
look() { printf '\033[36mLook for:\033[0m %s\n' "$*"; }
pause() { [[ "$PAUSE" == 0 ]] || sleep "$PAUSE"; }
only=("$@")
want() { [[ ${#only[@]} == 0 ]] || [[ " ${only[*]} " == *" $1 "* ]]; }

if [[ ${#only[@]} == 0 && "$NODES" == 127.0.0.1:* ]]; then
  [[ -n "${RM_BIN:-}" ]] || cargo build --release
  RM_BIN=$BIN bash scripts/cluster.sh clean
  RM_BIN=$BIN bash scripts/cluster.sh start --resources directory
  sleep 3
fi
mkdir -p "$OUT"

# ---------------------------------------------------------------------------------------------------
# 1. Direct P2P exchange (student 1). Replace with the TCP PeerLink and PeerHost once they are in:
#    two peers exchange envelopes directly, the servers' counters show no P2P payload.
# ---------------------------------------------------------------------------------------------------
scenario1() {
  say "1. Direct P2P exchange (student 1): peers over the TCP link, the cloud only for discovery"
  load --users 0 --peers 60 --peer-zones 4 --peer-mix 50,25,0,0,25 --peer-think-ms 300 --p2p tcp "${P2P[@]+"${P2P[@]}"}" --duration 8 \
    --label p2p-tcp --out "$OUT/p2p-tcp" | tail -4
  python3 - "$OUT/p2p-tcp/summary.json" <<'PY'
import json
import sys
with open(sys.argv[1]) as f:
    peers = json.load(f)["peers"]
for key in ("resource_offers_sent", "resource_offers_received", "claims_from_peer_offers"):
    if peers[key] == 0:
        sys.exit(f"Direct resource exchange failed at {key}")
print(f"{peers['claims_from_peer_offers']} direct claims granted using offers learned from peers")
PY
  look "'over tcp': the summaries went peer to peer on real sockets; 'P2P p50' a few ms; 'delivered to X/X'."
  look "The peers found each other through the directory (their rows' address is their P2P listener, D141)."
}

# ---------------------------------------------------------------------------------------------------
# 2. Zone dissemination without a broadcast storm (student 2, D110-D115): the split list, then random
#    push on the same workload for comparison.
# ---------------------------------------------------------------------------------------------------
scenario2() {
  say "2. Zone dissemination (student 2): the split list - every listener once, about two messages each"
  load --users 0 --peers "$PEERS" --peer-zones 8 --peer-mix 100,0,0,0 --gossip split --fanout 3 --hop-limit 4 \
    --duration 10 --label dissemination --out "$OUT/dissemination" | tail -3
  look "'delivered to X/X': every listener of every reporter's zone has the summary."
  look "'dissemination (split)': 'per listener' near 2 (one summary, one acknowledgement), 'duplicates' near 0,"
  look "'repairs' and 'unacknowledged' 0 on a healthy run: no broadcast storm, whatever the zone's size."
  say "   The same workload with random push gossip (the comparison):"
  load --users 0 --peers "$PEERS" --peer-zones 8 --peer-mix 100,0,0,0 --gossip random --fanout 3 --hop-limit 4 \
    --duration 10 --label dissemination-random --out "$OUT/dissemination-random" | tail -3
  look "Random push: many duplicates, and 'delivered to' falls short of every listener (the split list's is X/X)."
}

# ---------------------------------------------------------------------------------------------------
# 3. An offline peer (student 3). Replace with the pending store, the local log and the reconnection
#    order (re-register, held updates, changes_since, logged updates, claims to reconciliation).
# ---------------------------------------------------------------------------------------------------
scenario3() {
  say "3. An offline peer (student 3): held updates, the local log and the five-step reconnection"
  if cargo build --release --quiet --example offline_peer 2>"$OUT/offline-build.txt"; then
    "${CARGO_TARGET_DIR:-target}/release/examples/offline_peer" 2>&1 | tail -40
  else
    cat "$OUT/offline-build.txt"
  fi
  look "the peer acts while offline (each action on disk first, labelled speculative), then reconnects in five"
  look "steps: register, collect held updates, changes_since, send its log, hand its claims to reconciliation."
}

# ---------------------------------------------------------------------------------------------------
# 4. A conflicting claim (student 4, D130-D139): two peers claim one pump while offline and both act on
#    it; the pump and both incidents are Reconciling on all three servers until the loser withdraws, and
#    the loser is then granted the nearest free pump instead (D176).
#    Then the same for a response task, which the shared log decides. CONFLICT_PAUSE_MS (default PAUSE
#    seconds) holds the Reconciling state on screen; run `rm-ctl reconciling` elsewhere meanwhile.
# ---------------------------------------------------------------------------------------------------
scenario4() {
  local net=() hold=${CONFLICT_PAUSE_MS:-$((PAUSE * 1000))}
  [[ -n "${CLAIMS_LISTEN:-}" ]] && net+=(--listen "$CLAIMS_LISTEN")
  [[ -n "${CLAIMS_ADVERTISE:-}" ]] && net+=(--advertise "$CLAIMS_ADVERTISE")
  say "4a. A conflicting claim on a resource (student 4): two peers claim one pump offline, both act"
  "$BIN/rm-conflict" --nodes "$NODES" --pause-ms "$hold" --replace "${net[@]+"${net[@]}"}"
  look "step 3: both claims labelled speculative; step 4: the first to reach the owner is Confirmed;"
  look "step 5: the second lost after acting (Undo), and the pump and both incidents are Reconciling on all three"
  look "servers; step 6: after its withdrawal nothing is Reconciling, and the owner counts one contest closed;"
  look "step 7: instead of sending its responder home, the loser is granted pump B, the nearest free one (D176)."
  ctl reconciling || true
  look "each server's view of the Reconciling state, and whether they AGREE."
  pause
  say "4b. A conflicting claim on a response task (student 4): decided by the shared log"
  "$BIN/rm-conflict" --nodes "$NODES" --task --pause-ms "$hold"
  look "an online claim Granted; a second, not acted on, Refused; a third, acted on offline, Contested: the task"
  look "and its incident Reconciling on all three servers until that volunteer withdraws (Released)."
  ctl reconciling || true
}

# ---------------------------------------------------------------------------------------------------
# 5. Peer discovery (student 5): many clients register; queries by zone, capability and listeners on every
#    server's own copy; zone moves as they happen; the three copies hold the same rows.
# ---------------------------------------------------------------------------------------------------
scenario5() {
  say "5. Peer discovery (student 5): $RC resource owners and $PEERS peers register; every server answers the same"
  # Peers that mostly move between zones, in the background for as long as the queries take.
  load --users 8 --peers "$PEERS" --peer-think-ms 2000 --peer-mix 10,10,70,10 --duration 25 --warmup 1 --label discovery --out "$OUT/discovery" >"$OUT/discovery.txt" 2>&1 &
  local pid=$! rows k
  for k in $(seq 1 100); do
    rows=$(ctl dir status 2>/dev/null | awk '$1 == 1 { print $3 }')
    [[ "${rows:-0}" -ge $((RC + PEERS)) ]] && break
    sleep 0.2
  done
  ctl dir status || true
  echo "Who is online in zone 3, asked of each server's own copy:"
  ctl dir query --zone 3 --limit 4 || true
  echo "Who provides a pump, anywhere; and a medic in zone 3:"
  ctl dir query --kind pump --limit 0 || true
  ctl dir query --kind medic --zone 3 --limit 3 || true
  echo "Who listens to zone 3 (the peers an incident there is told to):"
  ctl dir query --listening 3 --limit 4 || true
  echo "Changes pushed to a subscriber of zone 3 during 3 s (each once, though three servers push it):"
  ctl dir watch --zone 3 --secs 3 2>&1 | tail -n 12 || true
  ctl dir subs || true
  # The peers move and the owners' rows change all the time, and the three copies are read one after the
  # other, so one reading may straddle a change. A row that really differed would differ in every reading.
  local try out=""
  for try in $(seq 1 60); do
    out=$(ctl dir check 2>&1 || true)
    grep -q '^CONSISTENT' <<<"$out" && break
    sleep 0.1
  done
  echo "The three copies hold the same rows, while they change (reading $try):"
  echo "$out"
  wait "$pid" || true
  look "thousands of rows, the same counts from every server's copy, and 'CONSISTENT' at the end;"
  look "rows with increasing versions as peers move between zones; nothing here goes through the shared log (D77, D140, D141)."
}

# ---------------------------------------------------------------------------------------------------
# 6. Scale and stress, and a client that crashes before Take (student 6, D150-D153).
# ---------------------------------------------------------------------------------------------------
scenario6() {
  say "6a. A client crashes between its plan and its Take (D92, presumed abort D150)"
  "$BIN/rm-load" --nodes "$NODES" crash --resource-clients 20 --late-take "${CLAIMS[@]+"${CLAIMS[@]}"}"
  look "the worker gives the plan up after its take timeout (2 s); the log accepts the abort and only then are"
  look "the items released; the late Take is refused by every server; the retry gets attempt 2, which is taken."
  ctl check || true
  pause
  say "6b. Scale and stress: $USERS users and $PEERS peers, 10% of reports crash before Take, 5% P2P loss, a worker silenced"
  load --users "$USERS" --peers "$PEERS" --crash-before-take 0.1 --p2p-loss 5 --peer-mix 60,10,10,20 --duration 20 \
    --silence-at 8 --silence-node worker --silence-ms 4000 --label stress --out "$OUT/stress" | tail -8
  python3 tools/p2_check.py "$OUT/stress" | tail -3
  look "users and peers keep being served while a worker is silent; 'presumed abort: N given up (N released)';"
  look "every crashed client's retry got a plan; 'delivered to X/X'; the check recomputes every number from the raw data."
  ctl check || true
}

for n in 1 2 3 4 5 6; do
  if want "$n"; then
    "scenario$n"
    pause
  fi
done
echo
echo "Results in $OUT/"
