#!/usr/bin/env bash
# Student 4's lab test (design log D130-D139): the deliberate conflict, repeated, against a running cloud
# in directory mode, with every server checked and timed (`rm-conflict --check`). Run it on a client PC,
# in a built checkout; scripts/lab-all.sh runs it as its `conflict` step.
#
#   NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001 ADVERTISE=<this PC's lab IP> \
#     scripts/p2-conflict-lab.sh [OUT]
#
# RUNS (default 20) resource conflicts, each holding the contest for PAUSE_MS (default 1000: the loser
# takes a second to undo), then TASK_RUNS (default 3) task conflicts. A run fails if any server does not
# show the contest, or does not close it, within 10 s. OUT (default results/conflict-lab) gets every
# run's output (runs.txt) and summary.txt: PASS or FAIL, and the median and largest time
#   shown:   from the losing claim leaving the peer to all three servers showing the pump Reconciling;
#   cleared: from its Withdraw to all three servers having closed the contest.
# Environment: NODES (required), ADVERTISE (this PC's address the servers reach; default 127.0.0.1),
# PORT (the owner's claims port, default 7403), RUNS, TASK_RUNS, PAUSE_MS, BIN (default target/release),
# REPLACE (1: each resource run also checks that the loser is granted the nearest free pump, D176; default 1),
# STATE_DIR (if set, the owner saves its claims and contests there, one folder per run; D137).
set -uo pipefail
cd "$(dirname "$0")/.."
: "${NODES:?set NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001}"
OUT=${1:-results/conflict-lab}
BIN=${BIN:-target/release}
ADVERTISE=${ADVERTISE:-127.0.0.1}
PORT=${PORT:-7403}
RUNS=${RUNS:-20}
TASK_RUNS=${TASK_RUNS:-3}
PAUSE_MS=${PAUSE_MS:-1000}
REPLACE=${REPLACE:-1}
STATE_DIR=${STATE_DIR:-}
mkdir -p "$OUT"
LOG=$OUT/runs.txt
: >"$LOG"

failed=0
for i in $(seq 1 "$RUNS"); do
  echo "== resource run $i" >>"$LOG"
  extra=()
  [[ $REPLACE == 1 ]] && extra+=(--replace)
  [[ -n $STATE_DIR ]] && extra+=(--state-dir "$STATE_DIR/run$i")
  "$BIN/rm-conflict" --nodes "$NODES" --listen "0.0.0.0:$PORT" --advertise "$ADVERTISE:$PORT" --pause-ms "$PAUSE_MS" --check "${extra[@]+"${extra[@]}"}" >>"$LOG" 2>&1 || failed=$((failed + 1))
done
for i in $(seq 1 "$TASK_RUNS"); do
  echo "== task run $i" >>"$LOG"
  "$BIN/rm-conflict" --nodes "$NODES" --task --pause-ms "$PAUSE_MS" --check >>"$LOG" 2>&1 || failed=$((failed + 1))
done

stat() { # stat NAME: count, median and largest of NAME=<ms> over the RESULT lines
  grep -o "$1=[0-9]*" "$LOG" | cut -d= -f2 | sort -n |
    awk -v n="$1" '{ a[NR] = $1 } END { if (NR) printf "%s: %d runs, median %d ms, largest %d ms\n", n, NR, a[int((NR + 1) / 2)], a[NR]; else print n ": no runs" }'
}
{
  if [[ $failed == 0 ]]; then echo "PASS: $RUNS resource and $TASK_RUNS task conflicts, each shown and closed on all three servers"
  else echo "FAIL: $failed of $((RUNS + TASK_RUNS)) runs did not show or close the contest on every server (see runs.txt)"; fi
  stat shown_on_all_ms
  stat cleared_on_all_ms
  stat reconciling_ms
  [[ $REPLACE == 1 ]] && stat replaced_ms
  echo "pause (the loser's time to undo): $PAUSE_MS ms; nodes $NODES; owner at $ADVERTISE:$PORT; replace $REPLACE; saving owner: ${STATE_DIR:-no}"
} | tee "$OUT/summary.txt"
[[ $failed == 0 ]]
