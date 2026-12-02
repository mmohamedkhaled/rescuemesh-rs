#!/usr/bin/env bash
# Phase 2 directory measurements on the emulated machines (design log D144): push latency and server
# cost by number of subscribers, false expiries under client-link loss for three heartbeat/expiry
# settings, and discovery query time. Needs root (sim6.sh); run from the repository on the Linux disk:
#
#   sudo tools/p2_dir_measure.sh [OUT]          default OUT: results/p2-dir/<date-time>
#
# Environment: RUNS (default 5), PUSH_SUBS (default 10,100,1000,3000), CLIENTS (default 1000),
# EXPIRY_S (seconds per expiry run, default 30), LOSSES (default 0,5,15,30), SETTINGS (heartbeat:expiry
# pairs in ms, default 500:1500,1000:3000,2000:6000).
#
# The nodes run in c1-c3 and the benchmark in u1, so every message crosses the emulated network. All
# six "machines" share this host's CPU and disk: the numbers compare settings with each other; the
# absolute values are for the lab PCs to give.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $EUID == 0 ]] || { echo "run as root"; exit 1; }
OUT=${1:-results/p2-dir/$(date +%Y%m%d-%H%M%S)}
RUNS=${RUNS:-5}
PUSH_SUBS=${PUSH_SUBS:-10,100,1000,3000}
CLIENTS=${CLIENTS:-1000}
EXPIRY_S=${EXPIRY_S:-30}
LOSSES=${LOSSES:-0,5,15,30}
SETTINGS=${SETTINGS:-500:1500,1000:3000,2000:6000}
NODES=10.10.0.1:7001,10.10.0.2:7001,10.10.0.3:7001
export RM_DATA=${RM_DATA:-data-p2dir}
if ip link show rmbr >/dev/null 2>&1; then echo "the emulated machines are in use (rmbr exists): not touching them"; exit 1; fi
mkdir -p "$OUT"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
cleanup() { scripts/sim6.sh down >/dev/null 2>&1 || true; rm -rf "$RM_DATA"; }
trap cleanup EXIT
cargo build --release --bins 2>&1 | tail -1
log "load average: $(cat /proc/loadavg)"
# The commit, and a fingerprint of the uncommitted changes to the code: an uncommitted tree is not the
# commit it sits on (design log D145; campaign1 logged 449ca36, older than the code it ran).
log "git: $(git describe --always --dirty) sources $(git diff HEAD -- src Cargo.toml Cargo.lock | sha256sum | cut -c1-12) untracked $(git ls-files --others --exclude-standard -- src | wc -l)"
scripts/sim6.sh up >/dev/null
bench() { scripts/sim6.sh run u1 target/release/rm-dirbench --nodes "$NODES" --out "$OUT/raw" "$@"; }
start_nodes() { # heartbeat expiry
  scripts/sim6.sh stop >/dev/null 2>&1 || true
  rm -rf "$RM_DATA"
  scripts/sim6.sh start --resources directory --dir-heartbeat-ms "$1" --dir-expiry-ms "$2" >/dev/null
  for _ in $(seq 1 100); do
    if target/release/rm-ctl --nodes "$NODES" dir check >/dev/null 2>&1; then return; fi
    sleep 0.2
  done
  log "the nodes did not come up"; exit 1
}

log "== push: subscribers $PUSH_SUBS, $CLIENTS background clients, default timers"
start_nodes 2000 6000
bench push --subscribers "$PUSH_SUBS" --clients "$CLIENTS" --changes 100 --runs "$RUNS" --heartbeat-ms 2000 | tee -a "$OUT/push.md"

log "== query: discovery query time by table size"
bench query --clients 1000,5000 --queries 200 --runs "$RUNS" --heartbeat-ms 2000 | tee -a "$OUT/query.md"

IFS=, read -ra SET <<<"$SETTINGS"
IFS=, read -ra LOSS <<<"$LOSSES"
for s in "${SET[@]}"; do
  hb=${s%%:*}; ex=${s##*:}
  start_nodes "$hb" "$ex"
  for l in "${LOSS[@]}"; do
    log "== expiry: heartbeat $hb ms, expiry $ex ms, loss $l% each way on u1 for ${EXPIRY_S} s"
    echo "heartbeat $hb ms, expiry $ex ms, loss $l%" >>"$OUT/expiry.md"
    # The loss is put on u1's link only for the measured window, from the host's network namespace
    # (the benchmark runs inside u1, where the link's devices are not visible).
    fault=()
    if [[ $l != 0 ]]; then
      fault=(--during "nsenter -t 1 -n scripts/sim6.sh link u1 loss $l >/dev/null" --after "nsenter -t 1 -n scripts/sim6.sh link u1 heal >/dev/null")
    fi
    bench expiry --clients "$CLIENTS" --seconds "$EXPIRY_S" --runs "$RUNS" --heartbeat-ms "$hb" "${fault[@]}" | tee -a "$OUT/expiry.md"
    # Each row: settings and loss, then the benchmark's raw line.
    tail -n "$RUNS" "$OUT/raw/expiry.csv" | sed "s/^/$hb,$ex,$l,/" >>"$OUT/expiry_by_setting.csv"
  done
  scripts/sim6.sh link u1 heal >/dev/null
done
sed -i "1i heartbeat_ms,expiry_ms,loss_pct,clients,run,seconds,false_expiries_per_server,rows_back_per_server,agree,recover_ms" "$OUT/expiry_by_setting.csv"
log "load average at the end: $(cat /proc/loadavg)"
log "done: $OUT"
