#!/usr/bin/env bash
# Every test that runs on one machine, in one command, with one summary at the end.
#
#   scripts/test-all.sh [LEVEL] [--only STEP,STEP] [--skip STEP,STEP] [--stop-on-fail] [--list]
#
# LEVEL (each one includes the levels above it):
#   quick       the Rust suite, as GitHub CI runs it                                  about 6 min
#   ci          everything GitHub CI runs: the suite, the fault checks, the harness   about 15 min
#               tests, the open-loop generator
#   phase2      + the Phase 2 checks: the Windows type-check, student 2's sweep       about 30 min
#               reproduced, the offline and conflict examples, the whole demo, the
#               no-P2P bench, a short campaign of every experiment, the offline
#               measurement
#   full        + the mutation check of every Phase 2 group (the default)             about 2 hours
#   everything  + the Phase 1 mutation check and the full local campaign              about 3.5 hours
#   (Times measured on 2026-12-01 on a shared 32-core machine; the phase2 level took 15 minutes there.)
#
# Output: results/test-all/<date-time>/: one log per step, and summary.txt with PASS, FAIL or SKIP,
# the time each step took, and a note. Exit status 1 if any step failed. `--list` prints the steps.
#
# Not here: student 5's directory measurements need root (sudo tools/p2_dir_measure.sh), and the
# tests on the lab PCs run from a laptop with scripts/lab-all.sh. Windows: scripts/test-all.ps1.
#
# Environment: OUT (default results/test-all/<date-time>); TEST_PORT (default 7100: the local clusters
# use TEST_PORT+100, +200 and +300, so a cluster on the default ports 7001-7003 is left alone).
set -uo pipefail
cd "$(dirname "$0")/.."
ROOT=$(pwd)

# name:level:what. Levels: 1 quick, 2 ci, 3 phase2, 4 full, 5 everything.
STEPS=(
  "rust-tests:1:cargo test --release --all-targets, one test at a time (as CI)"
  "build:2:cargo build --release --bins"
  "client-history:2:faulted TCP histories and WAL recovery (verify_client_history.py)"
  "owner-crash:2:resource-owner grants across an abrupt restart (rm-owner-check)"
  "storage-faults:2:grants fail closed on write and sync errors"
  "protocol-storage:2:acknowledged results survive later storage errors"
  "harness-syntax:2:the physical harness compiles (py_compile)"
  "harness-tests:2:physical harness regressions (test_physical*.py)"
  "history-checker:2:the client-history checker against adversarial histories"
  "openloop-generator:2:1k-20k arrivals with slow replies (verify_openloop_generator.py)"
  "windows-check:3:the whole tree type-checks for Windows (x86_64-pc-windows-gnu)"
  "gossip-sweep:3:student 2's dissemination sweep reproduces docs/gossip-measurements/sweep.csv"
  "examples:3:the offline-peer and conflicting-claims examples run to the end"
  "demo:3:scripts/demo-phase2.sh, all six scenarios on a fresh cluster"
  "p2pbench:3:rm-p2pbench: the servers carry no P2P (student 1, D104)"
  "campaign-smoke:3:every campaign experiment once, short, each run checked against its raw data"
  "offline-measure:3:student 3's offline measurement, one short run per offline time"
  "claims-soak:3:student 4's randomized claim test over 500 more seeds (SOAK_SEEDS; never held silently by two)"
  "mutation-p2:4:mutation check of the seven Phase 2 groups (every rule's test must catch its removal)"
  "mutation-phase1:5:mutation check of the Phase 1 entries (those of no Phase 2 group)"
  "campaign:5:the full local Phase 2 campaign (tools/p2_campaign.sh, 50 runs)"
)

usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; exit "${1:-0}"; }

LEVEL=full
ONLY=""
SKIP=""
STOP=0
while [[ $# -gt 0 ]]; do
  case $1 in
    quick) LEVEL=quick ;; ci) LEVEL=ci ;; phase2) LEVEL=phase2 ;; full) LEVEL=full ;; everything) LEVEL=everything ;;
    --only) ONLY=${2:?--only STEP,STEP}; shift ;;
    --skip) SKIP=${2:?--skip STEP,STEP}; shift ;;
    --stop-on-fail) STOP=1 ;;
    --list)
      for s in "${STEPS[@]}"; do IFS=: read -r n l w <<<"$s"; printf '%-20s %-10s %s\n' "$n" "$(echo quick ci phase2 full everything | cut -d' ' -f"$l")" "$w"; done
      exit 0 ;;
    -h|--help) usage 0 ;;
    *) echo "unknown argument: $1"; usage 2 ;;
  esac
  shift
done
case $LEVEL in quick) MAX=1 ;; ci) MAX=2 ;; phase2) MAX=3 ;; full) MAX=4 ;; everything) MAX=5 ;; esac

OUT=${OUT:-results/test-all/$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
SUMMARY=$OUT/summary.txt
PORT=${TEST_PORT:-7100}
BIN=target/release
export CARGO_TERM_COLOR=never

say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/progress.txt"; }

# --- helpers for the steps ------------------------------------------------------------------------

# A step's note, shown in the summary.
note() { echo "$*" >"$OUT/.note"; }

# The steps that need binaries build them first; cheap when they are up to date. The mutation check
# cleans the release build when it ends, so this also rebuilds after it.
bins() { cargo build --locked --release --bins 2>&1 | tail -2; }

# A fresh three-node cluster in directory mode on BASE, BASE+1, BASE+2, its data under $OUT.
cluster_up() {
  local base=$1 name=$2
  export RM_BASE_PORT=$base RM_DATA=$OUT/data-$name RM_BIN=$BIN
  scripts/cluster.sh clean >/dev/null 2>&1 || true
  scripts/cluster.sh start --resources directory >/dev/null || return 1
  local nodes="127.0.0.1:$base,127.0.0.1:$((base + 1)),127.0.0.1:$((base + 2))"
  for _ in $(seq 1 150); do
    if "$BIN/rm-ctl" --nodes "$nodes" status >/dev/null 2>&1; then sleep 1; return 0; fi
    sleep 0.2
  done
  echo "the nodes did not come up"; return 1
}
cluster_down() { scripts/cluster.sh clean >/dev/null 2>&1 || true; }

# A campaign's result: DIFF (a number its raw data does not give) fails the step; findings are noted.
campaign_result() {
  local dir=$1 line diffs ok findings
  line=$(grep 'checks:' "$dir/log.txt" | tail -1)
  [[ -n $line ]] || { echo "no checks line in $dir/log.txt"; return 1; }
  ok=$(sed -E 's/.*checks: ([0-9]+) OK.*/\1/' <<<"$line")
  diffs=$(sed -E 's/.* ([0-9]+) DIFF.*/\1/' <<<"$line")
  findings=$(sed -E 's/.* ([0-9]+) with a finding.*/\1/' <<<"$line")
  note "$ok OK, $diffs DIFF, $findings with a finding (see $dir/checks.txt)"
  [[ $diffs == 0 && $ok -gt 0 ]]
}

# --- the steps: each returns 0 (PASS), 77 (SKIP) or anything else (FAIL) --------------------------

step_rust_tests() { cargo test --locked --release --all-targets -- --test-threads=1; }
step_build() { cargo build --locked --release --bins; }
step_client_history() { bins && PYTHONPATH=tools python3 tools/verify_client_history.py --out "$OUT/client-history" --keys 4 --seeds 1; }
step_owner_crash() { bins && "$BIN/rm-owner-check" --out "$OUT/owner-crash"; }
step_storage_faults() { bins && python3 tools/verify_storage_faults.py --out "$OUT/storage-faults"; }
step_protocol_storage() { bins && PYTHONPATH=tools python3 tools/verify_protocol_storage_faults.py --out "$OUT/protocol-storage"; }
step_harness_syntax() {
  python3 -m py_compile tools/physical_campaign.py tools/physical_report.py tools/physical_24h.py \
    tools/physical_24h_analysis.py tools/physical_campaign_monitor.py tools/physical_openloop.py tools/physical_openloop_report.py
}
step_harness_tests() { PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test_physical*.py' -v; }
step_history_checker() { PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test_client_history.py' -v; }
step_openloop_generator() {
  cargo build --locked --release --bin rm-openloop &&
    PYTHONPATH=tools python3 tools/verify_openloop_generator.py --binary "$BIN/rm-openloop" --out "$OUT/openloop-generator"
}

step_windows_check() {
  if ! rustup target list --installed 2>/dev/null | grep -q '^x86_64-pc-windows-gnu$'; then
    note "the target is not installed: rustup target add x86_64-pc-windows-gnu"
    return 77
  fi
  cargo check --locked --target x86_64-pc-windows-gnu --all-targets
}

step_gossip_sweep() {
  cargo run --locked --release --example gossip_sweep -- "$OUT/sweep.csv" || return 1
  if diff -q "$OUT/sweep.csv" docs/gossip-measurements/sweep.csv; then note "identical to docs/gossip-measurements/sweep.csv"; else
    note "differs from docs/gossip-measurements/sweep.csv (see $OUT/sweep.csv)"; return 1
  fi
}

step_examples() {
  cargo run --locked --release --example offline_peer && cargo run --locked --release --example conflicting_claims
}

step_demo() {
  bins || return 1
  # The demo starts and stops its own cluster.
  export RM_BIN=$BIN RM_BASE_PORT=$((PORT + 100)) RM_DATA=$OUT/data-demo
  OUT=$OUT/demo PAUSE=0 scripts/demo-phase2.sh
  local rc=$?
  cluster_down
  return $rc
}

step_p2pbench() {
  bins || return 1
  local base=$((PORT + 200))
  cluster_up "$base" bench || { cluster_down; return 1; }
  "$BIN/rm-p2pbench" --servers "127.0.0.1:$base,127.0.0.1:$((base + 1)),127.0.0.1:$((base + 2))"
  local rc=$?
  cluster_down
  case $rc in 0) note "the servers carried no P2P" ;; 1) note "the servers carried P2P" ;; *) note "error (exit $rc)" ;; esac
  return $rc
}

step_campaign_smoke() {
  bins || return 1
  RM_BIN_READY=1 RM_BASE_PORT=$((PORT + 300)) RM_DATA=$OUT/data-campaign-smoke RUNS=1 DURATION=8 WARMUP=2 \
    PEERS=200 SCALE=100,400 RESOURCE_CLIENTS=500 tools/p2_campaign.sh "$OUT/campaign-smoke" || return 1
  campaign_result "$OUT/campaign-smoke"
}

step_offline_measure() {
  bins || return 1
  RUNS=1 PEERS=10 OFFLINE=1000,5000 tools/p2_offline_measure.sh "$OUT/offline-measure"
}

step_claims_soak() {
  RM_SOAK_SEEDS=${SOAK_SEEDS:-500} cargo test --locked --release --lib reconcile_sim::soak -- --ignored --nocapture 2>&1 | tee "$OUT/claims-soak.txt" | grep -E "^soak:|panicked" || true
  grep -q "^test result: ok. 1 passed" "$OUT/claims-soak.txt" && note "$(grep '^soak:' "$OUT/claims-soak.txt" | cut -c1-120)"
}

step_mutation_p2() {
  local g failed=""
  for g in p2-directory p2-peer p2-claims p2-offline p2-integration p2-gossip p2-hardening; do
    echo "=== $g"
    python3 tools/mutation_check.py --group "$g" || failed="$failed $g"
  done
  bins >/dev/null
  local caught missed
  caught=$(grep -c '^CAUGHT' "$OUT/mutation-p2.log" || true)
  missed=$(grep -c -E '^(MISSED|SKIP|BUILD)' "$OUT/mutation-p2.log" || true)
  note "$caught caught, $missed missed, skipped or not compiling${failed:+; groups with a gap:$failed}"
  [[ -z $failed ]]
}

step_mutation_phase1() {
  python3 tools/mutation_check.py --group phase1
  local rc=$?
  bins >/dev/null
  note "$(grep -c '^CAUGHT' "$OUT/mutation-phase1.log" || true) caught, $(grep -c -E '^(MISSED|SKIP|BUILD)' "$OUT/mutation-phase1.log" || true) missed, skipped or not compiling"
  return $rc
}

step_campaign() {
  bins || return 1
  RM_BIN_READY=1 RM_BASE_PORT=$((PORT + 300)) RM_DATA=$OUT/data-campaign tools/p2_campaign.sh "$OUT/campaign" || return 1
  campaign_result "$OUT/campaign"
}

# --- the run --------------------------------------------------------------------------------------

in_list() { [[ ",$2," == *",$1,"* ]]; }
selected() {
  local name=$1 level=$2
  if [[ -n $ONLY ]]; then in_list "$name" "$ONLY"; return; fi
  [[ $level -le $MAX ]] && ! in_list "$name" "$SKIP"
}

{
  echo "test-all, level $LEVEL${ONLY:+, only $ONLY}${SKIP:+, skipping $SKIP}"
  echo "started $(date '+%Y-%m-%d %H:%M:%S'), git $(git describe --always --dirty 2>/dev/null || echo '?'), $(uname -sm), $(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo '?') cpus, load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || echo n/a)"
  echo
  printf '%-20s %-5s %8s  %s\n' STEP RESULT TIME NOTE
} >"$SUMMARY"

FAILED=0
for s in "${STEPS[@]}"; do
  IFS=: read -r name level what <<<"$s"
  selected "$name" "$level" || continue
  fn=step_${name//-/_}
  say "$name: $what"
  rm -f "$OUT/.note"
  start=$SECONDS
  (cd "$ROOT" && "$fn") >"$OUT/$name.log" 2>&1
  rc=$?
  took=$((SECONDS - start))
  case $rc in 0) result=PASS ;; 77) result=SKIP ;; *) result=FAIL; FAILED=$((FAILED + 1)) ;; esac
  extra=$( [[ -f $OUT/.note ]] && cat "$OUT/.note" )
  [[ $result == FAIL && -z $extra ]] && extra="exit $rc; last lines of $name.log: $(tail -3 "$OUT/$name.log" | tr '\n' ' ' | cut -c1-160)"
  printf '%-20s %-5s %7ss  %s\n' "$name" "$result" "$took" "$extra" >>"$SUMMARY"
  say "  $result in ${took}s${extra:+: $extra}"
  if [[ $result == FAIL && $STOP == 1 ]]; then break; fi
done
rm -f "$OUT/.note"

{
  echo
  echo "finished $(date '+%Y-%m-%d %H:%M:%S'): $FAILED failed. Logs: $OUT"
} >>"$SUMMARY"
echo
cat "$SUMMARY"
[[ $FAILED == 0 ]]
