#!/usr/bin/env bash
# Real loss, delay and cuts on the lab PCs' own network, with tc (design log D175): the physical counterpart of
# scripts/netem-lab.sh. Needs passwordless sudo for /usr/sbin/tc on the three server PCs. Run on CLIENT1, which hosts
# the users and the resource owners.
#
#   scripts/link-lab.sh [SCENARIO ...]
#
# Scenarios (default: all of these): base, loss:P, delay:MS, lossdelay:P:MS on every server PC's outgoing packets, so a
# round trip between two servers crosses two bad links and every answer to the client one; badserver:P (P % loss) and
# cutserver (every packet lost) on server 2 only, from 8 s after the warm-up for 10 s.
# Every run: USERS users (16, think THINK ms, 50) for DURATION s (30) on a fresh cluster in directory mode; then every
# link is healed and the run is checked as in netem-lab.sh: tools/p2_check.py, rm-ctl check and rm-ctl dir check.
# tools/netem_report.py makes the table. A fault is also healed on the PC itself after its time, and every fault is
# healed when the script ends, however it ends.
#
# Environment: CLOUD_HOSTS, NODES, ADVERTISE (this PC's address), SSH, REMOTE_DIR (as for scripts/ssh-cluster.sh);
# OUT (results/link-lab/<date-time>), RUNS (1), DURATION, USERS, THINK, RM_BIN (target/release).
set -uo pipefail
cd "$(dirname "$0")/.."
: "${CLOUD_HOSTS:?}" "${NODES:?}" "${ADVERTISE:?set ADVERTISE to the address of this PC}"
BIN=${RM_BIN:-target/release}
OUT=${OUT:-results/link-lab/$(date +%Y%m%d-%H%M%S)} RUNS=${RUNS:-1} DURATION=${DURATION:-30} USERS=${USERS:-16} THINK=${THINK:-50}
SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}
export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
ALL=(base loss:1 loss:5 loss:10 delay:5 delay:20 delay:50 lossdelay:2:10 badserver:20 cutserver)
sc=("$@"); [[ ${#sc[@]} == 0 ]] && sc=("${ALL[@]}")
IFS=, read -ra HOSTS <<<"$CLOUD_HOSTS"
mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd)
FAILED=0
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
IFACE="\$(ip route get $ADVERTISE | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1)"
# shape N SPEC SECONDS: netem on server N's outgoing packets, removed on that PC after SECONDS whatever happens here.
shape() {
  $SSH "${HOSTS[$(($1 - 1))]}" "i=$IFACE; sudo -n tc qdisc replace dev \$i root netem $2 limit 100000 && (nohup sh -c 'sleep $3; sudo -n tc qdisc del dev '\$i' root' >/dev/null 2>&1 &)" </dev/null
}
heal() { local h; for h in "${HOSTS[@]}"; do $SSH "$h" "i=$IFACE; sudo -n tc qdisc del dev \$i root 2>/dev/null; true" </dev/null; done; }
cloud() { scripts/ssh-cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
trap 'heal; cloud clean' EXIT
for h in "${HOSTS[@]}"; do
  $SSH "$h" "sudo -n /usr/sbin/tc qdisc show >/dev/null" </dev/null || { echo "no passwordless sudo for tc on $h"; exit 1; }
done
log "link-lab in $OUT: ${sc[*]}; $RUNS x ${DURATION}s, $USERS users, think $THINK ms; servers $CLOUD_HOSTS; nodes $NODES; load average $(cat /proc/loadavg)"
for r in $(seq 1 "$RUNS"); do
  for s in "${sc[@]}"; do
    IFS=: read -r name a b <<<"$s"
    l=${s//:/-}-r$r
    log "$l"
    heal; cloud clean; sleep 1; cloud start
    ok=0; for k in $(seq 1 100); do ctl json 2>/dev/null | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if len(s)==3 and all(s) else 1)' 2>/dev/null && { ok=1; break; }; sleep 0.3; done
    [[ $ok == 1 ]] || { log "  the nodes did not start"; FAILED=1; continue; }
    sleep 2
    secs=$((DURATION + 60))
    case $name in
      base) ;;
      loss) for n in 1 2 3; do shape "$n" "loss $a%" "$secs"; done ;;
      delay) for n in 1 2 3; do shape "$n" "delay ${a}ms" "$secs"; done ;;
      lossdelay) for n in 1 2 3; do shape "$n" "delay ${b}ms loss $a%" "$secs"; done ;;
      badserver) (sleep 11; shape 2 "loss $a%" 10) & ;;
      cutserver) (sleep 11; shape 2 "loss 100%" 10) & ;;
      *) log "no scenario $s"; FAILED=1; continue ;;
    esac
    "$BIN/rm-load" --nodes "$NODES" run --resource-clients 1000 --claims-listen 0.0.0.0:7400 --claims-advertise "$ADVERTISE:7400" \
      --users "$USERS" --think-ms "$THINK" --crash-before-take 0.02 --duration "$DURATION" --warmup 3 --seed "$((300 + r))" --run "$r" \
      --label "$l" --out "$OUT/$l" >>"$OUT/load.txt" 2>&1 || { log "  rm-load failed (kept)"; FAILED=1; }
    wait
    heal; sleep 3
    python3 tools/p2_check.py "$OUT/$l" 2>&1 | sed "s#$OUT/##" | tee -a "$OUT/check.txt" | sed 's/^/  /'
    [[ ${PIPESTATUS[0]} == 0 ]] || { log "  p2_check: see check.txt"; FAILED=1; }
    { echo "== $l"; ctl check; ctl dir check; } >>"$OUT/replicas.txt" 2>&1 || { log "  REPLICAS: $(tail -2 "$OUT/replicas.txt" | tr '\n' ' ')"; FAILED=1; }
  done
done
python3 tools/netem_report.py "$OUT" | tee "$OUT/netem.md"
log "done: $OUT (failed: $FAILED)"
exit "$FAILED"
