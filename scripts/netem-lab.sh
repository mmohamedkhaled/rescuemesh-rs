#!/usr/bin/env bash
# Real packet loss, delay and partitions on one Linux host, without sudo (design log D167).
#
#   scripts/netem-lab.sh [SCENARIO ...]       default: all of them
#
# Three server "machines" and one client "machine", each a Docker container with its own network stack and
# address; `tc netem` and blackhole routes are set inside the containers only, so nothing of the host's own
# network is touched. The binaries and libraries are the host's, mounted read-only. Needs a user who can use
# Docker, and any small image (IMAGE, default alpine). Everything it creates is called rmnet-* and removed
# at the end. It is the machine of scripts/sim6.sh for someone without root; it runs one load process.
#
# A scenario is NAME or NAME:ARGUMENT. All four machines' outgoing links get it, so a round trip has it twice:
#   base            the plain link (0.2 ms)          loss:P    P % of the packets lost
#   delay:MS        MS one way                       lossdelay:P:MS   both
# A fault on one link or pair, from 8 s after the warm-up for 10 s:
#   badserver:P     P % loss at server 2 only
#   cutserver[:S]   server 2 loses every packet (for S s instead of 10)
#   cutclient[:S]   the client machine loses every packet
#   split12         servers 1 and 2 cannot reach each other; server 3 and the clients reach both
#   flap            server 2 is cut for 1 s of every 2 s
#   killserver      server 2 is killed (SIGKILL) and started again on its data 10 s later
#   chaos           until 10 s before the end, every 4 s one of: a server killed and restarted, a server cut for
#                   3 s, 5 % loss everywhere, 30 ms everywhere, a pair of servers split, the link healed
# Every run: USERS users and PEERS peers for DURATION s on a fresh cluster, then the link is healed, and the
# run is checked: tools/p2_check.py (raw rows, agreement), rm-ctl check and rm-ctl dir check (replicas).
#
# With CLIENTS=3 the peers are spread over three client machines, so what they say to each other crosses the bad links
# too (with one machine it does not).
#
# Environment: OUT (results/netem/<date-time>), RUNS (1), DURATION (30), USERS (16), THINK (50 ms), PEERS (300), CLIENTS (1),
# NODE_FLAGS, LOAD_FLAGS, RM_BIN (target/release), IMAGE (alpine).
set -uo pipefail
cd "$(dirname "$0")/.."
BIN=$(realpath "${RM_BIN:-target/release}")
OUT=${OUT:-results/netem/$(date +%Y%m%d-%H%M%S)}
RUNS=${RUNS:-1} DURATION=${DURATION:-30} USERS=${USERS:-16} THINK=${THINK:-50} PEERS=${PEERS:-300} CLIENTS=${CLIENTS:-1} IMAGE=${IMAGE:-alpine}
ALL=(base loss:1 loss:3 loss:5 loss:10 delay:5 delay:20 delay:50 lossdelay:2:10 badserver:20 cutserver cutclient split12 flap)
ALL+=(killserver chaos)
sc=("$@"); [[ ${#sc[@]} == 0 ]] && sc=("${ALL[@]}")
NET=rmnet-$$ PLAIN="delay 0.2ms limit 100000"
FAILED=0
mkdir -p "$OUT"; OUT=$(realpath "$OUT")
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
M=(c1 c2 c3)
for k in $(seq 1 "$CLIENTS"); do M+=("u$k"); done
cleanup() { for m in "${M[@]}"; do docker rm -f "$NET-$m"; done >/dev/null 2>&1; docker network rm "$NET" >/dev/null 2>&1; }
trap cleanup EXIT
docker network create "$NET" >/dev/null || { echo "cannot use Docker"; exit 1; }
declare -A IP
for m in "${M[@]}"; do
  mkdir -p "$OUT/data/$m"
  docker run -d --name "$NET-$m" --hostname "$m" --network "$NET" --cap-add NET_ADMIN --ulimit nofile=1048576 --init \
    -v /usr:/usr:ro -v /usr/lib:/lib:ro -v /usr/lib64:/lib64:ro -v "$BIN:/rm:ro" -v "$OUT:/out" "$IMAGE" /usr/bin/sleep infinity >/dev/null || exit 1
  IP[$m]=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$NET-$m")
done
NODES=${IP[c1]}:7001,${IP[c2]}:7001,${IP[c3]}:7001
CL="1=${IP[c1]}:7001,2=${IP[c2]}:7001,3=${IP[c3]}:7001"
root() { local m=$1; shift; docker exec -u 0 "$NET-$m" /usr/bin/bash -c "$*"; }
as() { local m=$1; shift; docker exec -u "$(id -u):$(id -g)" -w /out "$NET-$m" "$@"; }
link() { root "$1" "PATH=/usr/sbin:/usr/bin; tc qdisc replace dev eth0 root netem $2"; }
links() { for m in "${M[@]}"; do link "$m" "$1"; done; }
block() { root "$1" "PATH=/usr/sbin:/usr/bin; ip route replace blackhole ${IP[$2]}/32"; }
unblock() { root "$1" "PATH=/usr/sbin:/usr/bin; ip route del blackhole ${IP[$2]}/32" 2>/dev/null; }
ctl() { as u1 /rm/rm-ctl --nodes "$NODES" "$@"; }
heal() { links "$PLAIN"; unblock c1 c2; unblock c2 c1; }
stop() { for m in c1 c2 c3; do root "$m" "/usr/bin/pkill -x rm-node"; done >/dev/null 2>&1; sleep 0.5; }
start_node() { # start_node I
  docker exec -d -u "$(id -u):$(id -g)" "$NET-c$1" /usr/bin/bash -c "exec /rm/rm-node --id $1 --cluster $CL --data /out/data/c$1 --resources directory ${NODE_FLAGS:-} >>/out/data/c$1/stderr.log 2>&1"
}
kill_node() { root "c$1" "/usr/bin/pkill -9 -x rm-node" >/dev/null 2>&1; }
fresh() {
  stop; rm -rf "$OUT"/data/c?; heal
  for i in 1 2 3; do
    mkdir -p "$OUT/data/c$i"
    start_node "$i"
  done
  for k in $(seq 1 100); do ctl json 2>/dev/null | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if len(s)==3 and all(s) else 1)' 2>/dev/null && { sleep 2; return 0; }; sleep 0.3; done
  log "the nodes did not start"; return 1
}
fault() { # fault NAME ARG: what happens 8 s into the measured time, for 10 s
  sleep 11   # the load's warm-up (3 s) and 8 s
  case $1 in
    badserver) link c2 "loss $2% limit 100000" ;;
    cutserver) link c2 "loss 100%" ;;
    cutclient) link u1 "loss 100%" ;;
    split12) block c1 c2; block c2 c1 ;;
    killserver) kill_node 2; sleep 10; start_node 2; return ;;
    chaos)
      RANDOM=$((7 + ${r:-1})); local end=$((SECONDS + DURATION - 18)) n
      while ((SECONDS < end)); do
        n=$((1 + RANDOM % 3)); local what=$((RANDOM % 6))
        echo "  chaos $(date +%T) $what on $n" >>"$OUT/chaos.txt"
        case $what in
          0) kill_node "$n"; sleep 2; start_node "$n"; sleep 2 ;;
          1) link "c$n" "loss 100%"; sleep 3; link "c$n" "$PLAIN"; sleep 1 ;;
          2) links "delay 0.2ms loss 5% limit 100000"; sleep 4 ;;
          3) links "delay 30ms limit 100000"; sleep 4 ;;
          4) block c1 c2; block c2 c1; sleep 4; unblock c1 c2; unblock c2 c1 ;;
          5) links "$PLAIN"; sleep 4 ;;
        esac
      done
      heal; return ;;
    flap) for k in 1 2 3 4 5; do link c2 "loss 100%"; sleep 1; link c2 "$PLAIN"; sleep 1; done; return ;;
  esac
  case $1 in cutserver|cutclient) sleep "${2:-10}" ;; *) sleep 10 ;; esac
  heal
}

log "netem-lab in $OUT: ${sc[*]}; $RUNS x ${DURATION}s, $USERS users, think $THINK ms, $PEERS peers; load average $(cat /proc/loadavg); $(nproc) cpus"
log "binaries $(sha256sum "$BIN/rm-node" "$BIN/rm-load" | cut -c1-12 | tr '\n' ' ') node flags '${NODE_FLAGS:-}' load flags '${LOAD_FLAGS:-}'"
for r in $(seq 1 "$RUNS"); do
  for s in "${sc[@]}"; do
    IFS=: read -r name a b <<<"$s"
    l=${s//:/-}-r$r
    log "$l"
    fresh || { FAILED=1; continue; }
    case $name in
      base) ;;
      loss) links "delay 0.2ms loss $a% limit 100000" ;;
      delay) links "delay ${a}ms limit 100000" ;;
      lossdelay) links "delay ${b}ms loss $a% limit 100000" ;;
      badserver|cutserver|cutclient|split12|flap|killserver|chaos) fault "$name" "${a:-}" & fpid=$! ;;
      *) log "no scenario $s"; FAILED=1; continue ;;
    esac
    load() { # load K USERS LABEL: client machine K
      local WORLD=(); ((CLIENTS > 1)) && WORLD=(--world-out "/out/$3.world" --peer-settle-ms 10000)
      as "u$1" /rm/rm-load --nodes "$NODES" run --resource-clients $((1000 / CLIENTS)) --claims-listen 0.0.0.0:7400 --claims-advertise "${IP[u$1]}:7400" \
        --users "$2" --think-ms "$THINK" --peers $((PEERS / CLIENTS)) --peer-think-ms 2000 --crash-before-take 0.02 --p2p tcp --p2p-listen 0.0.0.0:7500 --p2p-advertise "${IP[u$1]}:7500" \
        --duration "$DURATION" --warmup 3 --seed "$((300 + r + 1000 * ($1 - 1)))" --run "$r" --label "$3" --out "/out/$3" "${WORLD[@]}" ${LOAD_FLAGS:-} >>"$OUT/load-u$1.txt" 2>&1
    }
    lpids=()
    for k in $(seq 2 "$CLIENTS"); do load "$k" 0 "$l-u$k" & lpids+=($!); done
    load 1 "$USERS" "$l" || { log "  rm-load failed (kept)"; FAILED=1; }
    for p in "${lpids[@]}"; do wait "$p" || { log "  rm-load failed on another client machine (kept)"; FAILED=1; }; done
    [[ -n ${fpid:-} ]] && { wait "$fpid" 2>/dev/null; unset fpid; }
    heal; sleep 3
    if ((CLIENTS > 1)); then # what the peers of all machines know, together
      w=("/out/$l.world"); for k in $(seq 2 "$CLIENTS"); do w+=("/out/$l-u$k.world"); done
      as u1 /rm/rm-load worlds "${w[@]}" >"$OUT/worlds.tmp" && { sed "s/^/  all machines: /" "$OUT/worlds.tmp" | tee -a "$OUT/check.txt"; for d in "$OUT/$l" "$OUT/$l"-u?; do [[ -d $d ]] && cp "$OUT/worlds.tmp" "$d/worlds.json"; done; }
      rm -f "$OUT"/*.world "$OUT/worlds.tmp"
    fi
    for d in "$OUT/$l" "$OUT/$l"-u?; do
      [[ -d $d ]] || continue
      python3 tools/p2_check.py "$d" 2>&1 | sed "s#$OUT/##" | tee -a "$OUT/check.txt" | sed 's/^/  /'
      [[ ${PIPESTATUS[0]} == 0 ]] || { log "  p2_check: see check.txt"; FAILED=1; }
    done
    { echo "== $l"; ctl check; ctl dir check; } >>"$OUT/replicas.txt" 2>&1 || { log "  REPLICAS: $(tail -2 "$OUT/replicas.txt" | tr '\n' ' ')"; FAILED=1; }
  done
done
stop
rm -rf "$OUT/data"
python3 tools/netem_report.py "$OUT" | tee "$OUT/netem.md"
log "done: $OUT (failed: $FAILED)"
exit "$FAILED"
