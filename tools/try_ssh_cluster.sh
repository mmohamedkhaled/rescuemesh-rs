#!/usr/bin/env bash
# Exercise scripts/ssh-cluster.sh without real machines: a stand-in for ssh runs each remote
# command locally (three "machines" = three directories under /tmp, loopback ports 7311-7313),
# then the demo's control commands and a short load run go through it. Uses two spare cores.
set -euo pipefail
cd ~/rm-test
CORES=${CORES:-18,19}
FAKE=$(mktemp -d)
# "ssh HOST COMMAND": HOST picks a home directory, the command runs there.
cat >"$FAKE/ssh" <<'SH'
#!/usr/bin/env bash
while [[ "$1" == -o ]]; do shift 2; done
host=$1; shift
home=/tmp/fake-$host; mkdir -p "$home"; cd "$home"; exec bash -c "$*"
SH
chmod +x "$FAKE/ssh"
for h in m1 m2 m3; do rm -rf /tmp/fake-$h; mkdir -p /tmp/fake-$h/rescuemesh/target/release; cp target/release/rm-node /tmp/fake-$h/rescuemesh/target/release/; done
export SSH="$FAKE/ssh" CLOUD_HOSTS=m1,m2,m3 NODES=127.0.0.1:7311,127.0.0.1:7312,127.0.0.1:7313 NODE_FLAGS=""
S=scripts/ssh-cluster.sh
taskset -c $CORES $S start
sleep 2
$S status
$S clocks
target/release/rm-ctl --nodes $NODES status | cut -c1-60
taskset -c $CORES target/release/rm-load --nodes $NODES run --users 4 --requests 800 --warmup 1 --label ssh --out /tmp/fake-results/ssh | tail -1 | cut -c1-120
taskset -c $CORES $S restart 2
sleep 2
target/release/rm-ctl --nodes $NODES check | tail -1
$S collect /tmp/fake-results/events
ls /tmp/fake-results/events/node*/
$S clean
$S status
rm -rf "$FAKE" /tmp/fake-m1 /tmp/fake-m2 /tmp/fake-m3 /tmp/fake-results
