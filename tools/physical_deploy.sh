#!/usr/bin/env bash
# Run on lab control PC -04 after archiving the pinned revisions into ROOT/direct and ROOT/raft.
set -euo pipefail
ROOT=${1:?absolute campaign root}
[[ "$ROOT" == "$HOME"/rescuemesh-rs-campaign-* && "$ROOT" != *[\ \'\"\;]* ]] || exit 2
SSH="ssh -i $HOME/.ssh/rescuemesh_rs -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=yes"
mkdir -p "$ROOT/deploy-logs"
pids=()
for host in 10.7.57.146 10.7.57.18 10.7.57.72 10.7.57.215 10.7.57.225 10.7.57.21; do
  (
    if [[ "$host" != 10.7.57.215 ]]; then
      $SSH "$host" "test ! -e $ROOT && mkdir -p $ROOT/direct $ROOT/raft"
      for variant in direct raft; do
        rsync -az -e "$SSH" --exclude target/ "$ROOT/$variant/" "$host:$ROOT/$variant/"
      done
    fi
    $SSH "$host" ". \$HOME/.cargo/env; cd $ROOT/direct && cargo build --release --locked --bins && cargo test --release --locked && cd $ROOT/raft && cargo build --release --locked --bins && cargo test --release --locked"
  ) >"$ROOT/deploy-logs/$host.txt" 2>&1 &
  pids+=("$!")
done
failed=0
for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
if (( failed )); then echo 'Build or tests failed; inspect deploy-logs.'; exit 1; fi
echo 'Both revisions built and tested on all six physical PCs.'
