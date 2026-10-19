#!/usr/bin/env bash
# Copy result sets from ~/rm in WSL to the Windows checkout (results/ is git-ignored), without
# the per-request logs, which are large and stay in WSL. The timeline of the growth run is kept.
#   wsl -d Ubuntu -- bash /mnt/e/rescuemesh-rs/rescuemesh-rs/tools/fetch_results.sh sim-final2 study2 ...
set -eu
for d in "$@"; do
  mkdir -p "/mnt/e/rescuemesh-rs/rescuemesh-rs/results/$d"
  rsync -a --exclude requests.csv "/root/rm/results/$d/" "/mnt/e/rescuemesh-rs/rescuemesh-rs/results/$d/"
  echo "copied $d"
done
