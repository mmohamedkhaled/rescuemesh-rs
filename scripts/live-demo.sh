#!/usr/bin/env bash
# The live view on this machine: three servers with a request trace, and the page that watches them.
#
#   scripts/live-demo.sh          then open http://127.0.0.1:8770      Ctrl-C stops everything
#
# Environment: RM_BIN (default target/release; set it to skip the build), RM_BASE_PORT (7001), TRACE_EVERY (16).
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
BASE=${RM_BASE_PORT:-7001}
[[ -n "${RM_BIN:-}" ]] || cargo build --release --bins
export RM_BIN=${RM_BIN:-target/release} RM_BASE_PORT=$BASE RM_DATA=${RM_DATA:-data/live}
trap 'bash scripts/cluster.sh clean >/dev/null 2>&1 || true' EXIT
bash scripts/cluster.sh clean >/dev/null 2>&1 || true
bash scripts/cluster.sh start --resources directory --trace-every "${TRACE_EVERY:-16}" >/dev/null
sleep 3
python3 dashboard/live.py --nodes "127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))" --bin "$RM_BIN"
