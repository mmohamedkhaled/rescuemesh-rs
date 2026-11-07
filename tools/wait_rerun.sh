#!/usr/bin/env bash
until grep -q "rerun done" /root/rerun-quiet.log; do sleep 60; done
grep "^== " /root/rerun-quiet.log
echo "failed runs: $(grep -c "RUN FAILED" /root/rerun-quiet.log)"
