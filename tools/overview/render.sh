#!/usr/bin/env bash
rm -rf /tmp/ov && mkdir -p /tmp/ov && pdftoppm -r 60 -png /mnt/e/rescuemesh-rs/rescuemesh-rs/docs/RescueMesh-Phase1-overview.pdf /tmp/ov/p && rm -f /mnt/e/rescuemesh-rs/rescuemesh-rs/results/overview-figs/p-*.png && cp /tmp/ov/*.png /mnt/e/rescuemesh-rs/rescuemesh-rs/results/overview-figs/ && ls /tmp/ov | wc -l
