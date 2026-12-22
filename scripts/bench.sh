#!/usr/bin/env bash
# Benchmarks a fresh three-server cluster on this machine. Extra arguments go
# to "zuvlul bench".
source "$(dirname "$0")/lib.sh"
trap stop_all EXIT
echo "cpu:     $(awk -F': ' '/model name/ { print $2; exit }' /proc/cpuinfo 2>/dev/null || true) x $(nproc)"
echo "kernel:  $(uname -sr)"
echo "go:      $(go version | cut -d' ' -f3)"
echo "disk:    $(df -PT "$RUN_DIR" | awk 'NR == 2 { print $2 }')"
echo "load:    $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || true) (1, 5, 15 min, before the test)"
for i in 1 2 3; do start_server "$i"; done
leader_id >/dev/null
"$BIN" bench -servers "$SERVERS" "$@"
