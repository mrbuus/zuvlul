#!/usr/bin/env bash
# Starts three servers with the live page and keeps them running until Ctrl-C.
# The clock is four times slower than normal, so that elections can be watched.
source "$(dirname "$0")/lib.sh"
trap stop_all EXIT
for i in 1 2 3; do start_server "$i" -demo -tick "${TICK:-200ms}"; done
leader=$(leader_id)
echo "Server $leader leads. Watch and disturb the cluster at http://127.0.0.1:$((BASE_PORT + 1))/"
echo "Data and logs: $RUN_DIR"
echo "Press Ctrl-C to stop."
wait
