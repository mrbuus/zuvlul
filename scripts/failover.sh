#!/usr/bin/env bash
# Kills the leader with SIGKILL several times and measures how long writes stop.
# Every acknowledged write must still be there at the end.
source "$(dirname "$0")/lib.sh"
trap stop_all EXIT
z() { local cmd=$1; shift; "$BIN" "$cmd" -servers "$SERVERS" -timeout 20s "$@"; }
now_ms() { echo $(($(date +%s%N) / 1000000)); }

for i in 1 2 3; do start_server "$i"; done
leader=$(leader_id)
rounds=${ROUNDS:-5}
for round in $(seq "$rounds"); do
  z put "before-$round" "$round" >/dev/null
  kill -9 "${PIDS[$leader]}"
  wait "${PIDS[$leader]}" 2>/dev/null || true
  t0=$(now_ms)
  z put "after-$round" "$round" >/dev/null
  t1=$(now_ms)
  old=$leader
  leader=$(leader_id)
  echo "round $round: killed leader $old; server $leader took over; next write committed after $((t1 - t0)) ms"
  start_server "$old"
  sleep 1
done
for round in $(seq "$rounds"); do
  for k in before after; do
    [[ $(z get "$k-$round") == "$round" ]] || { echo "LOST: $k-$round"; exit 1; }
  done
done
echo "all $((2 * rounds)) acknowledged writes are present"
z status
