# Shared by the scripts: a three-server cluster on localhost, in its own
# directory. Sourced, not run.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

BASE_PORT=${BASE_PORT:-8000}
RUN_DIR=${RUN_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/zuvlul.XXXXXX")}
BIN=$PWD/bin/zuvlul
declare -A PIDS

MEMBERS="" SERVERS=""
for i in 1 2 3; do
  MEMBERS+="${MEMBERS:+,}$i=127.0.0.1:$((BASE_PORT + 1000 + i))/127.0.0.1:$((BASE_PORT + i))"
  SERVERS+="${SERVERS:+,}127.0.0.1:$((BASE_PORT + i))"
done

start_server() { # ID [extra flags]
  local id=$1; shift
  "$BIN" serve -id "$id" -dir "$RUN_DIR/$id" -cluster-members "$MEMBERS" "$@" >>"$RUN_DIR/$id.log" 2>&1 &
  PIDS[$id]=$!
}

stop_all() {
  local id
  for id in "${!PIDS[@]}"; do kill "${PIDS[$id]}" 2>/dev/null || true; done
  wait 2>/dev/null || true
}

# leader_id prints the ID of the leader, waiting up to 10 seconds for one.
leader_id() {
  local id
  for _ in $(seq 200); do
    id=$("$BIN" status -servers "$SERVERS" -timeout 2s 2>/dev/null | awk '$2 == "leader" { print $1; exit }')
    if [[ -n $id ]]; then echo "$id"; return; fi
    sleep 0.05
  done
  echo "no leader; see the logs in $RUN_DIR" >&2
  return 1
}

go build -o "$BIN" ./cmd/zuvlul
