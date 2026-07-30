#!/usr/bin/env bash
set -euo pipefail

# --- config ---
NWORKERS="${1:-4}"           # number of workers (default 4)
PLUGIN="${2:-wc.so}"         # plugin to run (wc.so or crash.so)
NREDUCE="${3:-10}"
PORT=":1234"
DIAL_ADDR="127.0.0.1:1234"

export S3_ENDPOINT=http://127.0.0.1:9000
export S3_BUCKET=mapreduce
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin

# --- track child PIDs so we can clean up on exit ---
pids=()
cleanup() {
  echo "cleaning up ${#pids[@]} processes..."
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

# --- wipe bucket for a clean run ---
mc rm --recursive --force "local/${S3_BUCKET}/" 2>/dev/null || true

# --- launch coordinator ---
echo "starting coordinator..."
./bin/coordinator -port "$PORT" -nreduce "$NREDUCE" -gc data/pg-*.txt &
COORD_PID=$!
pids+=("$COORD_PID")

# --- wait for the coordinator to actually be listening (readiness poll) ---
echo "waiting for coordinator to bind ${DIAL_ADDR}..."
for i in $(seq 1 30); do
  if bash -c "echo > /dev/tcp/127.0.0.1/1234" 2>/dev/null; then
    echo "coordinator is up."
    break
  fi
  sleep 0.2
  if [ "$i" -eq 30 ]; then
    echo "coordinator never came up; aborting."
    exit 1
  fi
done

# --- launch N auto-restarting workers ---
echo "starting ${NWORKERS} workers with ${PLUGIN}..."
for w in $(seq 1 "$NWORKERS"); do
  (
    while kill -0 "$COORD_PID" 2>/dev/null; do
      ./bin/worker -coordinator "$DIAL_ADDR" -plugin "$PLUGIN" || true
      # worker exited (crash or job done). If coordinator is gone, stop.
      kill -0 "$COORD_PID" 2>/dev/null || break
      sleep 0.5
    done
  ) &
  pids+=("$!")
done

# --- wait for the coordinator to finish the job, then we're done ---
wait "$COORD_PID"
echo "job complete."
