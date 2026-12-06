#!/usr/bin/env bash
# Start a 5-node cluster on this machine without Docker.
# Client API: http://localhost:8081 ... 8085. Press Ctrl+C to stop all nodes.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/raftly ./cmd/raftly

PEERS="localhost:9001,localhost:9002,localhost:9003,localhost:9004,localhost:9005"
APIS="http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085"
mkdir -p logs
pids=()
for i in 1 2 3 4 5; do
  ./bin/raftly -id "$i" -peers "$PEERS" -apis "$APIS" -http ":808$i" -data "./data/node$i" \
    > "logs/node$i.log" 2>&1 &
  pids+=($!)
  echo "started node $i (pid $!) -> http://localhost:808$i, log: logs/node$i.log"
done
trap 'echo; echo stopping...; kill "${pids[@]}" 2>/dev/null; wait' INT TERM
echo "cluster running. try:  curl -X PUT -d Middletown localhost:8081/kv/trushi"
wait
