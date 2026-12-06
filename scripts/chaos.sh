#!/usr/bin/env bash
# Chaos testing for the Docker cluster: randomly crash, freeze and
# network-isolate nodes while a writer keeps appending to a key.
# At the end it checks that every acknowledged write is there exactly once.
#
# Usage: docker compose up -d --build && ./scripts/chaos.sh [rounds]
set -uo pipefail
ROUNDS=${1:-20}
NET=raftly-net
NODES=(node1 node2 node3 node4 node5)
URLS=(http://localhost:8081 http://localhost:8082 http://localhost:8083 http://localhost:8084 http://localhost:8085)
KEY="chaos-$(date +%s)"
ACKED=$(mktemp)

# Send one write, retrying on other nodes until one accepts it.
# Same client_id + seq on every retry, so the server never applies it twice.
write() {
  local seq=$1 val=$2
  local body="{\"op\":\"append\",\"key\":\"$KEY\",\"value\":\"$val\",\"client_id\":4242,\"seq\":$seq}"
  for attempt in $(seq 1 200); do
    local url=${URLS[$((RANDOM % 5))]}
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -X POST -d "$body" "$url/cmd")
    if [[ "$code" == "200" ]]; then return 0; fi
    sleep 0.1
  done
  return 1
}

writer() {
  local seq=1
  while [[ ! -f /tmp/raftly-chaos-stop ]]; do
    if write "$seq" "[$seq]"; then echo "[$seq]" >> "$ACKED"; seq=$((seq+1)); fi
  done
}

rm -f /tmp/raftly-chaos-stop
writer &
WRITER=$!

for r in $(seq 1 "$ROUNDS"); do
  victim=${NODES[$((RANDOM % 5))]}
  case $((RANDOM % 3)) in
    0) echo "round $r: crash $victim";    docker kill "$victim" >/dev/null; sleep 2; docker start "$victim" >/dev/null ;;
    1) echo "round $r: freeze $victim";   docker pause "$victim" >/dev/null; sleep 2; docker unpause "$victim" >/dev/null ;;
    2) echo "round $r: isolate $victim";  docker network disconnect "$NET" "$victim"; sleep 2; docker network connect "$NET" "$victim" ;;
  esac
  sleep 1
done

touch /tmp/raftly-chaos-stop
wait "$WRITER"
sleep 1

want=$(tr -d '\n' < "$ACKED")
got=""
for u in "${URLS[@]}"; do
  resp=$(curl -s --max-time 3 -X POST -d "{\"op\":\"get\",\"key\":\"$KEY\",\"client_id\":1,\"seq\":1}" "$u/cmd")
  if [[ "$resp" == *'"value"'* ]]; then
    got=$(echo "$resp" | sed -E 's/.*"value":"([^"]*)".*/\1/'); break
  fi
done
n=$(wc -l < "$ACKED")
if [[ "$got" == "$want" ]]; then
  echo "PASS: all $n acknowledged writes present exactly once, in order"
else
  echo "FAIL: data mismatch"; echo " want: $want"; echo "  got: $got"; exit 1
fi
