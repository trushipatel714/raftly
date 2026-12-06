#!/usr/bin/env bash
# Show every node's role, term and log length.
for i in 1 2 3 4 5; do
  printf "node%s: " "$i"
  curl -s --max-time 1 "http://localhost:808$i/status" || echo "down"
done
