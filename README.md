# Raftly

A fault-tolerant, distributed key-value store built on the **Raft consensus algorithm**, written in Go with no external dependencies.

Raftly keeps your data on 5 servers at once. If up to 2 of them crash, freeze, or get cut off from the network, the cluster keeps working, and **no acknowledged write is ever lost or applied twice**.

---

## The idea in one picture

```
            client (curl / Go client)
                     │  PUT /kv/color = blue
                     ▼
   ┌──────────┐  AppendEntries  ┌──────────┐
   │  node 1  │ ──────────────▶ │  node 2  │
   │ (LEADER) │ ──────┐         └──────────┘
   └──────────┘       │         ┌──────────┐
        ▲             ├───────▶ │  node 3  │
        │             │         └──────────┘
   "3 of 5 have it    │         ┌──────────┐
    → committed!"     ├───────▶ │  node 4  │
                      │         └──────────┘
                      │         ┌──────────┐
                      └───────▶ │  node 5  │
                                └──────────┘
```

1. **Leader election**: nodes vote; whoever gets a majority (3 of 5) becomes leader.
2. **Log replication**: every request goes to the leader, which copies it to the others. Once a majority has stored it, it's *committed* and applied to every node's key-value map, in the same order.
3. **Crash recovery**: each node saves its term, vote and log to disk before replying, so it can restart and catch up.

## Features

- Raft leader election with randomized timeouts
- Log replication with fast log back-off (conflict term/index optimization)
- Persistence to disk with atomic writes (temp file + fsync + rename)
- **Check-quorum**: a leader that loses contact with the majority steps down by itself
- No-op entry on election so earlier entries commit immediately
- **Linearizable reads**: reads go through the log, so a cut-off old leader can never return stale data
- **Exactly-once writes**: each request carries `(client_id, seq)`, so client retries are deduplicated
- HTTP API with leader redirection, plus a Go client that finds the leader automatically
- 5-node Docker Compose cluster, chaos script, and a benchmark tool

## Project layout

```
raft/                  the Raft algorithm
  raft.go              election, replication, commit, apply
  storage.go           file storage (real) and memory storage (tests)
  transport_rpc.go     node-to-node messages over TCP (Go net/rpc)
  memnet.go            fake network for tests: partitions, drops, delays
  raft_test.go         Raft tests
kv/                    the key-value store on top of Raft
  server.go            applies committed commands, deduplicates retries
  http.go              HTTP API
  client.go            Go client with leader discovery and retries
  kv_test.go           KV tests, including the chaos test
cmd/raftly/            the node program
cmd/raftly-bench/      throughput / latency benchmark
scripts/               run-local.sh, status.sh, chaos.sh
```

## Running it

### Option A: on your machine (needs Go 1.24+)

```bash
./scripts/run-local.sh          # starts 5 nodes on ports 8081-8085
```

In another terminal:

```bash
./scripts/status.sh                                   # who is leader?
curl -X PUT -d Middletown localhost:8081/kv/trushi    # write (use the leader's port)
curl localhost:8081/kv/trushi                         # read
curl -X DELETE localhost:8081/kv/trushi               # delete
```

If you ask a follower, it answers `421` and tells you who the leader is:

```json
{"error":"not the leader","leader":"http://localhost:8084"}
```

Try killing the leader's process: within about half a second a new leader is elected and your data is still there.

### Option B: Docker (5 containers)

```bash
docker compose up -d --build
./scripts/status.sh
./scripts/chaos.sh 20            # 20 rounds of crashing / freezing / isolating nodes
docker compose down -v
```

`chaos.sh` keeps writing while it randomly **kills**, **freezes** (`docker pause`) and **network-isolates** nodes, then checks that every acknowledged write is present exactly once, in order.

## Testing

```bash
go test -race ./...              # everything (~30s)
go test -race -short ./...       # skip the chaos tests
go test -race -count=10 ./raft/  # run many times to shake out rare bugs
```

| Test | What it checks |
|------|----------------|
| `TestInitialElection` | exactly one leader is elected and stays leader |
| `TestReElection` | new leader after leader loss; no leader without a majority |
| `TestIsolatedLeaderStepsDown` | check-quorum: a cut-off leader gives up leadership |
| `TestFollowerFailure` | progress with 2 of 5 nodes down; they catch up later |
| `TestNoCommitWithoutMajority` | nothing commits with only 2 of 5 nodes |
| `TestLeaderPartitionDivergentLogs` | an old leader's uncommitted entries are thrown away |
| `TestCrashRecovery` | all nodes crash and restart from disk with no data loss |
| `TestChaos` | random crashes + partitions + 10% message loss; logs never disagree |
| `TestDuplicateRequestAppliedOnce` | retried writes are applied once |
| `TestNoStaleReadsFromMinority` | a partitioned old leader refuses reads |
| `TestChaosNoLostOrDuplicatedWrites` | 5 clients append through chaos; every acked write appears exactly once, in order |
| `TestRealNetworkCluster` | 3 nodes over real TCP + HTTP |

Every Raft test also checks the core safety rule on every apply: **no two nodes ever apply different commands at the same log index.**

## Benchmarking

With a cluster running:

```bash
go run ./cmd/raftly-bench -clients 16 -duration 20s -reads 50
```

Prints ops/sec and p50/p90/p99 latency. Record your own numbers (and your machine) here:

| Setup | Clients | Ops/sec | p50 | p99 |
|-------|---------|---------|-----|-----|
| 5 nodes, local processes | 16 | | | |
| 5 nodes, Docker | 16 | | | |
| 3 nodes, local processes | 16 | | | |

## Known limitations / roadmap

- [ ] **Faster persistence**: every write currently re-saves the whole log. An append-only write-ahead log plus batching many requests per fsync would raise throughput a lot.
- [ ] **Snapshots / log compaction**: the log grows forever right now.
- [ ] **Faster reads**: ReadIndex or leader leases instead of sending reads through the log.
- [ ] **gRPC + Protocol Buffers** for node-to-node messages (currently Go's built-in `net/rpc`).
- [ ] **Membership changes**: adding or removing nodes while running.
- [ ] **Linearizability checking** of chaos histories with [Porcupine](https://github.com/anishathalye/porcupine).
- [ ] A small web dashboard showing the leader and each node's log live.

## References

- Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus Algorithm* (Raft paper), 2014
- [raft.github.io](https://raft.github.io): visualization and resources
- MIT 6.5840 Distributed Systems labs
