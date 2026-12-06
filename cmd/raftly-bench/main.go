// Command raftly-bench measures throughput and latency of a running cluster.
//
//	raftly-bench -nodes http://localhost:8081,http://localhost:8082,http://localhost:8083 \
//	  -clients 32 -duration 20s
package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/trushipatel714/raftly/kv"
)

func main() {
	nodes := flag.String("nodes", "http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085", "comma-separated node URLs")
	clients := flag.Int("clients", 16, "number of concurrent clients")
	duration := flag.Duration("duration", 10*time.Second, "how long to run")
	readPct := flag.Int("reads", 50, "percentage of operations that are reads")
	flag.Parse()

	addrs := strings.Split(*nodes, ",")
	var mu sync.Mutex
	var latencies []time.Duration
	errors := 0

	start := time.Now()
	deadline := start.Add(*duration)
	var wg sync.WaitGroup
	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			cl := kv.NewClient(addrs)
			var local []time.Duration
			localErr := 0
			for i := 0; time.Now().Before(deadline); i++ {
				key := fmt.Sprintf("bench-%d-%d", c, i%100)
				t0 := time.Now()
				var err error
				if i%100 < *readPct {
					_, _, err = cl.Get(key)
				} else {
					err = cl.Put(key, fmt.Sprintf("v%d", i))
				}
				if err != nil {
					localErr++
					continue
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			latencies = append(latencies, local...)
			errors += localErr
			mu.Unlock()
		}(c)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if len(latencies) == 0 {
		log.Fatal("no successful operations; is the cluster running?")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	pct := func(p float64) time.Duration { return latencies[int(float64(len(latencies)-1)*p)] }

	fmt.Printf("operations: %d ok, %d failed in %s with %d clients (%d%% reads)\n",
		len(latencies), errors, elapsed.Round(time.Millisecond), *clients, *readPct)
	fmt.Printf("throughput: %.0f ops/sec\n", float64(len(latencies))/elapsed.Seconds())
	fmt.Printf("latency:    p50=%s  p90=%s  p99=%s  max=%s\n",
		pct(0.50).Round(time.Microsecond), pct(0.90).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond), latencies[len(latencies)-1].Round(time.Microsecond))
}
