// Command raftly runs one node of a Raftly cluster.
//
// Example (node 1 of 3, all on one machine):
//
//	raftly -id 1 \
//	  -peers localhost:9001,localhost:9002,localhost:9003 \
//	  -apis  http://localhost:8081,http://localhost:8082,http://localhost:8083 \
//	  -http :8081 -data ./data/node1
package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/trushipatel714/raftly/kv"
	"github.com/trushipatel714/raftly/raft"
)

func main() {
	id := flag.Int("id", 1, "this node's number, starting at 1 (its position in -peers)")
	peers := flag.String("peers", "", "comma-separated Raft addresses of ALL nodes, in order")
	apis := flag.String("apis", "", "comma-separated public HTTP URLs of all nodes, in order (for leader hints)")
	httpAddr := flag.String("http", ":8080", "address for the client HTTP API")
	dataDir := flag.String("data", "./data", "directory for persistent Raft state")
	verbose := flag.Bool("v", false, "verbose Raft logging")
	flag.Parse()

	raft.Debug = *verbose
	peerList := split(*peers)
	if len(peerList) == 0 {
		log.Fatal("-peers is required")
	}
	if *id < 1 || *id > len(peerList) {
		log.Fatalf("-id must be between 1 and %d", len(peerList))
	}
	me := *id - 1

	storage, err := raft.NewFileStorage(*dataDir)
	if err != nil {
		log.Fatalf("storage: %v", err)
	}
	server := kv.NewServer(me, len(peerList), raft.NewRPCTransport(peerList), storage)

	raftAddr := peerList[me]
	if i := strings.LastIndex(raftAddr, ":"); i >= 0 {
		raftAddr = ":" + raftAddr[i+1:] // listen on all interfaces, same port
	}
	if _, err := raft.Serve(server.Raft(), raftAddr); err != nil {
		log.Fatalf("raft listen: %v", err)
	}

	handler := &kv.HTTPHandler{Server: server, APIAddrs: split(*apis)}
	go func() {
		if err := http.ListenAndServe(*httpAddr, handler); err != nil {
			log.Fatalf("http: %v", err)
		}
	}()
	log.Printf("raftly node %d up: raft=%s http=%s data=%s", *id, raftAddr, *httpAddr, *dataDir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("shutting down")
	server.Stop()
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
