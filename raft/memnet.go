package raft

import (
	"math/rand"
	"sync"
	"time"
)

// MemNetwork is a fake network for tests. It can disconnect nodes, cut the
// cluster into partitions, drop messages and add random delays, which is how
// the tests check that Raft survives a messy real world.
type MemNetwork struct {
	mu          sync.Mutex
	nodes       map[int]*Node
	connected   map[int]bool
	partitionOf map[int]int // nodes can only talk inside the same partition
	unreliable  bool
	rpcCount    int
}

func NewMemNetwork() *MemNetwork {
	return &MemNetwork{
		nodes:       map[int]*Node{},
		connected:   map[int]bool{},
		partitionOf: map[int]int{},
	}
}

// Register plugs a node into the network (also used after a restart).
func (net *MemNetwork) Register(id int, node *Node) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.nodes[id] = node
	net.connected[id] = true
}

// Connect or Disconnect a node entirely ("pull the network cable").
func (net *MemNetwork) Connect(id int)    { net.setConnected(id, true) }
func (net *MemNetwork) Disconnect(id int) { net.setConnected(id, false) }

func (net *MemNetwork) setConnected(id int, v bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = v
}

// Partition splits the cluster into groups that can't talk to each other.
func (net *MemNetwork) Partition(groups ...[]int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.partitionOf = map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			net.partitionOf[id] = g
		}
	}
}

// Heal removes all partitions.
func (net *MemNetwork) Heal() { net.Partition() }

// SetUnreliable makes the network drop ~10% of messages and add delays.
func (net *MemNetwork) SetUnreliable(v bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.unreliable = v
}

func (net *MemNetwork) RPCCount() int {
	net.mu.Lock()
	defer net.mu.Unlock()
	return net.rpcCount
}

func (net *MemNetwork) canTalk(from, to int) (*Node, bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.rpcCount++
	if !net.connected[from] || !net.connected[to] {
		return nil, false
	}
	if net.partitionOf[from] != net.partitionOf[to] {
		return nil, false
	}
	node := net.nodes[to]
	return node, node != nil && !node.killed()
}

func (net *MemNetwork) isUnreliable() bool {
	net.mu.Lock()
	defer net.mu.Unlock()
	return net.unreliable
}

// Endpoint returns a Transport for node `from`.
func (net *MemNetwork) Endpoint(from int) Transport { return &memEndpoint{net: net, from: from} }

type memEndpoint struct {
	net  *MemNetwork
	from int
}

func (e *memEndpoint) deliver(to int, handler func(n *Node)) bool {
	if e.net.isUnreliable() {
		time.Sleep(time.Duration(rand.Intn(27)) * time.Millisecond)
		if rand.Intn(10) == 0 {
			return false
		}
	}
	node, ok := e.net.canTalk(e.from, to)
	if !ok {
		time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond) // like a timeout
		return false
	}
	done := make(chan struct{})
	go func() { handler(node); close(done) }()
	select {
	case <-done:
	case <-time.After(RPCTimeout):
		return false
	}
	// The reply can be lost on the way back, too.
	if _, ok := e.net.canTalk(to, e.from); !ok {
		return false
	}
	if e.net.isUnreliable() && rand.Intn(10) == 0 {
		return false
	}
	return true
}

func (e *memEndpoint) RequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	var r RequestVoteReply
	ok := e.deliver(peer, func(n *Node) { n.HandleRequestVote(args, &r) })
	if ok {
		*reply = r
	}
	return ok
}

func (e *memEndpoint) AppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	// Copy entries so the receiver never shares memory with the sender,
	// just like a real network.
	a := *args
	a.Entries = append([]LogEntry(nil), args.Entries...)
	var r AppendEntriesReply
	ok := e.deliver(peer, func(n *Node) { n.HandleAppendEntries(&a, &r) })
	if ok {
		*reply = r
	}
	return ok
}
