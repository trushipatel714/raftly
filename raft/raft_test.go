package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// ---------- test harness ----------

type cluster struct {
	t        *testing.T
	n        int
	net      *MemNetwork
	nodes    []*Node
	storages []*MemStorage

	mu      sync.Mutex
	applied []map[int][]byte // per node: index -> command
	gen     []int            // bumps on every restart, to ignore messages from a dead instance
	errMsg  string
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{
		t:        t,
		n:        n,
		net:      NewMemNetwork(),
		nodes:    make([]*Node, n),
		storages: make([]*MemStorage, n),
		applied:  make([]map[int][]byte, n),
		gen:      make([]int, n),
	}
	for i := 0; i < n; i++ {
		c.storages[i] = NewMemStorage()
		c.start(i)
	}
	t.Cleanup(func() {
		for _, nd := range c.nodes {
			if nd != nil {
				nd.Kill()
			}
		}
	})
	return c
}

// start boots node i from its saved storage (used for first boot and restarts).
func (c *cluster) start(i int) {
	applyCh := make(chan ApplyMsg, 100)
	c.mu.Lock()
	c.applied[i] = map[int][]byte{}
	c.gen[i]++
	gen := c.gen[i]
	c.mu.Unlock()
	node := NewNode(i, c.n, c.net.Endpoint(i), c.storages[i], applyCh)
	c.nodes[i] = node
	c.net.Register(i, node)
	go func() {
		for m := range applyCh {
			c.recordApply(i, gen, m)
		}
	}()
}

func (c *cluster) recordApply(i, gen int, m ApplyMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.gen[i] {
		return // message from a crashed instance
	}
	// Safety check: every node must apply the same command at the same index.
	for j := 0; j < c.n; j++ {
		if prev, ok := c.applied[j][m.Index]; ok && !bytes.Equal(prev, m.Command) {
			c.errMsg = fmt.Sprintf("node %d applied %q at index %d but node %d applied %q",
				i, m.Command, m.Index, j, prev)
		}
	}
	if _, ok := c.applied[i][m.Index-1]; m.Index > 1 && !ok {
		c.errMsg = fmt.Sprintf("node %d applied index %d out of order", i, m.Index)
	}
	c.applied[i][m.Index] = m.Command
}

// crash kills node i and restarts it with only what it saved to disk.
func (c *cluster) crash(i int) {
	c.nodes[i].Kill()
	c.storages[i] = c.storages[i].Copy()
}

func (c *cluster) restart(i int) { c.start(i) }

func (c *cluster) checkNoErrors() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.errMsg != "" {
		c.t.Fatal(c.errMsg)
	}
}

// checkOneLeader waits for exactly one leader among the given nodes.
func (c *cluster) checkOneLeader(among []int) int {
	for iter := 0; iter < 30; iter++ {
		time.Sleep(100 * time.Millisecond)
		leadersByTerm := map[int][]int{}
		for _, i := range among {
			if term, isLeader := c.nodes[i].State(); isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], i)
			}
		}
		lastTerm := -1
		for term, ls := range leadersByTerm {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if lastTerm >= 0 {
			return leadersByTerm[lastTerm][0]
		}
	}
	c.t.Fatal("expected one leader, got none")
	return -1
}

func (c *cluster) checkNoLeader(among []int) {
	for _, i := range among {
		if _, isLeader := c.nodes[i].State(); isLeader {
			c.t.Fatalf("node %d is leader but should not be", i)
		}
	}
}

func all(n int) []int {
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

func without(ids []int, drop ...int) []int {
	var out []int
outer:
	for _, id := range ids {
		for _, d := range drop {
			if id == d {
				continue outer
			}
		}
		out = append(out, id)
	}
	return out
}

// nCommitted reports how many nodes have applied index, and the command.
func (c *cluster) nCommitted(index int) (int, []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd []byte
	for i := 0; i < c.n; i++ {
		if v, ok := c.applied[i][index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd to whichever node is leader and waits until at least
// `expected` nodes have applied it. Retries if leadership changes.
func (c *cluster) one(cmd string, among []int, expected int) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		index := -1
		for _, i := range among {
			if idx, _, ok := c.nodes[i].Start([]byte(cmd)); ok {
				index = idx
				break
			}
		}
		if index != -1 {
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				n, got := c.nCommitted(index)
				if n >= expected && string(got) == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("command %q never committed on %d nodes", cmd, expected)
	return -1
}

// ---------- tests ----------

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.checkOneLeader(all(5))
	term1, _ := c.nodes[leader].State()
	// With no failures, the leader should stay the same.
	time.Sleep(1 * time.Second)
	term2, isLeader := c.nodes[leader].State()
	if !isLeader || term1 != term2 {
		t.Fatalf("leader changed without failures (term %d -> %d)", term1, term2)
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 5)
	leader1 := c.checkOneLeader(all(5))

	// The boss falls asleep: the others must pick a new boss.
	c.net.Disconnect(leader1)
	leader2 := c.checkOneLeader(without(all(5), leader1))
	if leader2 == leader1 {
		t.Fatal("disconnected node is still leader")
	}

	// The old boss wakes up: it must step down, still one leader.
	c.net.Connect(leader1)
	c.checkOneLeader(all(5))

	// Lose 3 of 5: no majority, so nobody can become leader.
	c.net.Disconnect(0)
	c.net.Disconnect(1)
	c.net.Disconnect(2)
	time.Sleep(1500 * time.Millisecond)
	c.checkNoLeader([]int{3, 4})

	// Bring a majority back.
	c.net.Connect(0)
	c.checkOneLeader([]int{0, 3, 4})
	c.net.Connect(1)
	c.net.Connect(2)
	c.checkOneLeader(all(5))
}

// Check-quorum: an isolated leader must step down on its own.
func TestIsolatedLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.checkOneLeader(all(5))
	c.net.Disconnect(leader)
	time.Sleep(ElectionTimeoutMax + 300*time.Millisecond)
	c.checkNoLeader([]int{leader})
	c.checkOneLeader(without(all(5), leader))
	c.net.Connect(leader)
	c.checkOneLeader(all(5))
}

func TestBasicReplication(t *testing.T) {
	c := newCluster(t, 5)
	c.checkOneLeader(all(5))
	for i := 0; i < 20; i++ {
		c.one(fmt.Sprintf("cmd-%d", i), all(5), 5)
	}
	c.checkNoErrors()
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 5)
	c.checkOneLeader(all(5))
	c.one("a", all(5), 5)

	// Two followers go away; 3 of 5 is still a majority.
	leader := c.checkOneLeader(all(5))
	f1, f2 := (leader+1)%5, (leader+2)%5
	c.net.Disconnect(f1)
	c.net.Disconnect(f2)
	c.one("b", all(5), 3)
	c.one("c", all(5), 3)

	// They come back and catch up.
	c.net.Connect(f1)
	c.net.Connect(f2)
	c.one("d", all(5), 5)
	c.checkNoErrors()
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.checkOneLeader(all(5))
	c.one("before", all(5), 5)

	// Leave the leader with only one friend: 2 of 5 is not a majority.
	others := without(all(5), leader)
	for _, i := range others[1:] {
		c.net.Disconnect(i)
	}
	index, _, ok := c.nodes[leader].Start([]byte("should-not-commit"))
	if !ok {
		t.Fatal("leader rejected Start")
	}
	time.Sleep(1 * time.Second)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("entry committed on %d nodes without a majority", n)
	}

	for _, i := range others[1:] {
		c.net.Connect(i)
	}
	c.one("after", all(5), 5)
	c.checkNoErrors()
}

func TestLeaderPartitionDivergentLogs(t *testing.T) {
	c := newCluster(t, 5)
	c.one("start", all(5), 5)
	leader1 := c.checkOneLeader(all(5))

	// Put the old leader in a small partition and give it lots of
	// entries that can never commit.
	minority := []int{leader1, (leader1 + 1) % 5}
	majority := without(all(5), minority...)
	c.net.Partition(minority, majority)
	for i := 0; i < 30; i++ {
		c.nodes[leader1].Start([]byte(fmt.Sprintf("lost-%d", i)))
	}

	// The majority elects a new leader and keeps working.
	for i := 0; i < 30; i++ {
		c.one(fmt.Sprintf("kept-%d", i), majority, 3)
	}

	// Heal: the old leader must throw away its uncommitted entries.
	c.net.Heal()
	c.one("end", all(5), 5)
	c.checkNoErrors()

	c.mu.Lock()
	defer c.mu.Unlock()
	for i := 0; i < 5; i++ {
		for _, cmd := range c.applied[i] {
			if bytes.HasPrefix(cmd, []byte("lost-")) {
				t.Fatalf("node %d applied an entry that never had a majority: %s", i, cmd)
			}
		}
	}
}

func TestCrashRecovery(t *testing.T) {
	c := newCluster(t, 5)
	c.one("x1", all(5), 5)

	// Crash every node, then restart them all from disk.
	for i := 0; i < 5; i++ {
		c.crash(i)
	}
	for i := 0; i < 5; i++ {
		c.restart(i)
	}
	c.checkOneLeader(all(5))
	c.one("x2", all(5), 5)

	// Crash the leader alone; the rest carry on; it comes back and catches up.
	leader := c.checkOneLeader(all(5))
	c.crash(leader)
	c.one("x3", without(all(5), leader), 4)
	c.restart(leader)
	c.one("x4", all(5), 5)
	c.checkNoErrors()
}

func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	c := newCluster(t, 5)
	c.net.SetUnreliable(true)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for round := 0; round < 15; round++ {
		// Randomly crash, restart, partition and heal.
		switch rng.Intn(3) {
		case 0:
			victim := rng.Intn(5)
			c.crash(victim)
			time.Sleep(time.Duration(rng.Intn(300)) * time.Millisecond)
			c.restart(victim)
		case 1:
			p := rng.Perm(5)
			c.net.Partition(p[:2], p[2:])
		case 2:
			c.net.Heal()
		}
		for _, i := range all(5) {
			c.nodes[i].Start([]byte(fmt.Sprintf("chaos-%d-%d", round, rng.Int())))
		}
		time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
		c.checkNoErrors()
	}

	// Calm down and check the cluster recovers and agrees.
	c.net.Heal()
	c.net.SetUnreliable(false)
	c.one("final", all(5), 5)
	c.checkNoErrors()
}
