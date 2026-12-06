package kv

import (
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/trushipatel714/raftly/raft"
)

// ---------- in-memory cluster ----------

type kvCluster struct {
	t        *testing.T
	n        int
	net      *raft.MemNetwork
	servers  []*Server
	storages []*raft.MemStorage
	mu       sync.Mutex
}

func newKVCluster(t *testing.T, n int) *kvCluster {
	c := &kvCluster{t: t, n: n, net: raft.NewMemNetwork(),
		servers: make([]*Server, n), storages: make([]*raft.MemStorage, n)}
	for i := 0; i < n; i++ {
		c.storages[i] = raft.NewMemStorage()
		c.start(i)
	}
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, s := range c.servers {
			s.Stop()
		}
	})
	return c
}

func (c *kvCluster) start(i int) {
	s := NewServer(i, c.n, c.net.Endpoint(i), c.storages[i])
	s.RequestTimeout = 500 * time.Millisecond
	c.mu.Lock()
	c.servers[i] = s
	c.mu.Unlock()
	c.net.Register(i, s.Raft())
}

func (c *kvCluster) crashRestart(i int, downtime time.Duration) {
	c.mu.Lock()
	c.servers[i].Stop()
	c.storages[i] = c.storages[i].Copy()
	c.mu.Unlock()
	time.Sleep(downtime)
	c.start(i)
}

func (c *kvCluster) server(i int) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[i]
}

// testClient retries against every server, like the real HTTP client.
type testClient struct {
	c        *kvCluster
	id       int64
	seq      int64
	leader   int
	canReach []int
}

func (c *kvCluster) client(canReach []int) *testClient {
	return &testClient{c: c, id: rand.Int63(), canReach: canReach}
}

func (tc *testClient) do(op, key, value string) (Result, error) {
	tc.seq++
	cmd := Command{Op: op, Key: key, Value: value, ClientID: tc.id, Seq: tc.seq}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		srv := tc.canReach[tc.leader%len(tc.canReach)]
		res, err := tc.c.server(srv).Do(cmd)
		if err == nil {
			return res, nil
		}
		tc.leader++
		time.Sleep(10 * time.Millisecond)
	}
	return Result{}, fmt.Errorf("client gave up on %s %s", op, key)
}

func all(n int) []int {
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

// ---------- tests ----------

func TestPutGetDelete(t *testing.T) {
	c := newKVCluster(t, 5)
	cl := c.client(all(5))

	if _, err := cl.do(OpPut, "trushi", "Middletown"); err != nil {
		t.Fatal(err)
	}
	r, err := cl.do(OpGet, "trushi", "")
	if err != nil || !r.Found || r.Value != "Middletown" {
		t.Fatalf("get = %+v, %v", r, err)
	}
	cl.do(OpAppend, "trushi", ", PA")
	r, _ = cl.do(OpGet, "trushi", "")
	if r.Value != "Middletown, PA" {
		t.Fatalf("append: got %q", r.Value)
	}
	cl.do(OpDelete, "trushi", "")
	r, _ = cl.do(OpGet, "trushi", "")
	if r.Found {
		t.Fatalf("key still there after delete: %+v", r)
	}
}

func TestDuplicateRequestAppliedOnce(t *testing.T) {
	c := newKVCluster(t, 3)
	cl := c.client(all(3))
	cl.do(OpPut, "k", "")

	// Send the exact same append (same client id + seq) three times,
	// like a client retrying after a lost reply.
	cl.seq++
	cmd := Command{Op: OpAppend, Key: "k", Value: "x", ClientID: cl.id, Seq: cl.seq}
	sent := 0
	for sent < 3 {
		for _, i := range all(3) {
			if _, err := c.server(i).Do(cmd); err == nil {
				sent++
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	r, _ := cl.do(OpGet, "k", "")
	if r.Value != "x" {
		t.Fatalf("expected the append once, got %q", r.Value)
	}
}

// An old leader cut off from the majority must not answer reads,
// because its data might be out of date.
func TestNoStaleReadsFromMinority(t *testing.T) {
	c := newKVCluster(t, 5)
	cl := c.client(all(5))
	cl.do(OpPut, "color", "blue")

	var oldLeader int
	for i := range all(5) {
		if _, ok := c.server(i).Raft().State(); ok {
			oldLeader = i
		}
	}
	minority := []int{oldLeader, (oldLeader + 1) % 5}
	var majority []int
	for _, i := range all(5) {
		if i != minority[0] && i != minority[1] {
			majority = append(majority, i)
		}
	}
	c.net.Partition(minority, majority)

	// The majority side moves on.
	c.client(majority).do(OpPut, "color", "red")

	// The old leader can't commit anything, so its read must fail.
	_, err := c.server(oldLeader).Do(Command{Op: OpGet, Key: "color", ClientID: 1, Seq: 1})
	if err == nil {
		t.Fatal("minority leader answered a read; it could have been stale")
	}

	c.net.Heal()
	r, _ := cl.do(OpGet, "color", "")
	if r.Value != "red" {
		t.Fatalf("after heal: got %q, want red", r.Value)
	}
}

// TestChaosNoLostOrDuplicatedWrites is the big one. Several clients append
// to their own keys while nodes crash, restart and get partitioned, over a
// lossy network. At the end, each key must contain every acknowledged
// append exactly once, in order.
func TestChaosNoLostOrDuplicatedWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	const nClients = 5
	c := newKVCluster(t, 5)
	c.net.SetUnreliable(true)

	var stop int32
	var wg sync.WaitGroup
	acked := make([][]string, nClients)
	for ci := 0; ci < nClients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			cl := c.client(all(5))
			key := fmt.Sprintf("client-%d", ci)
			for j := 0; atomic.LoadInt32(&stop) == 0; j++ {
				v := fmt.Sprintf("[%d.%d]", ci, j)
				if _, err := cl.do(OpAppend, key, v); err != nil {
					t.Errorf("client %d: %v", ci, err)
					return
				}
				acked[ci] = append(acked[ci], v)
			}
		}(ci)
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	end := time.Now().Add(6 * time.Second)
	for time.Now().Before(end) {
		switch rng.Intn(3) {
		case 0:
			c.crashRestart(rng.Intn(5), time.Duration(rng.Intn(300))*time.Millisecond)
		case 1:
			p := rng.Perm(5)
			c.net.Partition(p[:2], p[2:])
		case 2:
			c.net.Heal()
		}
		time.Sleep(time.Duration(200+rng.Intn(500)) * time.Millisecond)
	}
	c.net.Heal()
	c.net.SetUnreliable(false)
	atomic.StoreInt32(&stop, 1)
	wg.Wait()

	checker := c.client(all(5))
	total := 0
	for ci := 0; ci < nClients; ci++ {
		r, err := checker.do(OpGet, fmt.Sprintf("client-%d", ci), "")
		if err != nil {
			t.Fatal(err)
		}
		want := strings.Join(acked[ci], "")
		if r.Value != want {
			t.Fatalf("client %d: value mismatch\n got: %s\nwant: %s", ci, r.Value, want)
		}
		total += len(acked[ci])
	}
	t.Logf("verified %d acknowledged appends under chaos", total)
}

// TestRealNetworkCluster runs 3 nodes over real TCP (net/rpc) and HTTP,
// the same way the real binary does.
func TestRealNetworkCluster(t *testing.T) {
	const n = 3
	raftAddrs := make([]string, n)
	listeners := make([]net.Listener, n)
	for i := range raftAddrs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		raftAddrs[i] = ln.Addr().String()
		listeners[i] = ln // keep it open so no other test can grab the port
	}
	servers := make([]*Server, n)
	https := make([]*httptest.Server, n)
	apiAddrs := make([]string, n)
	handlers := make([]*HTTPHandler, n)
	for i := 0; i < n; i++ {
		handlers[i] = &HTTPHandler{}
		https[i] = httptest.NewServer(handlers[i])
		apiAddrs[i] = https[i].URL
	}
	for i := 0; i < n; i++ {
		servers[i] = NewServer(i, n, raft.NewRPCTransport(raftAddrs), raft.NewMemStorage())
		if err := raft.ServeListener(servers[i].Raft(), listeners[i]); err != nil {
			t.Fatal(err)
		}
		handlers[i].Server = servers[i]
		handlers[i].APIAddrs = apiAddrs
	}
	defer func() {
		for i := 0; i < n; i++ {
			https[i].Close()
			listeners[i].Close()
			servers[i].Stop()
		}
	}()

	cl := NewClient(apiAddrs)
	if err := cl.Put("hello", "world"); err != nil {
		t.Fatal(err)
	}
	v, ok, err := cl.Get("hello")
	if err != nil || !ok || v != "world" {
		t.Fatalf("get = %q %v %v", v, ok, err)
	}

	// Plain HTTP, like curl, against a follower: should redirect to leader.
	resp, err := http.Get(apiAddrs[(leaderOf(servers)+1)%n] + "/kv/hello")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("follower answered with %d, want 421", resp.StatusCode)
	}
}

func leaderOf(servers []*Server) int {
	for i, s := range servers {
		if _, ok := s.Raft().State(); ok {
			return i
		}
	}
	return 0
}
