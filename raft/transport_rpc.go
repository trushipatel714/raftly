package raft

import (
	"net"
	"net/rpc"
	"sync"
	"time"
)

// RPCTimeout is how long we wait for another node before giving up.
const RPCTimeout = 200 * time.Millisecond

// RPCService exposes a Node over Go's net/rpc so other nodes can call it.
type RPCService struct{ node *Node }

func (s *RPCService) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	s.node.HandleRequestVote(args, reply)
	return nil
}

func (s *RPCService) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	s.node.HandleAppendEntries(args, reply)
	return nil
}

// Serve listens for Raft RPCs from other nodes on addr (e.g. ":9001").
func Serve(node *Node, addr string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return ln, ServeListener(node, ln)
}

// ServeListener serves Raft RPCs on an already-open listener.
func ServeListener(node *Node, ln net.Listener) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &RPCService{node: node}); err != nil {
		return err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()
	return nil
}

// RPCTransport sends Raft RPCs over TCP. Connections are opened lazily and
// re-opened after errors, so nodes can start in any order and come back
// after crashes.
type RPCTransport struct {
	addrs   []string
	mu      sync.Mutex
	clients map[int]*rpc.Client
}

func NewRPCTransport(addrs []string) *RPCTransport {
	return &RPCTransport{addrs: addrs, clients: map[int]*rpc.Client{}}
}

func (t *RPCTransport) client(peer int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[peer]; ok {
		return c, nil
	}
	conn, err := net.DialTimeout("tcp", t.addrs[peer], RPCTimeout)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	t.clients[peer] = c
	return c, nil
}

func (t *RPCTransport) drop(peer int, c *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[peer] == c {
		delete(t.clients, peer)
		c.Close()
	}
}

func (t *RPCTransport) call(peer int, method string, args, reply any) bool {
	c, err := t.client(peer)
	if err != nil {
		return false
	}
	call := c.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case res := <-call.Done:
		if res.Error != nil {
			t.drop(peer, c)
			return false
		}
		return true
	case <-time.After(RPCTimeout):
		return false
	}
}

func (t *RPCTransport) RequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	return t.call(peer, "Raft.RequestVote", args, reply)
}

func (t *RPCTransport) AppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return t.call(peer, "Raft.AppendEntries", args, reply)
}
