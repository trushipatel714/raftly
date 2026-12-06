// Package kv is the key-value store that sits on top of Raft.
//
// Every request (even a read) is written into the Raft log first. Once Raft
// says the entry is committed, every node applies it to its own map in the
// same order, so all copies stay identical.
package kv

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/trushipatel714/raftly/raft"
)

// Operation names.
const (
	OpGet    = "get"
	OpPut    = "put"
	OpAppend = "append"
	OpDelete = "delete"
)

var (
	ErrWrongLeader = errors.New("not the leader")
	ErrTimeout     = errors.New("timed out waiting for commit")
	ErrBadOp       = errors.New("unknown operation")
)

// Command is what gets stored in the Raft log.
// ClientID + Seq let the server spot a retried request and not apply it twice.
type Command struct {
	Op       string `json:"op"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID int64  `json:"client_id"`
	Seq      int64  `json:"seq"`
}

// Result is what a client gets back.
type Result struct {
	Value string `json:"value"`
	Found bool   `json:"found"`
}

type applied struct {
	clientID int64
	seq      int64
	result   Result
}

// Server is one key-value node.
type Server struct {
	mu      sync.Mutex
	rf      *raft.Node
	applyCh chan raft.ApplyMsg

	data    map[string]string
	lastSeq map[int64]int64      // highest Seq applied per client
	waiters map[int]chan applied // log index -> waiting request
	lastRes map[int64]Result     // result of each client's last write
	stopped chan struct{}

	RequestTimeout time.Duration
}

// NewServer starts a KV server and its Raft node.
func NewServer(id, peers int, transport raft.Transport, storage raft.Storage) *Server {
	s := &Server{
		applyCh:        make(chan raft.ApplyMsg, 256),
		data:           map[string]string{},
		lastSeq:        map[int64]int64{},
		waiters:        map[int]chan applied{},
		lastRes:        map[int64]Result{},
		stopped:        make(chan struct{}),
		RequestTimeout: 2 * time.Second,
	}
	s.rf = raft.NewNode(id, peers, transport, storage, s.applyCh)
	go s.applyLoop()
	return s
}

// Raft exposes the underlying node (for RPC serving and status).
func (s *Server) Raft() *raft.Node { return s.rf }

// Stop shuts the server down.
func (s *Server) Stop() {
	s.rf.Kill()
	close(s.stopped)
}

// Do runs one command through Raft and waits for the result.
func (s *Server) Do(cmd Command) (Result, error) {
	switch cmd.Op {
	case OpGet, OpPut, OpAppend, OpDelete:
	default:
		return Result{}, ErrBadOp
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return Result{}, err
	}

	s.mu.Lock()
	index, _, isLeader := s.rf.Start(data)
	if !isLeader {
		s.mu.Unlock()
		return Result{}, ErrWrongLeader
	}
	ch := make(chan applied, 1)
	s.waiters[index] = ch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
	}()

	select {
	case a := <-ch:
		// A different command landed at our index: we lost leadership
		// and our entry was replaced. The client should retry.
		if a.clientID != cmd.ClientID || a.seq != cmd.Seq {
			return Result{}, ErrWrongLeader
		}
		return a.result, nil
	case <-time.After(s.RequestTimeout):
		return Result{}, ErrTimeout
	case <-s.stopped:
		return Result{}, ErrWrongLeader
	}
}

// applyLoop applies committed entries to the map, in log order.
func (s *Server) applyLoop() {
	for {
		select {
		case <-s.stopped:
			return
		case msg := <-s.applyCh:
			s.apply(msg)
		}
	}
}

func (s *Server) apply(msg raft.ApplyMsg) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.Command == nil {
		// Leader's no-op entry. Wake anyone waiting on this index so they retry.
		if ch, ok := s.waiters[msg.Index]; ok {
			ch <- applied{clientID: -1}
			delete(s.waiters, msg.Index)
		}
		return
	}
	var cmd Command
	if err := json.Unmarshal(msg.Command, &cmd); err != nil {
		return
	}

	var res Result
	if cmd.Op == OpGet {
		res.Value, res.Found = s.data[cmd.Key]
	} else if cmd.Seq <= s.lastSeq[cmd.ClientID] {
		// Duplicate of a write we already did: don't do it again.
		res = s.lastRes[cmd.ClientID]
	} else {
		switch cmd.Op {
		case OpPut:
			s.data[cmd.Key] = cmd.Value
		case OpAppend:
			s.data[cmd.Key] += cmd.Value
		case OpDelete:
			delete(s.data, cmd.Key)
		}
		res.Value, res.Found = s.data[cmd.Key]
		s.lastSeq[cmd.ClientID] = cmd.Seq
		s.lastRes[cmd.ClientID] = res
	}

	if ch, ok := s.waiters[msg.Index]; ok {
		ch <- applied{clientID: cmd.ClientID, seq: cmd.Seq, result: res}
		delete(s.waiters, msg.Index)
	}
}
