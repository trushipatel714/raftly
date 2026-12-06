// Package raft implements the Raft consensus algorithm
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm").
//
// Kid version: a group of friends keep the same notebook. They vote for a
// boss (leader election), the boss tells everyone what to write
// (log replication), and everyone keeps their notebook in a drawer so a nap
// doesn't make them forget (persistence / crash recovery).
package raft

import (
	"bytes"
	"encoding/gob"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Timing settings. Election timeouts are random so that two nodes rarely
// start an election at exactly the same moment.
const (
	HeartbeatInterval  = 50 * time.Millisecond
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 600 * time.Millisecond
)

// Debug turns on verbose logging.
var Debug = false

// State is the role a node is currently playing.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	default:
		return "leader"
	}
}

// LogEntry is one line in the notebook. A nil Command is a no-op entry that a
// new leader writes so it can commit older entries quickly.
type LogEntry struct {
	Term    int
	Command []byte
}

// ApplyMsg is sent to the state machine (the key-value store) once an entry
// is committed, meaning a majority of nodes have stored it.
type ApplyMsg struct {
	Index   int
	Term    int
	Command []byte
}

// Transport sends RPCs to other nodes. It returns false if the message was
// lost, timed out, or the other node is down.
type Transport interface {
	RequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool
	AppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	// Used to back up nextIndex quickly instead of one entry at a time.
	ConflictTerm  int
	ConflictIndex int
}

// Status is a snapshot of a node's state, for dashboards and debugging.
type Status struct {
	ID          int    `json:"id"`
	State       string `json:"state"`
	Term        int    `json:"term"`
	LeaderID    int    `json:"leader_id"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLength   int    `json:"log_length"`
}

// Node is one Raft server.
type Node struct {
	mu        sync.Mutex
	id        int
	n         int // cluster size
	transport Transport
	storage   Storage
	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	dead      int32

	// Persistent state (saved to disk before answering any RPC).
	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is a dummy entry so real entries start at index 1

	// Volatile state.
	state           State
	leaderID        int
	commitIndex     int
	lastApplied     int
	lastHeard       time.Time
	electionTimeout time.Duration

	// Leader-only state.
	nextIndex  []int
	matchIndex []int
	lastAck    []time.Time // when each follower last answered us (for check-quorum)
}

// NewNode creates a node and starts its background goroutines.
// peers is the number of nodes in the cluster; ids run from 0 to peers-1.
func NewNode(id, peers int, transport Transport, storage Storage, applyCh chan ApplyMsg) *Node {
	rn := &Node{
		id:        id,
		n:         peers,
		transport: transport,
		storage:   storage,
		applyCh:   applyCh,
		votedFor:  -1,
		leaderID:  -1,
		log:       []LogEntry{{Term: 0}},
		state:     Follower,
	}
	rn.applyCond = sync.NewCond(&rn.mu)
	rn.restore()
	rn.resetElectionTimer()

	go rn.ticker()
	go rn.applier()
	return rn
}

func (rn *Node) logf(format string, args ...any) {
	if Debug {
		log.Printf("[node %d] "+format, append([]any{rn.id}, args...)...)
	}
}

// ---------- public API ----------

// Start proposes a command. It returns immediately; the command is only
// guaranteed to happen once it shows up on applyCh. isLeader is false if
// this node is not the leader, in which case the client should try elsewhere.
func (rn *Node) Start(command []byte) (index, term int, isLeader bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.state != Leader || rn.killed() {
		return -1, rn.currentTerm, false
	}
	rn.log = append(rn.log, LogEntry{Term: rn.currentTerm, Command: command})
	rn.persist()
	index = rn.lastIndex()
	rn.matchIndex[rn.id] = index
	rn.advanceCommitLocked()
	rn.broadcastLocked()
	return index, rn.currentTerm, true
}

// State reports the current term and whether this node thinks it is leader.
func (rn *Node) State() (term int, isLeader bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.currentTerm, rn.state == Leader
}

// LeaderID returns the node this node believes is leader, or -1.
func (rn *Node) LeaderID() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.leaderID
}

func (rn *Node) Status() Status {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return Status{
		ID:          rn.id,
		State:       rn.state.String(),
		Term:        rn.currentTerm,
		LeaderID:    rn.leaderID,
		CommitIndex: rn.commitIndex,
		LastApplied: rn.lastApplied,
		LogLength:   rn.lastIndex(),
	}
}

// Kill stops the node. Used for shutdown and to simulate crashes in tests.
func (rn *Node) Kill() {
	atomic.StoreInt32(&rn.dead, 1)
	rn.mu.Lock()
	rn.applyCond.Broadcast()
	rn.mu.Unlock()
}

func (rn *Node) killed() bool { return atomic.LoadInt32(&rn.dead) == 1 }

// ---------- helpers ----------

func (rn *Node) lastIndex() int { return len(rn.log) - 1 }
func (rn *Node) lastTerm() int  { return rn.log[len(rn.log)-1].Term }

func (rn *Node) resetElectionTimer() {
	rn.lastHeard = time.Now()
	spread := int64(ElectionTimeoutMax - ElectionTimeoutMin)
	rn.electionTimeout = ElectionTimeoutMin + time.Duration(rand.Int63n(spread))
}

func (rn *Node) becomeFollowerLocked(term int) {
	if term > rn.currentTerm {
		rn.currentTerm = term
		rn.votedFor = -1
		rn.leaderID = -1
	}
	if rn.state != Follower {
		rn.logf("-> follower (term %d)", rn.currentTerm)
	}
	rn.state = Follower
	rn.persist()
}

// ---------- persistence ----------

type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

func (rn *Node) persist() {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistentState{rn.currentTerm, rn.votedFor, rn.log}); err != nil {
		log.Fatalf("raft: encode state: %v", err)
	}
	if err := rn.storage.Save(buf.Bytes()); err != nil {
		log.Fatalf("raft: save state: %v", err)
	}
}

func (rn *Node) restore() {
	data, err := rn.storage.Load()
	if err != nil {
		log.Fatalf("raft: load state: %v", err)
	}
	if len(data) == 0 {
		return
	}
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		log.Fatalf("raft: decode state: %v", err)
	}
	rn.currentTerm, rn.votedFor, rn.log = ps.CurrentTerm, ps.VotedFor, ps.Log
	rn.logf("restored term=%d log=%d entries", rn.currentTerm, rn.lastIndex())
}

// ---------- leader election ----------

// ticker starts an election if we haven't heard from a leader in a while,
// and sends heartbeats while we are leader.
func (rn *Node) ticker() {
	lastBeat := time.Now()
	for !rn.killed() {
		time.Sleep(10 * time.Millisecond)
		rn.mu.Lock()
		if rn.state == Leader {
			if !rn.hasQuorumLocked() {
				// Check-quorum: a leader that can't reach a majority steps
				// down instead of pretending to be in charge.
				rn.logf("lost contact with majority, stepping down")
				rn.becomeFollowerLocked(rn.currentTerm)
				rn.leaderID = -1
				rn.resetElectionTimer()
			} else if time.Since(lastBeat) >= HeartbeatInterval {
				rn.broadcastLocked()
				lastBeat = time.Now()
			}
		} else if time.Since(rn.lastHeard) >= rn.electionTimeout {
			rn.startElectionLocked()
		}
		rn.mu.Unlock()
	}
}

func (rn *Node) startElectionLocked() {
	rn.state = Candidate
	rn.currentTerm++
	rn.votedFor = rn.id
	rn.leaderID = -1
	rn.persist()
	rn.resetElectionTimer()
	rn.logf("starting election for term %d", rn.currentTerm)

	args := RequestVoteArgs{
		Term:         rn.currentTerm,
		CandidateID:  rn.id,
		LastLogIndex: rn.lastIndex(),
		LastLogTerm:  rn.lastTerm(),
	}
	votes := 1
	if votes > rn.n/2 { // single-node cluster
		rn.becomeLeaderLocked()
		return
	}
	for peer := 0; peer < rn.n; peer++ {
		if peer == rn.id {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rn.transport.RequestVote(peer, &args, &reply) {
				return
			}
			rn.mu.Lock()
			defer rn.mu.Unlock()
			if reply.Term > rn.currentTerm {
				rn.becomeFollowerLocked(reply.Term)
				return
			}
			if rn.state != Candidate || rn.currentTerm != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > rn.n/2 {
				rn.becomeLeaderLocked()
			}
		}(peer)
	}
}

func (rn *Node) becomeLeaderLocked() {
	rn.logf("became LEADER for term %d", rn.currentTerm)
	rn.state = Leader
	rn.leaderID = rn.id
	rn.nextIndex = make([]int, rn.n)
	rn.matchIndex = make([]int, rn.n)
	rn.lastAck = make([]time.Time, rn.n)
	now := time.Now()
	for i := range rn.nextIndex {
		rn.nextIndex[i] = rn.lastIndex() + 1
		rn.lastAck[i] = now // grace period right after winning
	}
	// A new leader may only count replicas for entries from its own term,
	// so it writes a no-op entry. That lets older entries commit right away.
	rn.log = append(rn.log, LogEntry{Term: rn.currentTerm, Command: nil})
	rn.persist()
	rn.matchIndex[rn.id] = rn.lastIndex()
	rn.advanceCommitLocked()
	rn.broadcastLocked()
}

// HandleRequestVote is the receiver side of the RequestVote RPC.
func (rn *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if args.Term > rn.currentTerm {
		rn.becomeFollowerLocked(args.Term)
	}
	reply.Term = rn.currentTerm
	reply.VoteGranted = false
	if args.Term < rn.currentTerm {
		return
	}
	// Only vote for candidates whose log is at least as up to date as ours.
	// This is what guarantees a new leader already has every committed entry.
	upToDate := args.LastLogTerm > rn.lastTerm() ||
		(args.LastLogTerm == rn.lastTerm() && args.LastLogIndex >= rn.lastIndex())
	if (rn.votedFor == -1 || rn.votedFor == args.CandidateID) && upToDate {
		rn.votedFor = args.CandidateID
		rn.persist()
		rn.resetElectionTimer()
		reply.VoteGranted = true
	}
}

// ---------- log replication ----------

func (rn *Node) broadcastLocked() {
	for peer := 0; peer < rn.n; peer++ {
		if peer != rn.id {
			go rn.replicateTo(peer)
		}
	}
}

func (rn *Node) replicateTo(peer int) {
	rn.mu.Lock()
	if rn.state != Leader || rn.killed() {
		rn.mu.Unlock()
		return
	}
	next := rn.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	if next > rn.lastIndex()+1 {
		next = rn.lastIndex() + 1
	}
	entries := make([]LogEntry, len(rn.log[next:]))
	copy(entries, rn.log[next:])
	args := AppendEntriesArgs{
		Term:         rn.currentTerm,
		LeaderID:     rn.id,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rn.log[next-1].Term,
		Entries:      entries,
		LeaderCommit: rn.commitIndex,
	}
	rn.mu.Unlock()

	var reply AppendEntriesReply
	if !rn.transport.AppendEntries(peer, &args, &reply) {
		return
	}

	rn.mu.Lock()
	defer rn.mu.Unlock()
	if reply.Term > rn.currentTerm {
		rn.becomeFollowerLocked(reply.Term)
		return
	}
	if rn.state != Leader || rn.currentTerm != args.Term {
		return // stale reply
	}
	rn.lastAck[peer] = time.Now()
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rn.matchIndex[peer] {
			rn.matchIndex[peer] = match
		}
		if match+1 > rn.nextIndex[peer] {
			rn.nextIndex[peer] = match + 1
		}
		rn.advanceCommitLocked()
		return
	}
	// The follower's log didn't match. Jump back using its hint.
	if reply.ConflictTerm == -1 {
		rn.nextIndex[peer] = reply.ConflictIndex
	} else {
		last := -1
		for i := rn.lastIndex(); i > 0; i-- {
			if rn.log[i].Term == reply.ConflictTerm {
				last = i
				break
			}
		}
		if last >= 0 {
			rn.nextIndex[peer] = last + 1
		} else {
			rn.nextIndex[peer] = reply.ConflictIndex
		}
	}
	if rn.nextIndex[peer] < 1 {
		rn.nextIndex[peer] = 1
	}
	go rn.replicateTo(peer) // retry straight away
}

// hasQuorumLocked reports whether a majority (counting ourselves) has
// answered us within the maximum election timeout.
func (rn *Node) hasQuorumLocked() bool {
	count := 1
	for p := 0; p < rn.n; p++ {
		if p != rn.id && time.Since(rn.lastAck[p]) < ElectionTimeoutMax {
			count++
		}
	}
	return count > rn.n/2
}

// advanceCommitLocked marks an entry committed once a majority has stored it.
func (rn *Node) advanceCommitLocked() {
	for idx := rn.lastIndex(); idx > rn.commitIndex; idx-- {
		if rn.log[idx].Term != rn.currentTerm {
			break // Raft rule: only count replicas for current-term entries
		}
		count := 0
		for p := 0; p < rn.n; p++ {
			if rn.matchIndex[p] >= idx {
				count++
			}
		}
		if count > rn.n/2 {
			rn.commitIndex = idx
			rn.applyCond.Broadcast()
			return
		}
	}
}

// HandleAppendEntries is the receiver side of the AppendEntries RPC
// (also used as the heartbeat).
func (rn *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0
	if args.Term < rn.currentTerm {
		reply.Term = rn.currentTerm
		return
	}
	if args.Term > rn.currentTerm || rn.state != Follower {
		rn.becomeFollowerLocked(args.Term)
	}
	reply.Term = rn.currentTerm
	rn.leaderID = args.LeaderID
	rn.resetElectionTimer()

	// Do we have the entry just before the new ones?
	if args.PrevLogIndex > rn.lastIndex() {
		reply.ConflictIndex = rn.lastIndex() + 1
		return
	}
	if rn.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = rn.log[args.PrevLogIndex].Term
		i := args.PrevLogIndex
		for i > 1 && rn.log[i-1].Term == reply.ConflictTerm {
			i--
		}
		reply.ConflictIndex = i
		return
	}

	// Append new entries, deleting any conflicting ones we have.
	changed := false
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rn.lastIndex() {
			if rn.log[idx].Term == e.Term {
				continue
			}
			rn.log = rn.log[:idx]
		}
		rn.log = append(rn.log, args.Entries[i:]...)
		changed = true
		break
	}
	if changed {
		rn.persist()
	}

	if args.LeaderCommit > rn.commitIndex {
		last := args.PrevLogIndex + len(args.Entries)
		rn.commitIndex = min(args.LeaderCommit, last)
		rn.applyCond.Broadcast()
	}
	reply.Success = true
}

// ---------- applying committed entries ----------

func (rn *Node) applier() {
	for {
		rn.mu.Lock()
		for rn.lastApplied >= rn.commitIndex && !rn.killed() {
			rn.applyCond.Wait()
		}
		if rn.killed() {
			rn.mu.Unlock()
			return
		}
		start := rn.lastApplied + 1
		end := rn.commitIndex
		msgs := make([]ApplyMsg, 0, end-start+1)
		for i := start; i <= end; i++ {
			msgs = append(msgs, ApplyMsg{Index: i, Term: rn.log[i].Term, Command: rn.log[i].Command})
		}
		rn.lastApplied = end
		rn.mu.Unlock()

		for _, m := range msgs {
			if rn.killed() {
				return
			}
			rn.applyCh <- m
		}
	}
}
