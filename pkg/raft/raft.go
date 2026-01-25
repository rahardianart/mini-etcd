package raft

import (
	"errors"
	"log"
	"math/rand"
	"sync"
	"time"
)

var (
	ErrNotLeader    = errors.New("not the leader")
	ErrShutdown     = errors.New("raft node is shut down")
	ErrTimeout      = errors.New("operation timed out")
)

// ApplyMsg is sent to the state machine when a log entry is committed
type ApplyMsg struct {
	Command      Command
	CommandIndex int64
	CommandTerm  int64
}

// RaftNode implements the Raft consensus algorithm
type RaftNode struct {
	mu sync.RWMutex

	// Node identity
	id    string
	peers []string

	// Persistent state (must survive restarts)
	currentTerm int64
	votedFor    string
	log         *Log

	// Volatile state (all nodes)
	state       NodeState
	commitIndex int64
	lastApplied int64

	// Volatile state (leader only, reinitialized after election)
	nextIndex  map[string]int64
	matchIndex map[string]int64

	// Leader tracking
	leaderID string

	// Channels
	applyCh   chan ApplyMsg
	proposeCh chan *proposeRequest
	stopCh    chan struct{}

	// Timers
	electionTimer  *time.Timer
	heartbeatTimer *time.Timer

	// Configuration
	electionTimeout   time.Duration
	heartbeatInterval time.Duration

	// Transport
	transport Transport

	// Persistence
	persister Persister

	// State
	running bool
}

// proposeRequest represents a client proposal
type proposeRequest struct {
	cmd    Command
	result chan error
}

// NewRaftNode creates a new Raft node
func NewRaftNode(config *Config, transport Transport, persister Persister) (*RaftNode, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	node := &RaftNode{
		id:                config.ID,
		peers:             config.Peers,
		currentTerm:       0,
		votedFor:          "",
		log:               NewLog(),
		state:             Follower,
		commitIndex:       0,
		lastApplied:       0,
		nextIndex:         make(map[string]int64),
		matchIndex:        make(map[string]int64),
		leaderID:          "",
		applyCh:           make(chan ApplyMsg, 100),
		proposeCh:         make(chan *proposeRequest, 100),
		stopCh:            make(chan struct{}),
		electionTimeout:   config.ElectionTimeout,
		heartbeatInterval: config.HeartbeatInterval,
		transport:         transport,
		persister:         persister,
		running:           false,
	}

	// Load persistent state if available
	if persister != nil {
		if err := node.loadState(); err != nil {
			log.Printf("[%s] Warning: failed to load state: %v", node.id, err)
		}
	}

	return node, nil
}

// Start starts the Raft node
func (n *RaftNode) Start() error {
	n.mu.Lock()
	if n.running {
		n.mu.Unlock()
		return nil
	}
	n.running = true
	n.mu.Unlock()

	// Start transport
	if err := n.transport.Start(); err != nil {
		return err
	}

	// Start main loop
	go n.run()

	log.Printf("[%s] Raft node started", n.id)
	return nil
}

// Stop stops the Raft node
func (n *RaftNode) Stop() error {
	n.mu.Lock()
	if !n.running {
		n.mu.Unlock()
		return nil
	}
	n.running = false
	n.mu.Unlock()

	close(n.stopCh)

	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	if n.heartbeatTimer != nil {
		n.heartbeatTimer.Stop()
	}

	if err := n.transport.Stop(); err != nil {
		return err
	}

	log.Printf("[%s] Raft node stopped", n.id)
	return nil
}

// ApplyCh returns the channel for committed entries
func (n *RaftNode) ApplyCh() <-chan ApplyMsg {
	return n.applyCh
}

// Propose proposes a command to be replicated
func (n *RaftNode) Propose(cmd Command) error {
	n.mu.RLock()
	if !n.running {
		n.mu.RUnlock()
		return ErrShutdown
	}
	if n.state != Leader {
		n.mu.RUnlock()
		return ErrNotLeader
	}
	n.mu.RUnlock()

	req := &proposeRequest{
		cmd:    cmd,
		result: make(chan error, 1),
	}

	select {
	case n.proposeCh <- req:
	case <-n.stopCh:
		return ErrShutdown
	}

	select {
	case err := <-req.result:
		return err
	case <-time.After(5 * time.Second):
		return ErrTimeout
	case <-n.stopCh:
		return ErrShutdown
	}
}

// IsLeader returns true if this node is the leader
func (n *RaftNode) IsLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == Leader
}

// LeaderID returns the current leader's ID (empty if unknown)
func (n *RaftNode) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

// State returns the current node state
func (n *RaftNode) State() NodeState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// Term returns the current term
func (n *RaftNode) Term() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm
}

// run is the main loop
func (n *RaftNode) run() {
	n.resetElectionTimer()

	for {
		select {
		case <-n.stopCh:
			return
		default:
		}

		n.mu.RLock()
		state := n.state
		n.mu.RUnlock()

		switch state {
		case Follower:
			n.runFollower()
		case Candidate:
			n.runCandidate()
		case Leader:
			n.runLeader()
		}
	}
}

// runFollower runs the follower state machine
func (n *RaftNode) runFollower() {
	log.Printf("[%s] Running as Follower (term=%d)", n.id, n.currentTerm)

	for n.getState() == Follower {
		select {
		case <-n.stopCh:
			return

		case <-n.electionTimer.C:
			log.Printf("[%s] Election timeout, becoming candidate", n.id)
			n.becomeCandidate()
			return

		case rpc := <-n.transport.RequestVoteCh():
			n.handleRequestVote(rpc)

		case rpc := <-n.transport.AppendEntriesCh():
			n.handleAppendEntries(rpc)
		}
	}
}

// runCandidate runs the candidate state machine
func (n *RaftNode) runCandidate() {
	log.Printf("[%s] Running as Candidate (term=%d)", n.id, n.currentTerm)

	// Start election
	n.mu.Lock()
	n.currentTerm++
	n.votedFor = n.id
	currentTerm := n.currentTerm
	lastLogIndex, lastLogTerm := n.log.LastInfo()
	n.mu.Unlock()

	n.persistState()
	n.resetElectionTimer()

	// Vote for self
	votes := 1
	voteCh := make(chan bool, len(n.peers))

	// Request votes from all peers
	for _, peer := range n.peers {
		go func(peer string) {
			req := &RequestVoteRequest{
				Term:         currentTerm,
				CandidateID:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			resp, err := n.transport.RequestVote(peer, req)
			if err != nil {
				log.Printf("[%s] RequestVote to %s failed: %v", n.id, peer, err)
				voteCh <- false
				return
			}

			n.mu.Lock()
			if resp.Term > n.currentTerm {
				n.currentTerm = resp.Term
				n.state = Follower
				n.votedFor = ""
				n.leaderID = ""
				n.mu.Unlock()
				n.persistState()
				voteCh <- false
				return
			}
			n.mu.Unlock()

			voteCh <- resp.VoteGranted
		}(peer)
	}

	// Count votes
	needed := (len(n.peers)+1)/2 + 1 // Majority including self

	for n.getState() == Candidate {
		select {
		case <-n.stopCh:
			return

		case <-n.electionTimer.C:
			log.Printf("[%s] Election timeout during election, restarting", n.id)
			return // Will restart election

		case granted := <-voteCh:
			if granted {
				votes++
				log.Printf("[%s] Received vote, total=%d, needed=%d", n.id, votes, needed)
				if votes >= needed {
					n.becomeLeader()
					return
				}
			}

		case rpc := <-n.transport.RequestVoteCh():
			n.handleRequestVote(rpc)

		case rpc := <-n.transport.AppendEntriesCh():
			n.handleAppendEntries(rpc)
			if n.getState() == Follower {
				return
			}
		}
	}
}

// runLeader runs the leader state machine
func (n *RaftNode) runLeader() {
	log.Printf("[%s] Running as Leader (term=%d)", n.id, n.currentTerm)

	// Initialize leader state
	n.mu.Lock()
	lastIndex := n.log.LastIndex()
	for _, peer := range n.peers {
		n.nextIndex[peer] = lastIndex + 1
		n.matchIndex[peer] = 0
	}
	n.mu.Unlock()

	// Start heartbeat timer
	n.heartbeatTimer = time.NewTimer(0) // Send immediately

	// Track pending proposals
	pendingProposals := make(map[int64]*proposeRequest)

	for n.getState() == Leader {
		select {
		case <-n.stopCh:
			return

		case <-n.heartbeatTimer.C:
			n.broadcastAppendEntries()
			n.heartbeatTimer.Reset(n.heartbeatInterval)

		case req := <-n.proposeCh:
			n.mu.Lock()
			entry := LogEntry{
				Term:    n.currentTerm,
				Index:   n.log.LastIndex() + 1,
				Command: req.cmd,
			}
			n.log.Append(entry)
			pendingProposals[entry.Index] = req
			n.mu.Unlock()
			n.persistState()
			n.broadcastAppendEntries()

		case rpc := <-n.transport.RequestVoteCh():
			n.handleRequestVote(rpc)

		case rpc := <-n.transport.AppendEntriesCh():
			n.handleAppendEntries(rpc)
			if n.getState() == Follower {
				// Notify pending proposals of failure
				for _, req := range pendingProposals {
					req.result <- ErrNotLeader
				}
				return
			}
		}

		// Check if we can advance commit index
		n.advanceCommitIndex(pendingProposals)
	}
}

// advanceCommitIndex advances the commit index if possible
func (n *RaftNode) advanceCommitIndex(pendingProposals map[int64]*proposeRequest) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Find the highest index replicated on a majority
	for idx := n.log.LastIndex(); idx > n.commitIndex; idx-- {
		entry := n.log.Get(idx)
		if entry == nil || entry.Term != n.currentTerm {
			continue
		}

		// Count replicas (including self)
		replicas := 1
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				replicas++
			}
		}

		// Check majority
		if replicas > (len(n.peers)+1)/2 {
			oldCommitIndex := n.commitIndex
			n.commitIndex = idx

			// Apply newly committed entries
			for i := oldCommitIndex + 1; i <= n.commitIndex; i++ {
				e := n.log.Get(i)
				if e != nil {
					n.applyCh <- ApplyMsg{
						Command:      e.Command,
						CommandIndex: e.Index,
						CommandTerm:  e.Term,
					}

					// Notify pending proposal
					if req, ok := pendingProposals[i]; ok {
						req.result <- nil
						delete(pendingProposals, i)
					}
				}
			}
			break
		}
	}
}

// becomeCandidate transitions to candidate state
func (n *RaftNode) becomeCandidate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state = Candidate
	n.leaderID = ""
}

// becomeLeader transitions to leader state
func (n *RaftNode) becomeLeader() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state = Leader
	n.leaderID = n.id
	log.Printf("[%s] Became leader for term %d", n.id, n.currentTerm)
}

// becomeFollower transitions to follower state
func (n *RaftNode) becomeFollower(term int64, leaderID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = leaderID
}

// getState returns the current state
func (n *RaftNode) getState() NodeState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// handleRequestVote handles RequestVote RPC
func (n *RaftNode) handleRequestVote(rpc *RequestVoteRPC) {
	req := rpc.Request
	resp := &RequestVoteResponse{VoteGranted: false}

	n.mu.Lock()
	defer n.mu.Unlock()

	resp.Term = n.currentTerm

	// Reply false if term < currentTerm
	if req.Term < n.currentTerm {
		rpc.Respond(resp)
		return
	}

	// If RPC term > currentTerm, update term and convert to follower
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.state = Follower
		n.votedFor = ""
		n.leaderID = ""
		resp.Term = n.currentTerm
	}

	// Check if we can vote for this candidate
	lastLogIndex, lastLogTerm := n.log.LastInfo()
	logOK := req.LastLogTerm > lastLogTerm ||
		(req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

	if (n.votedFor == "" || n.votedFor == req.CandidateID) && logOK {
		n.votedFor = req.CandidateID
		resp.VoteGranted = true
		n.resetElectionTimerLocked()
		log.Printf("[%s] Granted vote to %s for term %d", n.id, req.CandidateID, req.Term)
	}

	n.persistStateLocked()
	rpc.Respond(resp)
}

// handleAppendEntries handles AppendEntries RPC
func (n *RaftNode) handleAppendEntries(rpc *AppendEntriesRPC) {
	req := rpc.Request
	resp := &AppendEntriesResponse{Success: false}

	n.mu.Lock()
	defer n.mu.Unlock()

	resp.Term = n.currentTerm

	// Reply false if term < currentTerm
	if req.Term < n.currentTerm {
		rpc.Respond(resp)
		return
	}

	// Valid leader, reset election timer
	n.resetElectionTimerLocked()

	// Update term if needed
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = ""
	}
	n.state = Follower
	n.leaderID = req.LeaderID
	resp.Term = n.currentTerm

	// Check log consistency
	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex > n.log.LastIndex() {
			// Log too short
			resp.ConflictIndex = n.log.LastIndex() + 1
			resp.ConflictTerm = 0
			rpc.Respond(resp)
			return
		}

		prevEntry := n.log.Get(req.PrevLogIndex)
		if prevEntry == nil || prevEntry.Term != req.PrevLogTerm {
			// Term mismatch
			if prevEntry != nil {
				resp.ConflictTerm = prevEntry.Term
				// Find first index of conflicting term
				for i := req.PrevLogIndex; i >= 1; i-- {
					e := n.log.Get(i)
					if e == nil || e.Term != resp.ConflictTerm {
						resp.ConflictIndex = i + 1
						break
					}
					resp.ConflictIndex = i
				}
			} else {
				resp.ConflictIndex = req.PrevLogIndex
			}
			rpc.Respond(resp)
			return
		}
	}

	// Append new entries
	for i, entry := range req.Entries {
		idx := req.PrevLogIndex + int64(i) + 1
		existing := n.log.Get(idx)

		if existing != nil {
			if existing.Term != entry.Term {
				// Conflict: delete this and all following
				n.log.TruncateFrom(idx)
				n.log.Append(req.Entries[i:]...)
				break
			}
		} else {
			n.log.Append(req.Entries[i:]...)
			break
		}
	}

	// Update commit index
	if req.LeaderCommit > n.commitIndex {
		oldCommitIndex := n.commitIndex
		n.commitIndex = min(req.LeaderCommit, n.log.LastIndex())

		// Apply newly committed entries
		for i := oldCommitIndex + 1; i <= n.commitIndex; i++ {
			entry := n.log.Get(i)
			if entry != nil {
				n.applyCh <- ApplyMsg{
					Command:      entry.Command,
					CommandIndex: entry.Index,
					CommandTerm:  entry.Term,
				}
			}
		}
	}

	resp.Success = true
	n.persistStateLocked()
	rpc.Respond(resp)
}

// broadcastAppendEntries sends AppendEntries to all peers
func (n *RaftNode) broadcastAppendEntries() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}

	currentTerm := n.currentTerm
	leaderID := n.id
	commitIndex := n.commitIndex
	n.mu.RUnlock()

	for _, peer := range n.peers {
		go func(peer string) {
			n.mu.RLock()
			nextIdx := n.nextIndex[peer]
			prevLogIndex := nextIdx - 1
			var prevLogTerm int64
			if prevLogIndex > 0 {
				if entry := n.log.Get(prevLogIndex); entry != nil {
					prevLogTerm = entry.Term
				}
			}

			// Get entries to send
			entries := n.log.Slice(nextIdx)
			n.mu.RUnlock()

			req := &AppendEntriesRequest{
				Term:         currentTerm,
				LeaderID:     leaderID,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIndex,
			}

			resp, err := n.transport.AppendEntries(peer, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Check if still leader and term hasn't changed
			if n.state != Leader || n.currentTerm != currentTerm {
				return
			}

			if resp.Term > n.currentTerm {
				n.currentTerm = resp.Term
				n.state = Follower
				n.votedFor = ""
				n.leaderID = ""
				n.persistStateLocked()
				return
			}

			if resp.Success {
				// Update nextIndex and matchIndex
				if len(entries) > 0 {
					n.nextIndex[peer] = entries[len(entries)-1].Index + 1
					n.matchIndex[peer] = entries[len(entries)-1].Index
				}
			} else {
				// Decrement nextIndex and retry
				if resp.ConflictTerm > 0 {
					// Find last entry with ConflictTerm
					found := false
					for i := n.log.LastIndex(); i >= 1; i-- {
						if entry := n.log.Get(i); entry != nil && entry.Term == resp.ConflictTerm {
							n.nextIndex[peer] = i + 1
							found = true
							break
						}
					}
					if !found {
						n.nextIndex[peer] = resp.ConflictIndex
					}
				} else {
					n.nextIndex[peer] = resp.ConflictIndex
				}
				if n.nextIndex[peer] < 1 {
					n.nextIndex[peer] = 1
				}
			}
		}(peer)
	}
}

// resetElectionTimer resets the election timer with a random timeout
func (n *RaftNode) resetElectionTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resetElectionTimerLocked()
}

// resetElectionTimerLocked resets the election timer (must hold lock)
func (n *RaftNode) resetElectionTimerLocked() {
	timeout := n.electionTimeout + time.Duration(rand.Int63n(int64(n.electionTimeout)))
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		n.electionTimer.Reset(timeout)
	}
}

// persistState persists the current state
func (n *RaftNode) persistState() {
	n.mu.RLock()
	defer n.mu.RUnlock()
	n.persistStateLocked()
}

// persistStateLocked persists state (must hold lock)
func (n *RaftNode) persistStateLocked() {
	if n.persister == nil {
		return
	}

	state := &PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log.Entries(),
	}

	if err := n.persister.Save(state); err != nil {
		log.Printf("[%s] Failed to persist state: %v", n.id, err)
	}
}

// loadState loads persisted state
func (n *RaftNode) loadState() error {
	if n.persister == nil {
		return nil
	}

	state, err := n.persister.Load()
	if err != nil {
		return err
	}

	if state != nil {
		n.currentTerm = state.CurrentTerm
		n.votedFor = state.VotedFor
		n.log.SetEntries(state.Log)
	}

	return nil
}

// min returns the minimum of two int64 values
func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
