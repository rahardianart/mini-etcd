package raft

import (
	"testing"
	"time"
)

// mockTransport is a simple mock for testing
type mockTransport struct {
	requestVoteCh   chan *RequestVoteRPC
	appendEntriesCh chan *AppendEntriesRPC
	running         bool
}

func newMockTransport() *mockTransport {
	return &mockTransport{
		requestVoteCh:   make(chan *RequestVoteRPC, 100),
		appendEntriesCh: make(chan *AppendEntriesRPC, 100),
	}
}

func (t *mockTransport) Start() error {
	t.running = true
	return nil
}

func (t *mockTransport) Stop() error {
	t.running = false
	return nil
}

func (t *mockTransport) RequestVote(peer string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	return &RequestVoteResponse{Term: req.Term, VoteGranted: false}, nil
}

func (t *mockTransport) AppendEntries(peer string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	return &AppendEntriesResponse{Term: req.Term, Success: true}, nil
}

func (t *mockTransport) RequestVoteCh() <-chan *RequestVoteRPC {
	return t.requestVoteCh
}

func (t *mockTransport) AppendEntriesCh() <-chan *AppendEntriesRPC {
	return t.appendEntriesCh
}

func TestNewRaftNode(t *testing.T) {
	config := DefaultConfig("node1", ":8080", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if node.State() != Follower {
		t.Errorf("expected initial state Follower, got %s", node.State())
	}
	if node.Term() != 0 {
		t.Errorf("expected initial term 0, got %d", node.Term())
	}
	if node.IsLeader() {
		t.Error("new node should not be leader")
	}
	if node.LeaderID() != "" {
		t.Errorf("expected empty leader ID, got '%s'", node.LeaderID())
	}
}

func TestNewRaftNodeInvalidConfig(t *testing.T) {
	config := &Config{
		ID:                "",
		ListenAddr:        ":8080",
		ElectionTimeout:   150 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
	}
	transport := newMockTransport()

	_, err := NewRaftNode(config, transport, nil)
	if err == nil {
		t.Error("expected error for invalid config")
	}
}

func TestRaftNodeStartStop(t *testing.T) {
	config := DefaultConfig("node1", ":18080", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	// Start
	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Double start should be no-op
	if err := node.Start(); err != nil {
		t.Fatalf("Double Start() error: %v", err)
	}

	// Give it time to start
	time.Sleep(50 * time.Millisecond)

	// Stop
	if err := node.Stop(); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}

	// Double stop should be no-op
	if err := node.Stop(); err != nil {
		t.Fatalf("Double Stop() error: %v", err)
	}
}

func TestRaftNodeProposeNotLeader(t *testing.T) {
	config := DefaultConfig("node1", ":18081", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	// Node starts as follower, propose should fail
	time.Sleep(10 * time.Millisecond)

	cmd := Command{Type: CmdPut, Key: "key", Value: []byte("value")}
	err = node.Propose(cmd)
	if err != ErrNotLeader {
		t.Errorf("expected ErrNotLeader, got %v", err)
	}
}

func TestRaftNodeProposeShutdown(t *testing.T) {
	config := DefaultConfig("node1", ":18082", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	// Don't start the node - it's not running
	cmd := Command{Type: CmdPut, Key: "key", Value: []byte("value")}
	err = node.Propose(cmd)
	if err != ErrShutdown {
		t.Errorf("expected ErrShutdown, got %v", err)
	}
}

func TestHandleRequestVote(t *testing.T) {
	config := DefaultConfig("node1", ":18083", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	time.Sleep(10 * time.Millisecond)

	// Send a RequestVote RPC
	respCh := make(chan *RequestVoteResponse, 1)
	rpc := &RequestVoteRPC{
		Request: &RequestVoteRequest{
			Term:         1,
			CandidateID:  "node2",
			LastLogIndex: 0,
			LastLogTerm:  0,
		},
		ResponseCh: respCh,
	}

	transport.requestVoteCh <- rpc

	select {
	case resp := <-respCh:
		if !resp.VoteGranted {
			t.Error("expected vote to be granted")
		}
		if resp.Term != 1 {
			t.Errorf("expected term 1, got %d", resp.Term)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for response")
	}
}

func TestHandleRequestVoteStale(t *testing.T) {
	config := DefaultConfig("node1", ":18084", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	// Pre-populate state with higher term
	persister.Save(&PersistentState{
		CurrentTerm: 5,
		VotedFor:    "",
	})

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	time.Sleep(10 * time.Millisecond)

	// Send a stale RequestVote RPC
	respCh := make(chan *RequestVoteResponse, 1)
	rpc := &RequestVoteRPC{
		Request: &RequestVoteRequest{
			Term:         3, // Lower than current term 5
			CandidateID:  "node2",
			LastLogIndex: 0,
			LastLogTerm:  0,
		},
		ResponseCh: respCh,
	}

	transport.requestVoteCh <- rpc

	select {
	case resp := <-respCh:
		if resp.VoteGranted {
			t.Error("expected vote to be denied for stale term")
		}
		if resp.Term != 5 {
			t.Errorf("expected term 5, got %d", resp.Term)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for response")
	}
}

func TestHandleAppendEntries(t *testing.T) {
	config := DefaultConfig("node1", ":18085", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	time.Sleep(10 * time.Millisecond)

	// Send an AppendEntries RPC (heartbeat)
	respCh := make(chan *AppendEntriesResponse, 1)
	rpc := &AppendEntriesRPC{
		Request: &AppendEntriesRequest{
			Term:         1,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      nil,
			LeaderCommit: 0,
		},
		ResponseCh: respCh,
	}

	transport.appendEntriesCh <- rpc

	select {
	case resp := <-respCh:
		if !resp.Success {
			t.Error("expected success for valid heartbeat")
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for response")
	}

	// Node should now know the leader
	if node.LeaderID() != "leader1" {
		t.Errorf("expected leader 'leader1', got '%s'", node.LeaderID())
	}
}

func TestHandleAppendEntriesWithEntries(t *testing.T) {
	config := DefaultConfig("node1", ":18086", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	time.Sleep(10 * time.Millisecond)

	// Send AppendEntries with log entries
	respCh := make(chan *AppendEntriesResponse, 1)
	rpc := &AppendEntriesRPC{
		Request: &AppendEntriesRequest{
			Term:         1,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries: []LogEntry{
				{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "k1", Value: []byte("v1")}},
				{Term: 1, Index: 2, Command: Command{Type: CmdPut, Key: "k2", Value: []byte("v2")}},
			},
			LeaderCommit: 0,
		},
		ResponseCh: respCh,
	}

	transport.appendEntriesCh <- rpc

	select {
	case resp := <-respCh:
		if !resp.Success {
			t.Error("expected success")
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for response")
	}
}

func TestHandleAppendEntriesCommit(t *testing.T) {
	config := DefaultConfig("node1", ":18087", nil)
	transport := newMockTransport()
	persister := NewMemoryPersister()

	node, err := NewRaftNode(config, transport, persister)
	if err != nil {
		t.Fatalf("NewRaftNode() error: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer node.Stop()

	time.Sleep(10 * time.Millisecond)

	// First, add entries without committing
	respCh := make(chan *AppendEntriesResponse, 1)
	rpc := &AppendEntriesRPC{
		Request: &AppendEntriesRequest{
			Term:         1,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries: []LogEntry{
				{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "k1", Value: []byte("v1")}},
			},
			LeaderCommit: 0,
		},
		ResponseCh: respCh,
	}
	transport.appendEntriesCh <- rpc
	<-respCh

	// Now commit
	respCh = make(chan *AppendEntriesResponse, 1)
	rpc = &AppendEntriesRPC{
		Request: &AppendEntriesRequest{
			Term:         1,
			LeaderID:     "leader1",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries:      nil,
			LeaderCommit: 1,
		},
		ResponseCh: respCh,
	}
	transport.appendEntriesCh <- rpc
	<-respCh

	// Check if entry was applied
	select {
	case msg := <-node.ApplyCh():
		if msg.Command.Key != "k1" {
			t.Errorf("expected key 'k1', got '%s'", msg.Command.Key)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for apply message")
	}
}

func TestApplyMsg(t *testing.T) {
	msg := ApplyMsg{
		Command: Command{
			Type:  CmdPut,
			Key:   "test",
			Value: []byte("value"),
		},
		CommandIndex: 1,
		CommandTerm:  1,
	}

	if msg.Command.Key != "test" {
		t.Errorf("expected key 'test', got '%s'", msg.Command.Key)
	}
	if msg.CommandIndex != 1 {
		t.Errorf("expected index 1, got %d", msg.CommandIndex)
	}
}
