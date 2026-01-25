package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryPersister(t *testing.T) {
	p := NewMemoryPersister()

	// Load from empty persister
	state, err := p.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if state != nil {
		t.Error("expected nil state from empty persister")
	}

	// Save state
	saveState := &PersistentState{
		CurrentTerm: 5,
		VotedFor:    "node1",
		Log: []LogEntry{
			{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "k1"}},
			{Term: 2, Index: 2, Command: Command{Type: CmdDelete, Key: "k1"}},
		},
	}

	if err := p.Save(saveState); err != nil {
		t.Fatalf("Save() error: %v", err)
	}

	// Load state
	loadedState, err := p.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if loadedState == nil {
		t.Fatal("expected non-nil state")
	}

	if loadedState.CurrentTerm != 5 {
		t.Errorf("expected CurrentTerm 5, got %d", loadedState.CurrentTerm)
	}
	if loadedState.VotedFor != "node1" {
		t.Errorf("expected VotedFor 'node1', got '%s'", loadedState.VotedFor)
	}
	if len(loadedState.Log) != 2 {
		t.Errorf("expected 2 log entries, got %d", len(loadedState.Log))
	}

	// Verify deep copy
	saveState.CurrentTerm = 999
	saveState.Log[0].Term = 999

	loadedState2, _ := p.Load()
	if loadedState2.CurrentTerm == 999 {
		t.Error("Save should make a deep copy")
	}
	if loadedState2.Log[0].Term == 999 {
		t.Error("Save should deep copy log entries")
	}
}

func TestFilePersister(t *testing.T) {
	// Create temp directory
	tmpDir, err := os.MkdirTemp("", "raft-persist-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	p, err := NewFilePersister(tmpDir, "node1")
	if err != nil {
		t.Fatalf("NewFilePersister() error: %v", err)
	}

	// Load from empty persister
	state, err := p.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if state != nil {
		t.Error("expected nil state from empty persister")
	}

	// Save state
	saveState := &PersistentState{
		CurrentTerm: 10,
		VotedFor:    "node2",
		Log: []LogEntry{
			{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "key1", Value: []byte("value1")}},
			{Term: 3, Index: 2, Command: Command{Type: CmdPut, Key: "key2", Value: []byte("value2")}},
		},
	}

	if err := p.Save(saveState); err != nil {
		t.Fatalf("Save() error: %v", err)
	}

	// Verify file exists
	filePath := filepath.Join(tmpDir, "raft-node1.json")
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		t.Error("expected state file to exist")
	}

	// Load state
	loadedState, err := p.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if loadedState == nil {
		t.Fatal("expected non-nil state")
	}

	if loadedState.CurrentTerm != 10 {
		t.Errorf("expected CurrentTerm 10, got %d", loadedState.CurrentTerm)
	}
	if loadedState.VotedFor != "node2" {
		t.Errorf("expected VotedFor 'node2', got '%s'", loadedState.VotedFor)
	}
	if len(loadedState.Log) != 2 {
		t.Errorf("expected 2 log entries, got %d", len(loadedState.Log))
	}
	if string(loadedState.Log[0].Command.Value) != "value1" {
		t.Errorf("expected value 'value1', got '%s'", string(loadedState.Log[0].Command.Value))
	}
}

func TestFilePersisterRecovery(t *testing.T) {
	// Create temp directory
	tmpDir, err := os.MkdirTemp("", "raft-persist-recovery-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Create persister and save state
	p1, err := NewFilePersister(tmpDir, "node1")
	if err != nil {
		t.Fatalf("NewFilePersister() error: %v", err)
	}

	saveState := &PersistentState{
		CurrentTerm: 15,
		VotedFor:    "node3",
		Log: []LogEntry{
			{Term: 5, Index: 1},
			{Term: 10, Index: 2},
			{Term: 15, Index: 3},
		},
	}
	if err := p1.Save(saveState); err != nil {
		t.Fatalf("Save() error: %v", err)
	}

	// Create new persister and load state (simulating restart)
	p2, err := NewFilePersister(tmpDir, "node1")
	if err != nil {
		t.Fatalf("NewFilePersister() error: %v", err)
	}

	loadedState, err := p2.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if loadedState == nil {
		t.Fatal("expected non-nil state after recovery")
	}

	if loadedState.CurrentTerm != 15 {
		t.Errorf("expected CurrentTerm 15, got %d", loadedState.CurrentTerm)
	}
	if loadedState.VotedFor != "node3" {
		t.Errorf("expected VotedFor 'node3', got '%s'", loadedState.VotedFor)
	}
	if len(loadedState.Log) != 3 {
		t.Errorf("expected 3 log entries, got %d", len(loadedState.Log))
	}
}

func TestFilePersisterCreateDir(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "raft-persist-dir-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Create persister with nested directory that doesn't exist
	nestedDir := filepath.Join(tmpDir, "nested", "data")
	p, err := NewFilePersister(nestedDir, "node1")
	if err != nil {
		t.Fatalf("NewFilePersister() error: %v", err)
	}

	// Verify directory was created
	if _, err := os.Stat(nestedDir); os.IsNotExist(err) {
		t.Error("expected nested directory to be created")
	}

	// Save should work
	if err := p.Save(&PersistentState{CurrentTerm: 1}); err != nil {
		t.Fatalf("Save() error: %v", err)
	}
}
