package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState represents the state that must survive restarts
type PersistentState struct {
	CurrentTerm int64      `json:"current_term"`
	VotedFor    string     `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}

// Persister is the interface for persisting Raft state
type Persister interface {
	// Save persists the given state
	Save(state *PersistentState) error

	// Load retrieves the persisted state
	Load() (*PersistentState, error)
}

// FilePersister persists state to a JSON file
type FilePersister struct {
	mu       sync.Mutex
	filePath string
}

// NewFilePersister creates a new file-based persister
func NewFilePersister(dataDir string, nodeID string) (*FilePersister, error) {
	// Create data directory if it doesn't exist
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	filePath := filepath.Join(dataDir, fmt.Sprintf("raft-%s.json", nodeID))
	return &FilePersister{
		filePath: filePath,
	}, nil
}

// Save persists the state to disk
func (p *FilePersister) Save(state *PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal state: %w", err)
	}

	// Write to temp file first, then rename for atomicity
	tmpFile := p.filePath + ".tmp"
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write temp file: %w", err)
	}

	if err := os.Rename(tmpFile, p.filePath); err != nil {
		os.Remove(tmpFile)
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	return nil
}

// Load retrieves the persisted state from disk
func (p *FilePersister) Load() (*PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	data, err := os.ReadFile(p.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // No persisted state
		}
		return nil, fmt.Errorf("failed to read state file: %w", err)
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("failed to unmarshal state: %w", err)
	}

	return &state, nil
}

// MemoryPersister persists state in memory (for testing)
type MemoryPersister struct {
	mu    sync.Mutex
	state *PersistentState
}

// NewMemoryPersister creates a new in-memory persister
func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

// Save persists the state in memory
func (p *MemoryPersister) Save(state *PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Deep copy the state
	stateCopy := &PersistentState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		Log:         make([]LogEntry, len(state.Log)),
	}
	copy(stateCopy.Log, state.Log)

	p.state = stateCopy
	return nil
}

// Load retrieves the persisted state from memory
func (p *MemoryPersister) Load() (*PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == nil {
		return nil, nil
	}

	// Deep copy the state
	stateCopy := &PersistentState{
		CurrentTerm: p.state.CurrentTerm,
		VotedFor:    p.state.VotedFor,
		Log:         make([]LogEntry, len(p.state.Log)),
	}
	copy(stateCopy.Log, p.state.Log)

	return stateCopy, nil
}
