package store

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// OpType represents the type of operation
type OpType string

const (
	OpPut    OpType = "PUT"
	OpDelete OpType = "DELETE"
)

// Operation represents a single operation in the AOF log
type Operation struct {
	Revision int64  `json:"revision"`
	Type     OpType `json:"type"`
	Key      string `json:"key"`
	Value    []byte `json:"value,omitempty"`
}

// AOFStore wraps a MemoryStore with append-only file persistence
type AOFStore struct {
	mem  *MemoryStore
	file *os.File
	mu   sync.Mutex // protects file writes
}

// NewAOFStore creates a new AOFStore with the given file path
// It will recover state from existing AOF file if present
func NewAOFStore(filePath string) (*AOFStore, error) {
	// Create or open the AOF file
	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open AOF file: %w", err)
	}

	store := &AOFStore{
		mem:  NewMemoryStore(),
		file: file,
	}

	// Recover state from existing AOF file
	if err := store.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to recover from AOF: %w", err)
	}

	return store, nil
}

// recover replays all operations from the AOF file
func (s *AOFStore) recover() error {
	// Seek to beginning of file
	if _, err := s.file.Seek(0, 0); err != nil {
		return err
	}

	scanner := bufio.NewScanner(s.file)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var op Operation
		if err := json.Unmarshal(line, &op); err != nil {
			return fmt.Errorf("failed to parse line %d: %w", lineNum, err)
		}

		// Apply operation to memory store (without writing to AOF again)
		switch op.Type {
		case OpPut:
			s.mem.Put(op.Key, op.Value)
		case OpDelete:
			s.mem.Delete(op.Key)
		default:
			return fmt.Errorf("unknown operation type on line %d: %s", lineNum, op.Type)
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("error reading AOF file: %w", err)
	}

	return nil
}

// appendOperation writes an operation to the AOF file
func (s *AOFStore) appendOperation(op Operation) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("failed to marshal operation: %w", err)
	}

	// Write line with newline
	if _, err := s.file.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("failed to write to AOF: %w", err)
	}

	// Sync to disk for durability
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync AOF: %w", err)
	}

	return nil
}

// Get retrieves a value by key
func (s *AOFStore) Get(key string) ([]byte, bool) {
	return s.mem.Get(key)
}

// Put stores a key-value pair with persistence
func (s *AOFStore) Put(key string, value []byte) error {
	// First, write to AOF (durability first)
	op := Operation{
		Type:  OpPut,
		Key:   key,
		Value: value,
	}
	if err := s.appendOperation(op); err != nil {
		return err
	}

	// Then apply to memory
	return s.mem.Put(key, value)
}

// Delete removes a key with persistence
func (s *AOFStore) Delete(key string) error {
	// First, write to AOF
	op := Operation{
		Type: OpDelete,
		Key:  key,
	}
	if err := s.appendOperation(op); err != nil {
		return err
	}

	// Then apply to memory
	return s.mem.Delete(key)
}

// Keys returns all keys in the store
func (s *AOFStore) Keys() []string {
	return s.mem.Keys()
}

// Len returns the number of keys in the store
func (s *AOFStore) Len() int {
	return s.mem.Len()
}

// Close closes the AOF file
func (s *AOFStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			return err
		}
		return s.file.Close()
	}
	return nil
}

// RecoveredKeys returns the number of keys recovered from AOF
func (s *AOFStore) RecoveredKeys() int {
	return s.mem.Len()
}
