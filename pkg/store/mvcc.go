package store

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
)

// WatchPublisher is an interface for publishing watch events
type WatchPublisher interface {
	Publish(event interface{})
}

// PutEvent is published when a key is created or updated
type PutEvent struct {
	KV     KeyValue
	PrevKV *KeyValue
}

// DeleteEvent is published when a key is deleted
type DeleteEvent struct {
	Key    string
	PrevKV KeyValue
}

// MVCCStore implements a multi-version concurrency control store
type MVCCStore struct {
	mu              sync.RWMutex
	currentRevision int64

	// Current state (latest values)
	current map[string]KeyValue

	// History tracking
	keyIndex  map[string][]int64   // key -> list of revisions
	revisions map[int64]KeyValue   // revision -> KeyValue snapshot

	// Persistence
	file *os.File

	// Watch integration (set via SetWatchHub)
	watchHub WatchPublisher
}

// NewMVCCStore creates a new MVCCStore with the given file path
func NewMVCCStore(filePath string) (*MVCCStore, error) {
	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open AOF file: %w", err)
	}

	store := &MVCCStore{
		currentRevision: 0,
		current:         make(map[string]KeyValue),
		keyIndex:        make(map[string][]int64),
		revisions:       make(map[int64]KeyValue),
		file:            file,
	}

	if err := store.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to recover from AOF: %w", err)
	}

	return store, nil
}

// recover replays all operations from the AOF file
func (m *MVCCStore) recover() error {
	if _, err := m.file.Seek(0, 0); err != nil {
		return err
	}

	scanner := bufio.NewScanner(m.file)
	lineNum := 0
	maxRevision := int64(0)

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

		// Handle backward compatibility: old entries without revision
		revision := op.Revision
		if revision == 0 {
			maxRevision++
			revision = maxRevision
		} else if revision > maxRevision {
			maxRevision = revision
		}

		switch op.Type {
		case OpPut:
			m.applyPut(op.Key, op.Value, revision)
		case OpDelete:
			m.applyDelete(op.Key, revision)
		default:
			return fmt.Errorf("unknown operation type on line %d: %s", lineNum, op.Type)
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("error reading AOF file: %w", err)
	}

	m.currentRevision = maxRevision
	return nil
}

// applyPut applies a put operation during recovery (no persistence)
func (m *MVCCStore) applyPut(key string, value []byte, revision int64) {
	existing, exists := m.current[key]

	var createRevision int64
	var version int64

	if exists {
		createRevision = existing.CreateRevision
		version = existing.Version + 1
	} else {
		createRevision = revision
		version = 1
	}

	kv := KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: createRevision,
		ModRevision:    revision,
		Version:        version,
	}

	m.current[key] = kv
	m.keyIndex[key] = append(m.keyIndex[key], revision)
	m.revisions[revision] = kv
}

// applyDelete applies a delete operation during recovery (no persistence)
func (m *MVCCStore) applyDelete(key string, revision int64) {
	if existing, exists := m.current[key]; exists {
		// Store a tombstone in revisions for history
		tombstone := KeyValue{
			Key:            key,
			Value:          nil,
			CreateRevision: existing.CreateRevision,
			ModRevision:    revision,
			Version:        existing.Version + 1,
		}
		m.keyIndex[key] = append(m.keyIndex[key], revision)
		m.revisions[revision] = tombstone
	}
	delete(m.current, key)
}

// appendOperation writes an operation to the AOF file
func (m *MVCCStore) appendOperation(op Operation) error {
	data, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("failed to marshal operation: %w", err)
	}

	if _, err := m.file.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("failed to write to AOF: %w", err)
	}

	if err := m.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync AOF: %w", err)
	}

	return nil
}

// Get retrieves the current value for a key
func (m *MVCCStore) Get(key string) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	kv, ok := m.current[key]
	if !ok {
		return nil, false
	}

	// Return a copy
	result := make([]byte, len(kv.Value))
	copy(result, kv.Value)
	return result, true
}

// GetKeyValue retrieves the current KeyValue for a key
func (m *MVCCStore) GetKeyValue(key string) (KeyValue, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	kv, ok := m.current[key]
	if !ok {
		return KeyValue{}, false
	}

	// Return a copy of value
	result := KeyValue{
		Key:            kv.Key,
		Value:          make([]byte, len(kv.Value)),
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
	}
	copy(result.Value, kv.Value)
	return result, true
}

// Put stores a key-value pair and returns the new revision
func (m *MVCCStore) Put(key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.currentRevision++
	revision := m.currentRevision

	// Write to AOF first
	op := Operation{
		Revision: revision,
		Type:     OpPut,
		Key:      key,
		Value:    value,
	}
	if err := m.appendOperation(op); err != nil {
		m.currentRevision--
		return err
	}

	m.applyPut(key, value, revision)
	return nil
}

// PutWithRevision stores a key-value pair and returns the new revision
func (m *MVCCStore) PutWithRevision(key string, value []byte) (int64, error) {
	m.mu.Lock()

	// Capture previous value for watch event
	var prevKV *KeyValue
	if existing, ok := m.current[key]; ok {
		prev := existing
		prevKV = &prev
	}

	m.currentRevision++
	revision := m.currentRevision

	// Write to AOF first
	op := Operation{
		Revision: revision,
		Type:     OpPut,
		Key:      key,
		Value:    value,
	}
	if err := m.appendOperation(op); err != nil {
		m.currentRevision--
		m.mu.Unlock()
		return 0, err
	}

	m.applyPut(key, value, revision)

	// Get the new KV for watch event
	newKV := m.current[key]
	watchHub := m.watchHub

	m.mu.Unlock()

	// Publish watch event outside the lock
	if watchHub != nil {
		watchHub.Publish(PutEvent{KV: newKV, PrevKV: prevKV})
	}

	return revision, nil
}

// Delete removes a key and returns the revision
func (m *MVCCStore) Delete(key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.currentRevision++
	revision := m.currentRevision

	op := Operation{
		Revision: revision,
		Type:     OpDelete,
		Key:      key,
	}
	if err := m.appendOperation(op); err != nil {
		m.currentRevision--
		return err
	}

	m.applyDelete(key, revision)
	return nil
}

// DeleteWithRevision removes a key and returns the revision
func (m *MVCCStore) DeleteWithRevision(key string) (int64, error) {
	m.mu.Lock()

	// Capture previous value for watch event
	prevKV, existed := m.current[key]

	m.currentRevision++
	revision := m.currentRevision

	op := Operation{
		Revision: revision,
		Type:     OpDelete,
		Key:      key,
	}
	if err := m.appendOperation(op); err != nil {
		m.currentRevision--
		m.mu.Unlock()
		return 0, err
	}

	m.applyDelete(key, revision)
	watchHub := m.watchHub

	m.mu.Unlock()

	// Publish watch event outside the lock
	if watchHub != nil && existed {
		watchHub.Publish(DeleteEvent{Key: key, PrevKV: prevKV})
	}

	return revision, nil
}

// Keys returns all current keys
func (m *MVCCStore) Keys() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keys := make([]string, 0, len(m.current))
	for k := range m.current {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// GetAt retrieves the value of a key at a specific revision
func (m *MVCCStore) GetAt(key string, revision int64) (KeyValue, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.getAtLocked(key, revision)
}

// getAtLocked is the internal version that assumes lock is already held
func (m *MVCCStore) getAtLocked(key string, revision int64) (KeyValue, bool) {
	revisions, ok := m.keyIndex[key]
	if !ok {
		return KeyValue{}, false
	}

	// Find the latest revision <= requested revision
	targetRev := int64(-1)
	for _, rev := range revisions {
		if rev <= revision && rev > targetRev {
			targetRev = rev
		}
	}

	if targetRev == -1 {
		return KeyValue{}, false
	}

	kv, ok := m.revisions[targetRev]
	if !ok {
		return KeyValue{}, false
	}

	// Check if it was deleted (tombstone)
	if kv.Value == nil {
		return KeyValue{}, false
	}

	// Return a copy
	result := KeyValue{
		Key:            kv.Key,
		Value:          make([]byte, len(kv.Value)),
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
	}
	copy(result.Value, kv.Value)
	return result, true
}

// Range returns all KeyValues with keys in [start, end) at the given revision
// If revision is 0, returns current values
// If end is empty, returns all keys >= start
func (m *MVCCStore) Range(start, end string, revision int64) []KeyValue {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var results []KeyValue

	if revision == 0 {
		// Return current values
		for key, kv := range m.current {
			if key >= start && (end == "" || key < end) {
				result := KeyValue{
					Key:            kv.Key,
					Value:          make([]byte, len(kv.Value)),
					CreateRevision: kv.CreateRevision,
					ModRevision:    kv.ModRevision,
					Version:        kv.Version,
				}
				copy(result.Value, kv.Value)
				results = append(results, result)
			}
		}
	} else {
		// Return values at specified revision
		for key := range m.keyIndex {
			if key >= start && (end == "" || key < end) {
				if kv, ok := m.getAtLocked(key, revision); ok {
					results = append(results, kv)
				}
			}
		}
	}

	// Sort by key
	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})

	return results
}

// RangePrefix returns all KeyValues with keys starting with prefix
func (m *MVCCStore) RangePrefix(prefix string, revision int64) []KeyValue {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var results []KeyValue

	if revision == 0 {
		// Return current values
		for key, kv := range m.current {
			if strings.HasPrefix(key, prefix) {
				result := KeyValue{
					Key:            kv.Key,
					Value:          make([]byte, len(kv.Value)),
					CreateRevision: kv.CreateRevision,
					ModRevision:    kv.ModRevision,
					Version:        kv.Version,
				}
				copy(result.Value, kv.Value)
				results = append(results, result)
			}
		}
	} else {
		// Return values at specified revision
		for key := range m.keyIndex {
			if strings.HasPrefix(key, prefix) {
				if kv, ok := m.getAtLocked(key, revision); ok {
					results = append(results, kv)
				}
			}
		}
	}

	// Sort by key
	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})

	return results
}

// CurrentRevision returns the current revision number
func (m *MVCCStore) CurrentRevision() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentRevision
}

// Compact removes all revision data before the specified revision
func (m *MVCCStore) Compact(revision int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Remove old revisions
	for rev := range m.revisions {
		if rev < revision {
			delete(m.revisions, rev)
		}
	}

	// Update keyIndex to remove old revisions
	for key, revs := range m.keyIndex {
		var newRevs []int64
		for _, rev := range revs {
			if rev >= revision {
				newRevs = append(newRevs, rev)
			}
		}
		if len(newRevs) > 0 {
			m.keyIndex[key] = newRevs
		} else {
			delete(m.keyIndex, key)
		}
	}

	return nil
}

// Len returns the number of current keys
func (m *MVCCStore) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.current)
}

// RecoveredKeys returns the number of keys recovered from AOF
func (m *MVCCStore) RecoveredKeys() int {
	return m.Len()
}

// Close closes the AOF file
func (m *MVCCStore) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.file != nil {
		if err := m.file.Sync(); err != nil {
			return err
		}
		return m.file.Close()
	}
	return nil
}

// SetWatchHub sets the watch publisher for event notifications
func (m *MVCCStore) SetWatchHub(hub WatchPublisher) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.watchHub = hub
}
