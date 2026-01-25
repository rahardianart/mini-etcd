package store

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func createTempMVCCStore(t *testing.T) (*MVCCStore, string, func()) {
	t.Helper()
	tmpDir, err := os.MkdirTemp("", "mvcc-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	filePath := filepath.Join(tmpDir, "test.aof")
	store, err := NewMVCCStore(filePath)
	if err != nil {
		os.RemoveAll(tmpDir)
		t.Fatalf("failed to create MVCC store: %v", err)
	}

	cleanup := func() {
		store.Close()
		os.RemoveAll(tmpDir)
	}

	return store, filePath, cleanup
}

func TestNewMVCCStore(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	if store == nil {
		t.Fatal("NewMVCCStore returned nil")
	}

	if store.CurrentRevision() != 0 {
		t.Errorf("expected initial revision 0, got %d", store.CurrentRevision())
	}

	if store.Len() != 0 {
		t.Errorf("expected empty store, got %d keys", store.Len())
	}
}

func TestMVCCStorePutGet(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	err := store.Put("key1", []byte("value1"))
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	val, ok := store.Get("key1")
	if !ok {
		t.Fatal("Get returned false for existing key")
	}
	if string(val) != "value1" {
		t.Errorf("expected 'value1', got '%s'", string(val))
	}
}

func TestMVCCStoreGetKeyValue(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.Put("key1", []byte("value1"))

	kv, ok := store.GetKeyValue("key1")
	if !ok {
		t.Fatal("GetKeyValue returned false for existing key")
	}

	if kv.Key != "key1" {
		t.Errorf("expected key 'key1', got '%s'", kv.Key)
	}
	if string(kv.Value) != "value1" {
		t.Errorf("expected value 'value1', got '%s'", string(kv.Value))
	}
	if kv.CreateRevision != 1 {
		t.Errorf("expected CreateRevision 1, got %d", kv.CreateRevision)
	}
	if kv.ModRevision != 1 {
		t.Errorf("expected ModRevision 1, got %d", kv.ModRevision)
	}
	if kv.Version != 1 {
		t.Errorf("expected Version 1, got %d", kv.Version)
	}
}

func TestMVCCStorePutWithRevision(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	rev, err := store.PutWithRevision("key1", []byte("value1"))
	if err != nil {
		t.Fatalf("PutWithRevision failed: %v", err)
	}

	if rev != 1 {
		t.Errorf("expected revision 1, got %d", rev)
	}

	rev2, err := store.PutWithRevision("key1", []byte("value2"))
	if err != nil {
		t.Fatalf("PutWithRevision failed: %v", err)
	}

	if rev2 != 2 {
		t.Errorf("expected revision 2, got %d", rev2)
	}

	kv, _ := store.GetKeyValue("key1")
	if kv.CreateRevision != 1 {
		t.Errorf("expected CreateRevision 1, got %d", kv.CreateRevision)
	}
	if kv.ModRevision != 2 {
		t.Errorf("expected ModRevision 2, got %d", kv.ModRevision)
	}
	if kv.Version != 2 {
		t.Errorf("expected Version 2, got %d", kv.Version)
	}
}

func TestMVCCStoreDelete(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.Put("key1", []byte("value1"))

	err := store.Delete("key1")
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	val, ok := store.Get("key1")
	if ok {
		t.Error("Get returned true for deleted key")
	}
	if val != nil {
		t.Error("expected nil after delete")
	}
}

func TestMVCCStoreDeleteWithRevision(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.PutWithRevision("key1", []byte("value1"))

	rev, err := store.DeleteWithRevision("key1")
	if err != nil {
		t.Fatalf("DeleteWithRevision failed: %v", err)
	}

	if rev != 2 {
		t.Errorf("expected revision 2, got %d", rev)
	}

	if store.CurrentRevision() != 2 {
		t.Errorf("expected current revision 2, got %d", store.CurrentRevision())
	}
}

func TestMVCCStoreGetAt(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	// Create key at rev 1
	store.PutWithRevision("key1", []byte("v1"))

	// Update at rev 2
	store.PutWithRevision("key1", []byte("v2"))

	// Update at rev 3
	store.PutWithRevision("key1", []byte("v3"))

	// Get at revision 1
	kv, ok := store.GetAt("key1", 1)
	if !ok {
		t.Fatal("GetAt(1) returned false")
	}
	if string(kv.Value) != "v1" {
		t.Errorf("expected 'v1' at rev 1, got '%s'", string(kv.Value))
	}

	// Get at revision 2
	kv, ok = store.GetAt("key1", 2)
	if !ok {
		t.Fatal("GetAt(2) returned false")
	}
	if string(kv.Value) != "v2" {
		t.Errorf("expected 'v2' at rev 2, got '%s'", string(kv.Value))
	}

	// Get at revision 3
	kv, ok = store.GetAt("key1", 3)
	if !ok {
		t.Fatal("GetAt(3) returned false")
	}
	if string(kv.Value) != "v3" {
		t.Errorf("expected 'v3' at rev 3, got '%s'", string(kv.Value))
	}
}

func TestMVCCStoreGetAtNonExistent(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	_, ok := store.GetAt("nonexistent", 1)
	if ok {
		t.Error("GetAt returned true for non-existent key")
	}
}

func TestMVCCStoreGetAtTombstone(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	// Create key at rev 1
	store.PutWithRevision("key1", []byte("value"))

	// Delete at rev 2
	store.DeleteWithRevision("key1")

	// Get at revision 1 should return value
	kv, ok := store.GetAt("key1", 1)
	if !ok {
		t.Fatal("GetAt(1) returned false")
	}
	if string(kv.Value) != "value" {
		t.Errorf("expected 'value' at rev 1, got '%s'", string(kv.Value))
	}

	// Get at revision 2 should return nothing (tombstone)
	_, ok = store.GetAt("key1", 2)
	if ok {
		t.Error("GetAt(2) returned true for deleted key")
	}
}

func TestMVCCStoreRange(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.PutWithRevision("apple", []byte("1"))
	store.PutWithRevision("banana", []byte("2"))
	store.PutWithRevision("cherry", []byte("3"))
	store.PutWithRevision("date", []byte("4"))

	// Range [banana, date)
	results := store.Range("banana", "date", 0)
	if len(results) != 2 {
		t.Errorf("expected 2 results, got %d", len(results))
	}
	if len(results) >= 1 && results[0].Key != "banana" {
		t.Errorf("expected 'banana', got '%s'", results[0].Key)
	}
	if len(results) >= 2 && results[1].Key != "cherry" {
		t.Errorf("expected 'cherry', got '%s'", results[1].Key)
	}

	// Range [apple, "") - all keys >= apple
	results = store.Range("apple", "", 0)
	if len(results) != 4 {
		t.Errorf("expected 4 results, got %d", len(results))
	}
}

func TestMVCCStoreRangePrefix(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.PutWithRevision("users/alice", []byte("1"))
	store.PutWithRevision("users/bob", []byte("2"))
	store.PutWithRevision("config/setting", []byte("3"))
	store.PutWithRevision("users/charlie", []byte("4"))

	results := store.RangePrefix("users/", 0)
	if len(results) != 3 {
		t.Errorf("expected 3 results, got %d", len(results))
	}

	// Results should be sorted
	expected := []string{"users/alice", "users/bob", "users/charlie"}
	for i, key := range expected {
		if results[i].Key != key {
			t.Errorf("expected '%s' at index %d, got '%s'", key, i, results[i].Key)
		}
	}
}

func TestMVCCStoreRangeAtRevision(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	// Create keys
	store.PutWithRevision("key1", []byte("v1-1")) // rev 1
	store.PutWithRevision("key2", []byte("v2-1")) // rev 2
	store.PutWithRevision("key1", []byte("v1-2")) // rev 3
	store.PutWithRevision("key3", []byte("v3-1")) // rev 4

	// At revision 2, we should see key1=v1-1 and key2=v2-1
	results := store.Range("key", "", 2)
	if len(results) != 2 {
		t.Errorf("expected 2 results at rev 2, got %d", len(results))
	}

	// At revision 4, we should see all 3 keys with updated values
	results = store.Range("key", "", 4)
	if len(results) != 3 {
		t.Errorf("expected 3 results at rev 4, got %d", len(results))
	}
}

func TestMVCCStoreCompact(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	// Create history
	store.PutWithRevision("key1", []byte("v1")) // rev 1
	store.PutWithRevision("key1", []byte("v2")) // rev 2
	store.PutWithRevision("key1", []byte("v3")) // rev 3

	// Verify history exists before compaction
	kv, ok := store.GetAt("key1", 1)
	if !ok {
		t.Fatal("GetAt(1) returned false before compaction")
	}
	if string(kv.Value) != "v1" {
		t.Errorf("expected 'v1', got '%s'", string(kv.Value))
	}

	// Compact up to revision 2
	err := store.Compact(2)
	if err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	// Revision 1 should no longer be available
	_, ok = store.GetAt("key1", 1)
	if ok {
		t.Error("GetAt(1) returned true after compaction")
	}

	// Revision 2 and 3 should still work
	kv, ok = store.GetAt("key1", 2)
	if !ok {
		t.Fatal("GetAt(2) returned false after compaction")
	}
	if string(kv.Value) != "v2" {
		t.Errorf("expected 'v2', got '%s'", string(kv.Value))
	}
}

func TestMVCCStoreKeys(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.Put("c", []byte("3"))
	store.Put("a", []byte("1"))
	store.Put("b", []byte("2"))

	keys := store.Keys()
	if len(keys) != 3 {
		t.Errorf("expected 3 keys, got %d", len(keys))
	}

	// Keys should be sorted
	expected := []string{"a", "b", "c"}
	for i, key := range expected {
		if keys[i] != key {
			t.Errorf("expected '%s' at index %d, got '%s'", key, i, keys[i])
		}
	}
}

func TestMVCCStoreRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "mvcc-recovery-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create store and add data
	store1, err := NewMVCCStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	store1.PutWithRevision("key1", []byte("value1"))
	store1.PutWithRevision("key2", []byte("value2"))
	store1.PutWithRevision("key1", []byte("value1-updated"))
	store1.DeleteWithRevision("key2")

	finalRev := store1.CurrentRevision()
	store1.Close()

	// Reopen store and verify recovery
	store2, err := NewMVCCStore(filePath)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	if store2.CurrentRevision() != finalRev {
		t.Errorf("expected revision %d after recovery, got %d", finalRev, store2.CurrentRevision())
	}

	kv, ok := store2.GetKeyValue("key1")
	if !ok {
		t.Fatal("key1 not found after recovery")
	}
	if string(kv.Value) != "value1-updated" {
		t.Errorf("expected 'value1-updated', got '%s'", string(kv.Value))
	}

	_, ok = store2.Get("key2")
	if ok {
		t.Error("key2 should not exist after recovery (was deleted)")
	}

	// Verify we can still get historical data
	kv, ok = store2.GetAt("key1", 1)
	if !ok {
		t.Fatal("GetAt(1) failed after recovery")
	}
	if string(kv.Value) != "value1" {
		t.Errorf("expected 'value1' at rev 1, got '%s'", string(kv.Value))
	}
}

func TestMVCCStoreWatchPublisher(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	// Create a mock watch publisher
	events := make(chan interface{}, 10)
	mockPublisher := &mockWatchPublisher{events: events}

	store.SetWatchHub(mockPublisher)

	// Put should trigger event
	store.PutWithRevision("key1", []byte("value1"))

	select {
	case event := <-events:
		putEvent, ok := event.(PutEvent)
		if !ok {
			t.Fatalf("expected PutEvent, got %T", event)
		}
		if putEvent.KV.Key != "key1" {
			t.Errorf("expected key 'key1', got '%s'", putEvent.KV.Key)
		}
		if putEvent.PrevKV != nil {
			t.Error("expected nil PrevKV for first put")
		}
	default:
		t.Error("no event received for Put")
	}

	// Update should trigger event with PrevKV
	store.PutWithRevision("key1", []byte("value2"))

	select {
	case event := <-events:
		putEvent, ok := event.(PutEvent)
		if !ok {
			t.Fatalf("expected PutEvent, got %T", event)
		}
		if putEvent.PrevKV == nil {
			t.Error("expected PrevKV for update")
		} else if string(putEvent.PrevKV.Value) != "value1" {
			t.Errorf("expected prev value 'value1', got '%s'", string(putEvent.PrevKV.Value))
		}
	default:
		t.Error("no event received for update")
	}

	// Delete should trigger event
	store.DeleteWithRevision("key1")

	select {
	case event := <-events:
		deleteEvent, ok := event.(DeleteEvent)
		if !ok {
			t.Fatalf("expected DeleteEvent, got %T", event)
		}
		if deleteEvent.Key != "key1" {
			t.Errorf("expected key 'key1', got '%s'", deleteEvent.Key)
		}
		if string(deleteEvent.PrevKV.Value) != "value2" {
			t.Errorf("expected prev value 'value2', got '%s'", string(deleteEvent.PrevKV.Value))
		}
	default:
		t.Error("no event received for Delete")
	}
}

func TestMVCCStoreConcurrency(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	var wg sync.WaitGroup
	numGoroutines := 50

	// Concurrent writes
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := string(rune('a' + n%26))
			store.PutWithRevision(key, []byte("value"))
		}(i)
	}

	// Concurrent reads
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := string(rune('a' + n%26))
			store.Get(key)
			store.GetKeyValue(key)
			store.Keys()
		}(i)
	}

	wg.Wait()
}

func TestMVCCStoreVersionIncrement(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.PutWithRevision("key1", []byte("v1"))
	kv, _ := store.GetKeyValue("key1")
	if kv.Version != 1 {
		t.Errorf("expected Version 1, got %d", kv.Version)
	}

	store.PutWithRevision("key1", []byte("v2"))
	kv, _ = store.GetKeyValue("key1")
	if kv.Version != 2 {
		t.Errorf("expected Version 2, got %d", kv.Version)
	}

	store.PutWithRevision("key1", []byte("v3"))
	kv, _ = store.GetKeyValue("key1")
	if kv.Version != 3 {
		t.Errorf("expected Version 3, got %d", kv.Version)
	}
}

func TestMVCCStoreCreateRevisionPreserved(t *testing.T) {
	store, _, cleanup := createTempMVCCStore(t)
	defer cleanup()

	store.PutWithRevision("key1", []byte("v1")) // CreateRevision = 1
	store.PutWithRevision("key2", []byte("v2")) // Creates key2
	store.PutWithRevision("key1", []byte("v3")) // Updates key1, CreateRevision should stay 1

	kv, _ := store.GetKeyValue("key1")
	if kv.CreateRevision != 1 {
		t.Errorf("expected CreateRevision 1, got %d", kv.CreateRevision)
	}
	if kv.ModRevision != 3 {
		t.Errorf("expected ModRevision 3, got %d", kv.ModRevision)
	}
}

type mockWatchPublisher struct {
	events chan interface{}
}

func (m *mockWatchPublisher) Publish(event interface{}) {
	m.events <- event
}
