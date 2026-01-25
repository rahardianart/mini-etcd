package store

import (
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func createTempAOFStore(t *testing.T) (*AOFStore, string, func()) {
	t.Helper()
	tmpDir, err := os.MkdirTemp("", "aof-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	filePath := filepath.Join(tmpDir, "test.aof")
	store, err := NewAOFStore(filePath)
	if err != nil {
		os.RemoveAll(tmpDir)
		t.Fatalf("failed to create AOF store: %v", err)
	}

	cleanup := func() {
		store.Close()
		os.RemoveAll(tmpDir)
	}

	return store, filePath, cleanup
}

func TestNewAOFStore(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	if store == nil {
		t.Fatal("NewAOFStore returned nil")
	}

	if store.Len() != 0 {
		t.Errorf("expected empty store, got %d keys", store.Len())
	}
}

func TestAOFStorePutGet(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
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

func TestAOFStoreGetNonExistent(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	val, ok := store.Get("nonexistent")
	if ok {
		t.Error("Get returned true for non-existent key")
	}
	if val != nil {
		t.Errorf("expected nil, got %v", val)
	}
}

func TestAOFStoreDelete(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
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

func TestAOFStoreKeys(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	store.Put("key3", []byte("value3"))
	store.Put("key1", []byte("value1"))
	store.Put("key2", []byte("value2"))

	keys := store.Keys()
	if len(keys) != 3 {
		t.Errorf("expected 3 keys, got %d", len(keys))
	}

	sort.Strings(keys)
	expected := []string{"key1", "key2", "key3"}
	for i, key := range keys {
		if key != expected[i] {
			t.Errorf("expected key '%s' at index %d, got '%s'", expected[i], i, key)
		}
	}
}

func TestAOFStoreLen(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	if store.Len() != 0 {
		t.Errorf("expected 0, got %d", store.Len())
	}

	store.Put("key1", []byte("value1"))
	if store.Len() != 1 {
		t.Errorf("expected 1, got %d", store.Len())
	}

	store.Put("key2", []byte("value2"))
	if store.Len() != 2 {
		t.Errorf("expected 2, got %d", store.Len())
	}

	store.Delete("key1")
	if store.Len() != 1 {
		t.Errorf("expected 1 after delete, got %d", store.Len())
	}
}

func TestAOFStoreRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-recovery-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create store and add data
	store1, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	store1.Put("key1", []byte("value1"))
	store1.Put("key2", []byte("value2"))
	store1.Put("key1", []byte("value1-updated"))
	store1.Delete("key2")
	store1.Close()

	// Reopen store and verify recovery
	store2, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	val, ok := store2.Get("key1")
	if !ok {
		t.Fatal("key1 not found after recovery")
	}
	if string(val) != "value1-updated" {
		t.Errorf("expected 'value1-updated', got '%s'", string(val))
	}

	_, ok = store2.Get("key2")
	if ok {
		t.Error("key2 should not exist after recovery (was deleted)")
	}

	if store2.Len() != 1 {
		t.Errorf("expected 1 key after recovery, got %d", store2.Len())
	}
}

func TestAOFStoreRecoveredKeys(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-recovered-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create store and add data
	store1, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	store1.Put("key1", []byte("value1"))
	store1.Put("key2", []byte("value2"))
	store1.Put("key3", []byte("value3"))
	store1.Close()

	// Reopen store
	store2, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	if store2.RecoveredKeys() != 3 {
		t.Errorf("expected 3 recovered keys, got %d", store2.RecoveredKeys())
	}
}

func TestAOFStoreOverwrite(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	store.Put("key1", []byte("value1"))
	store.Put("key1", []byte("value2"))

	val, ok := store.Get("key1")
	if !ok {
		t.Fatal("Get returned false")
	}
	if string(val) != "value2" {
		t.Errorf("expected 'value2', got '%s'", string(val))
	}

	if store.Len() != 1 {
		t.Errorf("expected 1 key, got %d", store.Len())
	}
}

func TestAOFStorePersistence(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-persistence-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create store and add data
	store, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	store.Put("key1", []byte("value1"))
	store.Close()

	// Verify file exists and has content
	info, err := os.Stat(filePath)
	if err != nil {
		t.Fatalf("AOF file does not exist: %v", err)
	}

	if info.Size() == 0 {
		t.Error("AOF file is empty")
	}
}

func TestAOFStoreEmptyFile(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-empty-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create empty file first
	f, err := os.Create(filePath)
	if err != nil {
		t.Fatalf("failed to create empty file: %v", err)
	}
	f.Close()

	// Open store with empty file
	store, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to open store with empty file: %v", err)
	}
	defer store.Close()

	if store.Len() != 0 {
		t.Errorf("expected 0 keys, got %d", store.Len())
	}
}

func TestAOFStoreBinaryValue(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	binary := []byte{0x00, 0x01, 0x02, 0xFF, 0xFE}
	err := store.Put("binary", binary)
	if err != nil {
		t.Fatalf("Put with binary value failed: %v", err)
	}

	val, ok := store.Get("binary")
	if !ok {
		t.Fatal("Get returned false for key with binary value")
	}
	if len(val) != len(binary) {
		t.Errorf("expected %d bytes, got %d", len(binary), len(val))
	}
	for i, b := range binary {
		if val[i] != b {
			t.Errorf("byte mismatch at index %d: expected %d, got %d", i, b, val[i])
		}
	}
}

func TestAOFStoreBinaryRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-binary-recovery-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")
	binary := []byte{0x00, 0x01, 0x02, 0xFF, 0xFE}

	// Create and close store
	store1, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	store1.Put("binary", binary)
	store1.Close()

	// Reopen and verify
	store2, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	val, ok := store2.Get("binary")
	if !ok {
		t.Fatal("binary key not found after recovery")
	}
	for i, b := range binary {
		if val[i] != b {
			t.Errorf("byte mismatch at index %d after recovery: expected %d, got %d", i, b, val[i])
		}
	}
}

func TestAOFStoreDeleteNonExistent(t *testing.T) {
	store, _, cleanup := createTempAOFStore(t)
	defer cleanup()

	err := store.Delete("nonexistent")
	if err != nil {
		t.Fatalf("Delete of non-existent key failed: %v", err)
	}
}

func TestAOFStoreMultipleOperations(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "aof-multi-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	filePath := filepath.Join(tmpDir, "test.aof")

	// Create store and perform multiple operations
	store1, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	store1.Put("a", []byte("1"))
	store1.Put("b", []byte("2"))
	store1.Put("c", []byte("3"))
	store1.Delete("b")
	store1.Put("a", []byte("updated"))
	store1.Put("d", []byte("4"))
	store1.Delete("c")
	store1.Close()

	// Reopen and verify final state
	store2, err := NewAOFStore(filePath)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	// Should have: a=updated, d=4
	if store2.Len() != 2 {
		t.Errorf("expected 2 keys, got %d", store2.Len())
	}

	val, ok := store2.Get("a")
	if !ok || string(val) != "updated" {
		t.Errorf("expected a=updated, got %v", string(val))
	}

	_, ok = store2.Get("b")
	if ok {
		t.Error("b should be deleted")
	}

	_, ok = store2.Get("c")
	if ok {
		t.Error("c should be deleted")
	}

	val, ok = store2.Get("d")
	if !ok || string(val) != "4" {
		t.Errorf("expected d=4, got %v", string(val))
	}
}
