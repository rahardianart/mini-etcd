package store

import (
	"sort"
	"sync"
	"testing"
)

func TestNewMemoryStore(t *testing.T) {
	s := NewMemoryStore()
	if s == nil {
		t.Fatal("NewMemoryStore returned nil")
	}
	if s.Len() != 0 {
		t.Errorf("expected empty store, got %d keys", s.Len())
	}
}

func TestMemoryStorePutGet(t *testing.T) {
	s := NewMemoryStore()

	err := s.Put("key1", []byte("value1"))
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	val, ok := s.Get("key1")
	if !ok {
		t.Fatal("Get returned false for existing key")
	}
	if string(val) != "value1" {
		t.Errorf("expected 'value1', got '%s'", string(val))
	}
}

func TestMemoryStoreGetNonExistent(t *testing.T) {
	s := NewMemoryStore()

	val, ok := s.Get("nonexistent")
	if ok {
		t.Error("Get returned true for non-existent key")
	}
	if val != nil {
		t.Errorf("expected nil, got %v", val)
	}
}

func TestMemoryStoreDelete(t *testing.T) {
	s := NewMemoryStore()

	s.Put("key1", []byte("value1"))

	err := s.Delete("key1")
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	val, ok := s.Get("key1")
	if ok {
		t.Error("Get returned true for deleted key")
	}
	if val != nil {
		t.Error("expected nil after delete")
	}
}

func TestMemoryStoreDeleteNonExistent(t *testing.T) {
	s := NewMemoryStore()

	err := s.Delete("nonexistent")
	if err != nil {
		t.Fatalf("Delete of non-existent key failed: %v", err)
	}
}

func TestMemoryStoreKeys(t *testing.T) {
	s := NewMemoryStore()

	s.Put("key3", []byte("value3"))
	s.Put("key1", []byte("value1"))
	s.Put("key2", []byte("value2"))

	keys := s.Keys()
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

func TestMemoryStoreLen(t *testing.T) {
	s := NewMemoryStore()

	if s.Len() != 0 {
		t.Errorf("expected 0, got %d", s.Len())
	}

	s.Put("key1", []byte("value1"))
	if s.Len() != 1 {
		t.Errorf("expected 1, got %d", s.Len())
	}

	s.Put("key2", []byte("value2"))
	if s.Len() != 2 {
		t.Errorf("expected 2, got %d", s.Len())
	}

	s.Delete("key1")
	if s.Len() != 1 {
		t.Errorf("expected 1 after delete, got %d", s.Len())
	}
}

func TestMemoryStoreOverwrite(t *testing.T) {
	s := NewMemoryStore()

	s.Put("key1", []byte("value1"))
	s.Put("key1", []byte("value2"))

	val, ok := s.Get("key1")
	if !ok {
		t.Fatal("Get returned false")
	}
	if string(val) != "value2" {
		t.Errorf("expected 'value2', got '%s'", string(val))
	}

	if s.Len() != 1 {
		t.Errorf("expected 1 key, got %d", s.Len())
	}
}

func TestMemoryStoreValueIsolation(t *testing.T) {
	s := NewMemoryStore()

	original := []byte("original")
	s.Put("key1", original)

	// Modify the original slice
	original[0] = 'X'

	// The stored value should not be affected
	val, _ := s.Get("key1")
	if string(val) != "original" {
		t.Errorf("stored value was mutated: got '%s'", string(val))
	}

	// Modify the returned value
	val[0] = 'Y'

	// The stored value should not be affected
	val2, _ := s.Get("key1")
	if string(val2) != "original" {
		t.Errorf("stored value was mutated via returned slice: got '%s'", string(val2))
	}
}

func TestMemoryStoreConcurrency(t *testing.T) {
	s := NewMemoryStore()
	var wg sync.WaitGroup

	// Concurrent writes
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := string(rune('a' + n%26))
			s.Put(key, []byte("value"))
		}(i)
	}

	// Concurrent reads
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := string(rune('a' + n%26))
			s.Get(key)
		}(i)
	}

	wg.Wait()
}

func TestMemoryStoreEmptyValue(t *testing.T) {
	s := NewMemoryStore()

	err := s.Put("key1", []byte{})
	if err != nil {
		t.Fatalf("Put with empty value failed: %v", err)
	}

	val, ok := s.Get("key1")
	if !ok {
		t.Fatal("Get returned false for key with empty value")
	}
	if len(val) != 0 {
		t.Errorf("expected empty value, got %v", val)
	}
}

func TestMemoryStoreBinaryValue(t *testing.T) {
	s := NewMemoryStore()

	binary := []byte{0x00, 0x01, 0x02, 0xFF, 0xFE}
	err := s.Put("binary", binary)
	if err != nil {
		t.Fatalf("Put with binary value failed: %v", err)
	}

	val, ok := s.Get("binary")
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
