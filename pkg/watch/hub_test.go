package watch

import (
	"sync"
	"testing"
	"time"

	"github.com/rahardianart/mini-etcd/pkg/store"
)

func TestNewWatchHub(t *testing.T) {
	hub := NewWatchHub()
	if hub == nil {
		t.Fatal("NewWatchHub returned nil")
	}
	defer hub.Close()

	if hub.WatcherCount() != 0 {
		t.Errorf("expected 0 watchers, got %d", hub.WatcherCount())
	}
}

func TestWatchExactKey(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)
	if w == nil {
		t.Fatal("Watch returned nil")
	}

	if hub.WatcherCount() != 1 {
		t.Errorf("expected 1 watcher, got %d", hub.WatcherCount())
	}

	if w.Key != "key1" {
		t.Errorf("expected key 'key1', got '%s'", w.Key)
	}

	if w.Prefix {
		t.Error("expected Prefix to be false")
	}
}

func TestWatchPrefix(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("prefix/", true, 0)
	if w == nil {
		t.Fatal("Watch returned nil")
	}

	if hub.WatcherCount() != 1 {
		t.Errorf("expected 1 watcher, got %d", hub.WatcherCount())
	}

	if w.Key != "prefix/" {
		t.Errorf("expected key 'prefix/', got '%s'", w.Key)
	}

	if !w.Prefix {
		t.Error("expected Prefix to be true")
	}
}

func TestPublishPutEvent(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)

	kv := store.KeyValue{
		Key:            "key1",
		Value:          []byte("value1"),
		CreateRevision: 1,
		ModRevision:    1,
		Version:        1,
	}

	hub.Publish(store.PutEvent{KV: kv, PrevKV: nil})

	select {
	case event := <-w.Events():
		if event.Type != EventPut {
			t.Errorf("expected EventPut, got %v", event.Type)
		}
		if event.KV.Key != "key1" {
			t.Errorf("expected key 'key1', got '%s'", event.KV.Key)
		}
		if string(event.KV.Value) != "value1" {
			t.Errorf("expected value 'value1', got '%s'", string(event.KV.Value))
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}
}

func TestPublishDeleteEvent(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)

	prevKV := store.KeyValue{
		Key:            "key1",
		Value:          []byte("old-value"),
		CreateRevision: 1,
		ModRevision:    1,
		Version:        1,
	}

	hub.Publish(store.DeleteEvent{Key: "key1", PrevKV: prevKV})

	select {
	case event := <-w.Events():
		if event.Type != EventDelete {
			t.Errorf("expected EventDelete, got %v", event.Type)
		}
		if event.KV.Key != "key1" {
			t.Errorf("expected key 'key1', got '%s'", event.KV.Key)
		}
		if event.PrevKV == nil {
			t.Error("expected PrevKV to be set")
		} else if string(event.PrevKV.Value) != "old-value" {
			t.Errorf("expected prev value 'old-value', got '%s'", string(event.PrevKV.Value))
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}
}

func TestPublishWatchEvent(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)

	event := WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key1",
			Value:       []byte("value1"),
			ModRevision: 1,
		},
	}

	hub.Publish(event)

	select {
	case received := <-w.Events():
		if received.Type != EventPut {
			t.Errorf("expected EventPut, got %v", received.Type)
		}
		if received.KV.Key != "key1" {
			t.Errorf("expected key 'key1', got '%s'", received.KV.Key)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}
}

func TestPrefixWatch(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("users/", true, 0)

	// This should match the prefix
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "users/alice",
			Value:       []byte("alice-data"),
			ModRevision: 1,
		},
	})

	select {
	case event := <-w.Events():
		if event.KV.Key != "users/alice" {
			t.Errorf("expected key 'users/alice', got '%s'", event.KV.Key)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}

	// This should also match
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "users/bob",
			Value:       []byte("bob-data"),
			ModRevision: 2,
		},
	})

	select {
	case event := <-w.Events():
		if event.KV.Key != "users/bob" {
			t.Errorf("expected key 'users/bob', got '%s'", event.KV.Key)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}
}

func TestPrefixWatchNoMatch(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("users/", true, 0)

	// This should NOT match the prefix
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "config/setting",
			Value:       []byte("value"),
			ModRevision: 1,
		},
	})

	select {
	case event := <-w.Events():
		t.Errorf("unexpected event received: %v", event)
	case <-time.After(50 * time.Millisecond):
		// Expected - no event should be received
	}
}

func TestExactKeyNoMatch(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)

	// This should NOT match
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key2",
			Value:       []byte("value"),
			ModRevision: 1,
		},
	})

	select {
	case event := <-w.Events():
		t.Errorf("unexpected event received: %v", event)
	case <-time.After(50 * time.Millisecond):
		// Expected - no event should be received
	}
}

func TestWatcherCancel(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)

	if hub.WatcherCount() != 1 {
		t.Errorf("expected 1 watcher, got %d", hub.WatcherCount())
	}

	w.Cancel()

	// Give time for cleanup
	time.Sleep(10 * time.Millisecond)

	if hub.WatcherCount() != 0 {
		t.Errorf("expected 0 watchers after cancel, got %d", hub.WatcherCount())
	}

	if !w.IsCancelled() {
		t.Error("expected watcher to be cancelled")
	}
}

func TestWatcherCancelTwice(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key1", false, 0)
	w.Cancel()
	w.Cancel() // Should not panic
}

func TestStartRevisionFilter(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	// Create watcher that only wants events from revision 5 onwards
	w := hub.Watch("key1", false, 5)

	// Event with revision 3 should be skipped
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key1",
			Value:       []byte("old-value"),
			ModRevision: 3,
		},
	})

	select {
	case event := <-w.Events():
		t.Errorf("unexpected event received with rev < startRev: %v", event)
	case <-time.After(50 * time.Millisecond):
		// Expected
	}

	// Event with revision 5 should be received
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key1",
			Value:       []byte("new-value"),
			ModRevision: 5,
		},
	})

	select {
	case event := <-w.Events():
		if event.KV.ModRevision != 5 {
			t.Errorf("expected revision 5, got %d", event.KV.ModRevision)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timed out waiting for event")
	}
}

func TestMultipleWatchers(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w1 := hub.Watch("key1", false, 0)
	w2 := hub.Watch("key1", false, 0)
	w3 := hub.Watch("other", false, 0)

	if hub.WatcherCount() != 3 {
		t.Errorf("expected 3 watchers, got %d", hub.WatcherCount())
	}

	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key1",
			Value:       []byte("value"),
			ModRevision: 1,
		},
	})

	// w1 and w2 should receive the event
	for _, w := range []*Watcher{w1, w2} {
		select {
		case event := <-w.Events():
			if event.KV.Key != "key1" {
				t.Errorf("expected key 'key1', got '%s'", event.KV.Key)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("timed out waiting for event")
		}
	}

	// w3 should NOT receive the event
	select {
	case event := <-w3.Events():
		t.Errorf("unexpected event for w3: %v", event)
	case <-time.After(50 * time.Millisecond):
		// Expected
	}
}

func TestHubClose(t *testing.T) {
	hub := NewWatchHub()

	w1 := hub.Watch("key1", false, 0)
	w2 := hub.Watch("prefix/", true, 0)

	hub.Close()
	hub.Close() // Double close should not panic

	// Events should not be sent after close
	hub.Publish(WatchEvent{
		Type: EventPut,
		KV: store.KeyValue{
			Key:         "key1",
			Value:       []byte("value"),
			ModRevision: 1,
		},
	})

	select {
	case _, ok := <-w1.Events():
		if ok {
			t.Error("expected channel to be closed")
		}
	case <-time.After(50 * time.Millisecond):
		// Channel may be closed, which is fine
	}

	select {
	case _, ok := <-w2.Events():
		if ok {
			t.Error("expected channel to be closed")
		}
	case <-time.After(50 * time.Millisecond):
		// Channel may be closed, which is fine
	}
}

func TestConcurrentWatchers(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	var wg sync.WaitGroup
	numWatchers := 100

	// Create watchers concurrently
	watchers := make([]*Watcher, numWatchers)
	for i := 0; i < numWatchers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			watchers[idx] = hub.Watch("key", false, 0)
		}(i)
	}
	wg.Wait()

	if hub.WatcherCount() != numWatchers {
		t.Errorf("expected %d watchers, got %d", numWatchers, hub.WatcherCount())
	}

	// Cancel watchers concurrently
	for i := 0; i < numWatchers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			watchers[idx].Cancel()
		}(i)
	}
	wg.Wait()

	// Give time for cleanup
	time.Sleep(50 * time.Millisecond)

	if hub.WatcherCount() != 0 {
		t.Errorf("expected 0 watchers, got %d", hub.WatcherCount())
	}
}

func TestEventTypeString(t *testing.T) {
	tests := []struct {
		eventType EventType
		expected  string
	}{
		{EventPut, "PUT"},
		{EventDelete, "DELETE"},
		{EventType(99), "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			if got := tt.eventType.String(); got != tt.expected {
				t.Errorf("expected %s, got %s", tt.expected, got)
			}
		})
	}
}

func TestPublishUnknownEventType(t *testing.T) {
	hub := NewWatchHub()
	defer hub.Close()

	w := hub.Watch("key", false, 0)

	// Publish an unknown type - should be ignored
	hub.Publish("invalid event type")

	select {
	case event := <-w.Events():
		t.Errorf("unexpected event: %v", event)
	case <-time.After(50 * time.Millisecond):
		// Expected - unknown event types should be dropped
	}
}
