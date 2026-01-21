package watch

import (
	"strings"
	"sync"

	"github.com/rahardianart/mini-etcd/pkg/store"
)

// WatchHub manages all watch subscriptions
type WatchHub struct {
	mu     sync.RWMutex
	nextID int64

	// Exact key watchers: key -> (watcherID -> watcher)
	exactWatchers map[string]map[int64]*Watcher

	// Prefix watchers: prefix -> (watcherID -> watcher)
	prefixWatchers map[string]map[int64]*Watcher

	// Event input channel
	eventCh chan WatchEvent

	// Shutdown signal
	closeCh chan struct{}
	closed  bool
}

// NewWatchHub creates a new WatchHub and starts the dispatch loop
func NewWatchHub() *WatchHub {
	hub := &WatchHub{
		exactWatchers:  make(map[string]map[int64]*Watcher),
		prefixWatchers: make(map[string]map[int64]*Watcher),
		eventCh:        make(chan WatchEvent, 1000),
		closeCh:        make(chan struct{}),
	}
	go hub.run()
	return hub
}

// Watch creates a new watcher for the given key or prefix
func (h *WatchHub) Watch(key string, prefix bool, startRev int64) *Watcher {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.nextID++
	w := &Watcher{
		ID:       h.nextID,
		Key:      key,
		Prefix:   prefix,
		StartRev: startRev,
		eventCh:  make(chan WatchEvent, 100),
		cancelCh: make(chan struct{}),
		hub:      h,
	}

	if prefix {
		if h.prefixWatchers[key] == nil {
			h.prefixWatchers[key] = make(map[int64]*Watcher)
		}
		h.prefixWatchers[key][w.ID] = w
	} else {
		if h.exactWatchers[key] == nil {
			h.exactWatchers[key] = make(map[int64]*Watcher)
		}
		h.exactWatchers[key][w.ID] = w
	}

	return w
}

// Publish sends an event to the dispatch loop
// Accepts store.PutEvent, store.DeleteEvent, or WatchEvent
func (h *WatchHub) Publish(event interface{}) {
	var watchEvent WatchEvent

	switch e := event.(type) {
	case store.PutEvent:
		watchEvent = WatchEvent{
			Type:   EventPut,
			KV:     e.KV,
			PrevKV: e.PrevKV,
		}
	case store.DeleteEvent:
		watchEvent = WatchEvent{
			Type:   EventDelete,
			KV:     store.KeyValue{Key: e.Key},
			PrevKV: &e.PrevKV,
		}
	case WatchEvent:
		watchEvent = e
	default:
		return // Unknown event type
	}

	select {
	case h.eventCh <- watchEvent:
	case <-h.closeCh:
		// Hub is closed, drop the event
	}
}

// unregister removes a watcher from the hub
func (h *WatchHub) unregister(w *Watcher) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if w.Prefix {
		if watchers, ok := h.prefixWatchers[w.Key]; ok {
			delete(watchers, w.ID)
			if len(watchers) == 0 {
				delete(h.prefixWatchers, w.Key)
			}
		}
	} else {
		if watchers, ok := h.exactWatchers[w.Key]; ok {
			delete(watchers, w.ID)
			if len(watchers) == 0 {
				delete(h.exactWatchers, w.Key)
			}
		}
	}

	// Close the event channel
	close(w.eventCh)
}

// run is the main dispatch loop
func (h *WatchHub) run() {
	for {
		select {
		case event := <-h.eventCh:
			h.dispatch(event)
		case <-h.closeCh:
			return
		}
	}
}

// dispatch sends an event to all matching watchers
func (h *WatchHub) dispatch(event WatchEvent) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	key := event.KV.Key

	// 1. Notify exact key watchers
	if watchers, ok := h.exactWatchers[key]; ok {
		for _, w := range watchers {
			h.sendEvent(w, event)
		}
	}

	// 2. Notify prefix watchers
	for prefix, watchers := range h.prefixWatchers {
		if strings.HasPrefix(key, prefix) {
			for _, w := range watchers {
				h.sendEvent(w, event)
			}
		}
	}
}

// sendEvent sends an event to a single watcher
func (h *WatchHub) sendEvent(w *Watcher, event WatchEvent) {
	// Skip if event revision < watcher's start revision
	if w.StartRev > 0 && event.KV.ModRevision < w.StartRev {
		return
	}

	// Check if watcher is cancelled
	select {
	case <-w.cancelCh:
		return
	default:
	}

	// Try to send event (non-blocking)
	select {
	case w.eventCh <- event:
		// Sent successfully
	default:
		// Buffer full - event dropped for slow consumer
		// In production, you might want to disconnect the client
	}
}

// Close shuts down the WatchHub and all watchers
func (h *WatchHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}
	h.closed = true
	close(h.closeCh)

	// Close all watcher event channels
	for _, watchers := range h.exactWatchers {
		for _, w := range watchers {
			select {
			case <-w.cancelCh:
			default:
				close(w.cancelCh)
			}
			close(w.eventCh)
		}
	}
	for _, watchers := range h.prefixWatchers {
		for _, w := range watchers {
			select {
			case <-w.cancelCh:
			default:
				close(w.cancelCh)
			}
			close(w.eventCh)
		}
	}

	h.exactWatchers = make(map[string]map[int64]*Watcher)
	h.prefixWatchers = make(map[string]map[int64]*Watcher)
}

// WatcherCount returns the total number of active watchers
func (h *WatchHub) WatcherCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	count := 0
	for _, watchers := range h.exactWatchers {
		count += len(watchers)
	}
	for _, watchers := range h.prefixWatchers {
		count += len(watchers)
	}
	return count
}
