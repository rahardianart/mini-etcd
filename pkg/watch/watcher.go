package watch

// Watcher represents a single watch subscription
type Watcher struct {
	ID       int64
	Key      string
	Prefix   bool
	StartRev int64

	eventCh  chan WatchEvent
	cancelCh chan struct{}
	hub      *WatchHub
}

// Events returns a read-only channel for receiving watch events
func (w *Watcher) Events() <-chan WatchEvent {
	return w.eventCh
}

// Cancel unsubscribes the watcher and cleans up resources
func (w *Watcher) Cancel() {
	select {
	case <-w.cancelCh:
		// Already cancelled
		return
	default:
		close(w.cancelCh)
	}

	w.hub.unregister(w)
}

// IsCancelled returns true if the watcher has been cancelled
func (w *Watcher) IsCancelled() bool {
	select {
	case <-w.cancelCh:
		return true
	default:
		return false
	}
}
