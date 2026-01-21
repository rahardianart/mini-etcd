package watch

import "github.com/rahardianart/mini-etcd/pkg/store"

// EventType represents the type of watch event
type EventType int

const (
	EventPut EventType = iota
	EventDelete
)

// String returns the string representation of EventType
func (e EventType) String() string {
	switch e {
	case EventPut:
		return "PUT"
	case EventDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// WatchEvent represents a change notification sent to watchers
type WatchEvent struct {
	Type   EventType       `json:"type"`
	KV     store.KeyValue  `json:"kv"`
	PrevKV *store.KeyValue `json:"prev_kv,omitempty"`
}
