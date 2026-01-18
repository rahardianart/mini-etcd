# WatchHub Implementation Design

## Overview

The Watch mechanism enables clients to subscribe to key changes and receive real-time notifications. Instead of polling, clients maintain a persistent connection and receive pushed updates when keys are modified.

## Problem Statement

```
Traditional Polling:              Watch Pattern:
┌────────┐    GET /key           ┌────────┐
│ Client │───────────────►       │ Client │──── Subscribe ────►┌────────┐
│        │◄───────────────       │        │                    │ Server │
│        │    (repeat)           │        │◄─── Event 1 ───────│        │
│        │───────────────►       │        │◄─── Event 2 ───────│        │
│        │◄───────────────       │        │◄─── Event 3 ───────│        │
└────────┘                       └────────┘                    └────────┘
  (wasteful, latency)              (efficient, real-time)
```

**Issues with polling:**
- Wastes bandwidth with repeated requests
- Introduces latency between change and detection
- Server load increases with number of clients
- Difficult to scale

**Watch pattern benefits:**
- Real-time updates pushed instantly
- Efficient use of connections
- Scales better with many clients
- Supports replay from specific revision

---

## Design Pattern: Observer/Pub-Sub

The implementation uses the **Observer Pattern** (Publish-Subscribe):

```
┌─────────────────────────────────────────────────────────────────┐
│                      Observer Pattern                            │
│                                                                  │
│   Subject (WatchHub)              Observers (Watchers)          │
│   ┌─────────────────┐            ┌──────────────┐               │
│   │                 │            │  Watcher 1   │ watching /foo │
│   │  - subscribers  │───────────►│  eventCh     │               │
│   │  - Notify()     │            └──────────────┘               │
│   │  - Subscribe()  │            ┌──────────────┐               │
│   │  - Unsubscribe()│───────────►│  Watcher 2   │ watching /bar │
│   │                 │            │  eventCh     │               │
│   └─────────────────┘            └──────────────┘               │
│          │                       ┌──────────────┐               │
│          └──────────────────────►│  Watcher 3   │ watching /foo │
│                                  │  eventCh     │               │
│                                  └──────────────┘               │
└─────────────────────────────────────────────────────────────────┘
```

**Pattern Roles:**
| Role | Component | Responsibility |
|------|-----------|----------------|
| Subject | WatchHub | Manages subscriptions, dispatches events |
| Observer | Watcher | Receives events for specific key/prefix |
| Event | WatchEvent | Carries change data (type, key, value) |

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                          WatchHub                                   │
│                                                                     │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │                     Watcher Registry                         │   │
│  │  ┌─────────────────────────────────────────────────────┐    │   │
│  │  │  exactWatchers: map[string]map[int64]*Watcher       │    │   │
│  │  │    "/config/db"    → [watcher1, watcher2]           │    │   │
│  │  │    "/users/alice"  → [watcher3]                     │    │   │
│  │  └─────────────────────────────────────────────────────┘    │   │
│  │  ┌─────────────────────────────────────────────────────┐    │   │
│  │  │  prefixWatchers: map[string]map[int64]*Watcher      │    │   │
│  │  │    "/config/"      → [watcher4, watcher5]           │    │   │
│  │  │    "/users/"       → [watcher6]                     │    │   │
│  │  └─────────────────────────────────────────────────────┘    │   │
│  └─────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  ┌─────────────────┐    ┌─────────────────┐                        │
│  │  Event Buffer   │    │  Notify Loop    │                        │
│  │  (channel)      │───►│  (goroutine)    │───► Dispatch to        │
│  │                 │    │                 │     matching watchers  │
│  └─────────────────┘    └─────────────────┘                        │
│                                                                     │
└────────────────────────────────────────────────────────────────────┘
```

---

## Data Structures

### EventType

```go
type EventType int

const (
    EventPut EventType = iota
    EventDelete
)
```

### WatchEvent

```go
// WatchEvent is sent to watchers when keys change
type WatchEvent struct {
    Type     EventType
    KV       store.KeyValue   // Current value
    PrevKV   *store.KeyValue  // Previous value (nil if new key)
}
```

### Watcher

```go
// Watcher represents a single watch subscription
type Watcher struct {
    ID       int64             // Unique identifier
    Key      string            // Key or prefix to watch
    Prefix   bool              // true = prefix match, false = exact match
    StartRev int64             // Only receive events >= this revision

    eventCh  chan WatchEvent   // Events delivered here
    cancelCh chan struct{}     // Signals cancellation
    hub      *WatchHub         // Back-reference for cleanup
}
```

### WatchHub

```go
// WatchHub manages all watch subscriptions
type WatchHub struct {
    mu             sync.RWMutex
    nextID         int64

    // Exact key watchers: key -> (watcherID -> watcher)
    exactWatchers  map[string]map[int64]*Watcher

    // Prefix watchers: prefix -> (watcherID -> watcher)
    prefixWatchers map[string]map[int64]*Watcher

    // Event input channel
    eventCh        chan WatchEvent

    // Shutdown signal
    closeCh        chan struct{}
}
```

---

## Core Methods

### WatchHub Methods

| Method | Description |
|--------|-------------|
| `NewWatchHub()` | Create hub, start dispatch goroutine |
| `Watch(key, prefix, startRev)` | Create and register a new watcher |
| `Publish(event)` | Send event to dispatch loop |
| `dispatch(event)` | Match and notify relevant watchers |
| `Close()` | Shutdown hub, cleanup all watchers |

### Watcher Methods

| Method | Description |
|--------|-------------|
| `Events()` | Returns read-only event channel |
| `Cancel()` | Unsubscribe and cleanup |

---

## Implementation

### 1. WatchHub Creation

```go
func NewWatchHub() *WatchHub {
    hub := &WatchHub{
        exactWatchers:  make(map[string]map[int64]*Watcher),
        prefixWatchers: make(map[string]map[int64]*Watcher),
        eventCh:        make(chan WatchEvent, 1000),
        closeCh:        make(chan struct{}),
    }
    go hub.run()  // Start dispatch loop
    return hub
}
```

### 2. Watch Registration

```go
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
```

### 3. Event Dispatch Loop

```go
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

func (h *WatchHub) sendEvent(w *Watcher, event WatchEvent) {
    // Skip if event revision < watcher's start revision
    if event.KV.ModRevision < w.StartRev {
        return
    }

    select {
    case w.eventCh <- event:
        // Sent successfully
    default:
        // Buffer full - slow consumer
        // Options: drop event, disconnect client, or block
    }
}
```

### 4. Watcher Cancellation

```go
func (w *Watcher) Cancel() {
    close(w.cancelCh)

    w.hub.mu.Lock()
    defer w.hub.mu.Unlock()

    if w.Prefix {
        if watchers, ok := w.hub.prefixWatchers[w.Key]; ok {
            delete(watchers, w.ID)
            if len(watchers) == 0 {
                delete(w.hub.prefixWatchers, w.Key)
            }
        }
    } else {
        if watchers, ok := w.hub.exactWatchers[w.Key]; ok {
            delete(watchers, w.ID)
            if len(watchers) == 0 {
                delete(w.hub.exactWatchers, w.Key)
            }
        }
    }

    close(w.eventCh)
}

func (w *Watcher) Events() <-chan WatchEvent {
    return w.eventCh
}
```

---

## Integration with MVCCStore

```go
type MVCCStore struct {
    // ... existing fields ...
    watchHub *WatchHub
}

func (m *MVCCStore) SetWatchHub(hub *WatchHub) {
    m.watchHub = hub
}

func (m *MVCCStore) Put(key string, value []byte) error {
    m.mu.Lock()
    defer m.mu.Unlock()

    // Get previous value for PrevKV
    var prevKV *KeyValue
    if existing, ok := m.current[key]; ok {
        prevKV = &existing
    }

    // ... existing put logic ...

    // Notify watchers
    if m.watchHub != nil {
        m.watchHub.Publish(WatchEvent{
            Type:   EventPut,
            KV:     kv,
            PrevKV: prevKV,
        })
    }

    return nil
}

func (m *MVCCStore) Delete(key string) error {
    // Similar: publish EventDelete with PrevKV
}
```

---

## HTTP API: Server-Sent Events

### Endpoint

```
GET /watch/{key}?prefix=true&revision=5
```

### Handler Implementation

```go
func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
    key := strings.TrimPrefix(r.URL.Path, "/watch/")
    prefix := r.URL.Query().Get("prefix") == "true"

    var startRev int64
    if revStr := r.URL.Query().Get("revision"); revStr != "" {
        startRev, _ = strconv.ParseInt(revStr, 10, 64)
    }

    // Set SSE headers
    w.Header().Set("Content-Type", "text/event-stream")
    w.Header().Set("Cache-Control", "no-cache")
    w.Header().Set("Connection", "keep-alive")

    flusher, ok := w.(http.Flusher)
    if !ok {
        http.Error(w, "streaming not supported", 500)
        return
    }

    // Create watcher
    watcher := s.watchHub.Watch(key, prefix, startRev)
    defer watcher.Cancel()

    // Stream events
    for {
        select {
        case event, ok := <-watcher.Events():
            if !ok {
                return
            }
            data, _ := json.Marshal(event)
            fmt.Fprintf(w, "data: %s\n\n", data)
            flusher.Flush()

        case <-r.Context().Done():
            return  // Client disconnected
        }
    }
}
```

### Client Usage

```bash
# Watch exact key
curl -N "http://localhost:8080/watch/config/db"

# Watch prefix
curl -N "http://localhost:8080/watch/config/?prefix=true"

# Watch from specific revision
curl -N "http://localhost:8080/watch/config/db?revision=10"
```

### SSE Response Format

```
data: {"type":0,"kv":{"key":"config/db","value":"...","mod_revision":5}}

data: {"type":0,"kv":{"key":"config/db","value":"...","mod_revision":6}}

data: {"type":1,"kv":{"key":"config/db","value":"","mod_revision":7}}
```

---

## Event Flow

```
Client A: PUT /kv/config/db = "localhost"
              │
              ▼
        ┌───────────┐
        │ MVCCStore │
        │   Put()   │
        └─────┬─────┘
              │ 1. Store value
              │ 2. Publish event
              ▼
        ┌───────────┐
        │ WatchHub  │
        │ Publish() │
        └─────┬─────┘
              │
              ▼
        ┌───────────┐
        │  eventCh  │ (buffered channel)
        └─────┬─────┘
              │
              ▼
        ┌───────────┐
        │   run()   │ (dispatch goroutine)
        │ dispatch()│
        └─────┬─────┘
              │ Match watchers
              ├──────────────────┬──────────────────┐
              ▼                  ▼                  ▼
        ┌──────────┐       ┌──────────┐       ┌──────────┐
        │ Watcher1 │       │ Watcher2 │       │ Watcher3 │
        │/config/db│       │/config/* │       │/users/*  │
        │ (match)  │       │ (match)  │       │ (skip)   │
        └────┬─────┘       └────┬─────┘       └──────────┘
             │                  │
             ▼                  ▼
        Client B            Client C
        (SSE stream)        (SSE stream)
```

---

## File Structure

```
pkg/watch/
├── event.go    # EventType, WatchEvent
├── watcher.go  # Watcher struct and methods
└── hub.go      # WatchHub implementation
```

---

## Edge Cases & Considerations

### 1. Slow Consumers

When a watcher's event channel is full:

```go
select {
case w.eventCh <- event:
    // OK
default:
    // Options:
    // a) Drop event (data loss)
    // b) Block (affects other watchers)
    // c) Disconnect slow client
    // d) Use larger buffer
}
```

### 2. Watch from Revision (History Replay)

To support watching from a past revision, we need to:
1. Query MVCCStore for events between startRev and currentRev
2. Send historical events first
3. Then switch to live events

```go
func (h *WatchHub) Watch(key string, prefix bool, startRev int64) *Watcher {
    w := // ... create watcher

    // Replay history if startRev > 0
    if startRev > 0 {
        go h.replayHistory(w, startRev)
    }

    return w
}
```

### 3. Client Disconnection

Handle via `r.Context().Done()` in HTTP handler.

### 4. Server Shutdown

```go
func (h *WatchHub) Close() {
    close(h.closeCh)  // Stop dispatch loop

    h.mu.Lock()
    defer h.mu.Unlock()

    // Cancel all watchers
    for _, watchers := range h.exactWatchers {
        for _, w := range watchers {
            close(w.eventCh)
        }
    }
    for _, watchers := range h.prefixWatchers {
        for _, w := range watchers {
            close(w.eventCh)
        }
    }
}
```

---

## Testing Plan

1. **Unit Tests**
   - Watch exact key, receive events
   - Watch prefix, receive matching events
   - Cancel watcher, no more events
   - Multiple watchers on same key

2. **Integration Tests**
   - HTTP SSE endpoint
   - Client disconnect handling
   - Watch from revision

3. **Load Tests**
   - Many concurrent watchers
   - High event throughput
   - Slow consumer handling

---

## References

- [etcd Watch API](https://etcd.io/docs/v3.5/learning/api/#watch-api)
- [Server-Sent Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events)
- [Go Concurrency Patterns](https://go.dev/blog/pipelines)
