# Mini-etcd: Building a Distributed Key-Value Store

A learning project to understand distributed systems by building a simplified version of etcd.

## What is etcd?

etcd is a distributed, reliable key-value store used for:
- **Configuration management** - storing app configs across a cluster
- **Service discovery** - tracking which services are available
- **Distributed coordination** - leader election, distributed locks
- **Kubernetes' brain** - stores all cluster state

## Core Concepts

```
┌─────────────────────────────────────────────────────────────────┐
│                        etcd Core Concepts                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  1. RAFT CONSENSUS          2. WRITE-AHEAD LOG (WAL)            │
│  ┌─────────┐                ┌──────────────────────┐            │
│  │ Leader  │◄──────────────►│ Log Entry 1          │            │
│  └────┬────┘                │ Log Entry 2          │            │
│       │ replicates          │ Log Entry 3          │            │
│  ┌────┴────┐                │ ...                  │            │
│  │Followers│                └──────────────────────┘            │
│  └─────────┘                                                    │
│                                                                  │
│  3. KEY-VALUE STORE         4. WATCH MECHANISM                  │
│  ┌──────────────────┐       ┌──────────────────────┐            │
│  │ /config/db/host  │       │ Client subscribes to │            │
│  │ /config/db/port  │       │ key changes and gets │            │
│  │ /services/api/1  │       │ real-time updates    │            │
│  └──────────────────┘       └──────────────────────┘            │
│                                                                  │
│  5. MVCC (Multi-Version Concurrency Control)                    │
│  ┌──────────────────────────────────────────────┐               │
│  │ key: /foo  revision: 1  value: "bar"         │               │
│  │ key: /foo  revision: 2  value: "baz"         │               │
│  │ (keeps history, enables point-in-time reads) │               │
│  └──────────────────────────────────────────────┘               │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## System Architecture

### System Context Diagram

```
                              ┌─────────────────────┐
                              │      Clients        │
                              │  (Your Apps/CLI)    │
                              └──────────┬──────────┘
                                         │ gRPC/HTTP
                                         ▼
         ┌───────────────────────────────────────────────────────┐
         │                    Mini-etcd Cluster                   │
         │  ┌─────────┐      ┌─────────┐      ┌─────────┐        │
         │  │ Node 1  │◄────►│ Node 2  │◄────►│ Node 3  │        │
         │  │(Leader) │      │(Follower│      │(Follower│        │
         │  └─────────┘      └─────────┘      └─────────┘        │
         │       │                │                │              │
         │       ▼                ▼                ▼              │
         │  ┌─────────┐      ┌─────────┐      ┌─────────┐        │
         │  │   WAL   │      │   WAL   │      │   WAL   │        │
         │  │ + Store │      │ + Store │      │ + Store │        │
         │  └─────────┘      └─────────┘      └─────────┘        │
         └───────────────────────────────────────────────────────┘
```

### Component Diagram

```
┌────────────────────────────────────────────────────────────────────┐
│                         Mini-etcd Node                              │
│                                                                     │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐        │
│  │   HTTP/gRPC  │     │   Raft       │     │   Storage    │        │
│  │   Server     │────►│   Module     │────►│   Engine     │        │
│  └──────────────┘     └──────────────┘     └──────────────┘        │
│         │                    │                    │                 │
│         │                    │                    │                 │
│         ▼                    ▼                    ▼                 │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐        │
│  │   KV API     │     │   Raft RPC   │     │     WAL      │        │
│  │   Handler    │     │   Transport  │     │   (Append)   │        │
│  └──────────────┘     └──────────────┘     └──────────────┘        │
│         │                                        │                  │
│         │                                        │                  │
│         ▼                                        ▼                  │
│  ┌──────────────┐                         ┌──────────────┐          │
│  │   Watch      │                         │   BoltDB/    │          │
│  │   Hub        │                         │   In-Memory  │          │
│  └──────────────┘                         └──────────────┘          │
│                                                                     │
└────────────────────────────────────────────────────────────────────┘
```

---

## Core Components

### 1. Raft Consensus Module

This is the heart of etcd. Raft ensures all nodes agree on data.

```
┌─────────────────────────────────────────────────────────────┐
│                      Raft State Machine                      │
│                                                              │
│   States:  FOLLOWER ──────► CANDIDATE ──────► LEADER        │
│               ▲                                   │          │
│               └───────────────────────────────────┘          │
│                      (loses election/heartbeat)             │
│                                                              │
│   Key Concepts:                                              │
│   • Term: Logical clock (election epoch)                    │
│   • Log: Ordered sequence of commands                       │
│   • Commit Index: Highest log entry known to be committed   │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

**Data Structures:**

```go
type RaftNode struct {
    // Persistent state
    currentTerm int64
    votedFor    string
    log         []LogEntry

    // Volatile state
    state       NodeState  // Follower, Candidate, Leader
    commitIndex int64
    lastApplied int64

    // Leader-only state
    nextIndex   map[string]int64   // for each follower
    matchIndex  map[string]int64   // for each follower

    // Channels
    applyCh     chan LogEntry      // committed entries to apply

    // Timers
    electionTimer  *time.Timer
    heartbeatTimer *time.Timer
}

type LogEntry struct {
    Term    int64
    Index   int64
    Command Command  // PUT, DELETE, etc.
}

// Core Raft RPCs
type AppendEntriesRequest struct {
    Term         int64
    LeaderID     string
    PrevLogIndex int64
    PrevLogTerm  int64
    Entries      []LogEntry
    LeaderCommit int64
}

type RequestVoteRequest struct {
    Term         int64
    CandidateID  string
    LastLogIndex int64
    LastLogTerm  int64
}
```

### 2. Write-Ahead Log (WAL)

Ensures durability - writes are persisted before being acknowledged.

```go
type WAL struct {
    file     *os.File
    encoder  *gob.Encoder
    mu       sync.Mutex
}

type WALEntry struct {
    Index   int64
    Term    int64
    Type    EntryType  // Normal, Config, Snapshot
    Data    []byte
    CRC     uint32     // Checksum for integrity
}

func (w *WAL) Append(entry WALEntry) error {
    w.mu.Lock()
    defer w.mu.Unlock()

    // 1. Encode entry
    // 2. Write to file
    // 3. Sync to disk (fsync)
    return w.file.Sync()
}

func (w *WAL) Recover() ([]WALEntry, error) {
    // Read all entries from disk on startup
    // Verify CRCs
    // Return valid entries
}
```

### 3. Key-Value Store with MVCC

```
┌────────────────────────────────────────────────────────────┐
│                    MVCC Storage Model                       │
│                                                             │
│   Revision: Global counter incremented on each write        │
│                                                             │
│   Key Index:                                                │
│   ┌─────────────────────────────────────────────┐          │
│   │  Key: "/config/db"                          │          │
│   │  Revisions: [1, 5, 12]  ──► points to data  │          │
│   └─────────────────────────────────────────────┘          │
│                                                             │
│   Revision Store:                                           │
│   ┌─────────────────────────────────────────────┐          │
│   │  Rev 1:  {key: "/config/db", value: "v1"}   │          │
│   │  Rev 5:  {key: "/config/db", value: "v2"}   │          │
│   │  Rev 12: {key: "/config/db", value: "v3"}   │          │
│   └─────────────────────────────────────────────┘          │
│                                                             │
└────────────────────────────────────────────────────────────┘
```

```go
type MVCCStore struct {
    mu       sync.RWMutex
    revision int64

    // Key -> list of revisions where this key was modified
    keyIndex map[string][]int64

    // Revision -> KeyValue
    revisions map[int64]KeyValue

    // For range queries: B-tree index
    tree *btree.BTree
}

type KeyValue struct {
    Key            string
    Value          []byte
    CreateRevision int64
    ModRevision    int64
    Version        int64  // number of modifications
    Lease          int64  // optional TTL lease
}

func (s *MVCCStore) Put(key string, value []byte) (revision int64) {
    s.mu.Lock()
    defer s.mu.Unlock()

    s.revision++
    kv := KeyValue{
        Key:         key,
        Value:       value,
        ModRevision: s.revision,
        // ...
    }

    s.revisions[s.revision] = kv
    s.keyIndex[key] = append(s.keyIndex[key], s.revision)

    return s.revision
}

func (s *MVCCStore) Get(key string, revision int64) (KeyValue, bool) {
    // If revision specified, get that specific version
    // Otherwise, get latest
}

func (s *MVCCStore) Range(start, end string, revision int64) []KeyValue {
    // Return all keys in range [start, end) at given revision
}
```

### 4. Watch Mechanism

Real-time notifications when keys change.

```go
type WatchHub struct {
    mu       sync.RWMutex
    watchers map[string][]*Watcher  // key prefix -> watchers
    eventCh  chan WatchEvent
}

type Watcher struct {
    id        int64
    key       string
    prefix    bool     // watch prefix or exact key
    revision  int64    // start watching from this revision
    eventCh   chan WatchEvent
    cancelCh  chan struct{}
}

type WatchEvent struct {
    Type     EventType  // PUT, DELETE
    KV       KeyValue
    PrevKV   *KeyValue  // previous value (optional)
}

func (h *WatchHub) Watch(key string, prefix bool, startRev int64) *Watcher {
    w := &Watcher{
        key:      key,
        prefix:   prefix,
        revision: startRev,
        eventCh:  make(chan WatchEvent, 100),
    }

    h.mu.Lock()
    h.watchers[key] = append(h.watchers[key], w)
    h.mu.Unlock()

    return w
}

func (h *WatchHub) Notify(event WatchEvent) {
    h.mu.RLock()
    defer h.mu.RUnlock()

    for prefix, watchers := range h.watchers {
        if strings.HasPrefix(event.KV.Key, prefix) {
            for _, w := range watchers {
                select {
                case w.eventCh <- event:
                default:
                    // Buffer full, handle backpressure
                }
            }
        }
    }
}
```

### 5. HTTP/gRPC API

```go
// Simple HTTP API (for learning, real etcd uses gRPC)
type Server struct {
    raft  *RaftNode
    store *MVCCStore
    watch *WatchHub
}

// PUT /v1/kv/{key}
func (s *Server) Put(w http.ResponseWriter, r *http.Request) {
    key := mux.Vars(r)["key"]
    value, _ := io.ReadAll(r.Body)

    // 1. Propose to Raft
    cmd := Command{Type: CmdPut, Key: key, Value: value}
    result := s.raft.Propose(cmd)

    // 2. Wait for commit
    if result.Err != nil {
        http.Error(w, result.Err.Error(), 500)
        return
    }

    // 3. Return revision
    json.NewEncoder(w).Encode(map[string]int64{
        "revision": result.Revision,
    })
}

// GET /v1/kv/{key}
func (s *Server) Get(w http.ResponseWriter, r *http.Request) {
    key := mux.Vars(r)["key"]
    kv, found := s.store.Get(key, 0)
    // ...
}

// GET /v1/watch/{key}  (Server-Sent Events)
func (s *Server) Watch(w http.ResponseWriter, r *http.Request) {
    key := mux.Vars(r)["key"]
    watcher := s.watch.Watch(key, true, 0)

    flusher := w.(http.Flusher)
    for event := range watcher.eventCh {
        fmt.Fprintf(w, "data: %s\n\n", toJSON(event))
        flusher.Flush()
    }
}
```

---

## Data Model

```
┌─────────────────────────────────────────────────────────────┐
│                      Data Structures                         │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  WAL Entry (on disk):                                        │
│  ┌────────┬───────┬──────┬────────────┬─────┐               │
│  │ Index  │ Term  │ Type │    Data    │ CRC │               │
│  │ int64  │ int64 │ byte │   []byte   │ u32 │               │
│  └────────┴───────┴──────┴────────────┴─────┘               │
│                                                              │
│  Key-Value (in memory/BoltDB):                               │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ Key             string                                │   │
│  │ Value           []byte                                │   │
│  │ CreateRevision  int64   (revision when created)       │   │
│  │ ModRevision     int64   (revision of last mod)        │   │
│  │ Version         int64   (number of modifications)     │   │
│  │ Lease           int64   (TTL lease ID, 0 = none)      │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                              │
│  Raft Log Entry:                                             │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ Index   int64                                         │   │
│  │ Term    int64                                         │   │
│  │ Command {Type: PUT|DELETE, Key: string, Value: []byte}│   │
│  └──────────────────────────────────────────────────────┘   │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

---

## Technology Stack

| Component | Recommendation | Rationale |
|-----------|---------------|-----------|
| **Language** | Go | etcd is in Go; great for concurrency |
| **Raft Library** | `hashicorp/raft` or from scratch | hashicorp/raft is battle-tested; building from scratch is educational |
| **Storage** | BoltDB or BadgerDB | BoltDB is what etcd uses; simple embedded DB |
| **RPC** | gRPC or HTTP | gRPC for production; HTTP for simplicity |
| **Serialization** | Protocol Buffers or JSON | Protobuf for efficiency; JSON for debugging |

---

## Implementation Phases

### Phase 1: Single-Node KV Store ✅ COMPLETE
- [x] Basic HTTP server (GET, PUT, DELETE)
- [x] In-memory key-value store
- [x] Simple persistence (append-only file)

#### Phase 1 Implementation Details

**Files Created:**
```
cmd/server/main.go      # Entry point with graceful shutdown
pkg/store/store.go      # Store interface + MemoryStore implementation
pkg/store/aof.go        # AOFStore with append-only file persistence
pkg/server/http.go      # HTTP API handlers
```

**Architecture:**
```
┌──────────────────────────────────────────────────────────┐
│                    Phase 1 Architecture                   │
│                                                           │
│  ┌─────────────┐     ┌─────────────┐     ┌────────────┐  │
│  │   HTTP      │────►│  AOFStore   │────►│ MemoryStore│  │
│  │   Server    │     │ (Persistence)│     │  (Data)    │  │
│  └─────────────┘     └──────┬──────┘     └────────────┘  │
│                             │                             │
│                             ▼                             │
│                      ┌────────────┐                       │
│                      │ AOF File   │                       │
│                      │ (on disk)  │                       │
│                      └────────────┘                       │
└──────────────────────────────────────────────────────────┘
```

**Key Design Decisions:**

1. **Store Interface** - Allows swapping implementations (memory, AOF, future MVCC)
   ```go
   type Store interface {
       Get(key string) ([]byte, bool)
       Put(key string, value []byte) error
       Delete(key string) error
       Keys() []string
   }
   ```

2. **AOF Persistence** - Write-ahead logging pattern
   - Operations logged as JSON lines for human readability/debugging
   - `fsync()` called after each write for durability
   - Recovery replays log on startup

3. **Thread Safety** - `sync.RWMutex` for concurrent access
   - Read operations use `RLock()` (multiple readers)
   - Write operations use `Lock()` (exclusive)

4. **Value Copying** - Defensive copies prevent external mutation

**API Endpoints:**

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check |
| GET | `/kv` | List all keys |
| GET | `/kv/{key}` | Get value by key |
| PUT | `/kv/{key}` | Set key-value pair |
| DELETE | `/kv/{key}` | Delete key |

**Usage Examples:**

```bash
# Start the server
go run cmd/server/main.go --port 8080 --data-dir ./data

# Set a value
curl -X PUT http://localhost:8080/kv/mykey -d "myvalue"
# Response: {"key":"mykey","success":true}

# Get a value (returns base64-encoded)
curl http://localhost:8080/kv/mykey
# Response: {"key":"mykey","value":"bXl2YWx1ZQ==","found":true}

# List all keys
curl http://localhost:8080/kv
# Response: {"keys":["mykey"],"count":1}

# Delete a key
curl -X DELETE http://localhost:8080/kv/mykey
# Response: {"key":"mykey","success":true}

# Health check
curl http://localhost:8080/health
# Response: {"status":"ok"}
```

**AOF File Format:**
```json
{"type":"PUT","key":"config/db/host","value":"bG9jYWxob3N0"}
{"type":"PUT","key":"config/db/port","value":"NTQzMg=="}
{"type":"DELETE","key":"config/db/host"}
```

**What We Learned in Phase 1:**
- Basic server architecture patterns in Go
- Thread-safe data structures with `sync.RWMutex`
- Append-only file (AOF) persistence strategy
- Graceful shutdown with signal handling
- JSON-based REST API design

**Testing Phase 1:**

```bash
# Build and run
cd mini-etcd
go build -o mini-etcd ./cmd/server
./mini-etcd --port 8080 --data-dir ./data

# Or run directly
go run ./cmd/server --port 8080

# Test the API
# 1. Create some keys
curl -X PUT localhost:8080/kv/user/1 -d '{"name":"alice"}'
curl -X PUT localhost:8080/kv/user/2 -d '{"name":"bob"}'
curl -X PUT localhost:8080/kv/config/timeout -d '30'

# 2. List all keys
curl localhost:8080/kv

# 3. Get a specific key
curl localhost:8080/kv/user/1

# 4. Stop the server (Ctrl+C) and restart - data persists!
./mini-etcd --port 8080 --data-dir ./data
curl localhost:8080/kv  # Keys are still there!

# 5. Check the AOF file
cat ./data/mini-etcd.aof
```

**Current Limitations (to address in later phases):**
- ~~No MVCC - only current value, no history~~ ✅ Fixed in Phase 2
- ~~No watch mechanism - clients must poll~~ ✅ Fixed in Phase 3
- Single node - no replication or consensus
- No transactions or atomic operations
- ~~No range queries~~ ✅ Fixed in Phase 2
- No TTL/lease support

---

### Phase 2: MVCC Support ✅ COMPLETE
- [x] Add revision tracking
- [x] Support point-in-time reads
- [x] Implement range queries
- [x] Add compaction (remove old revisions)

#### Phase 2 Implementation Details

**Files Created/Modified:**
```
pkg/store/store.go      # Added KeyValue struct with MVCC metadata
pkg/store/aof.go        # Added Revision field to Operation struct
pkg/store/mvcc.go       # NEW: MVCCStore implementation
pkg/server/http.go      # Updated handlers for MVCC features
cmd/server/main.go      # Switched to MVCCStore
```

**Architecture:**
```
┌──────────────────────────────────────────────────────────────┐
│                    Phase 2 Architecture                       │
│                                                               │
│  ┌─────────────┐     ┌─────────────┐     ┌────────────────┐  │
│  │   HTTP      │────►│  MVCCStore  │────►│ current map    │  │
│  │   Server    │     │             │     │ (latest values)│  │
│  └─────────────┘     │             │     └────────────────┘  │
│                      │             │     ┌────────────────┐  │
│                      │             │────►│ keyIndex map   │  │
│                      │             │     │ (key→revisions)│  │
│                      │             │     └────────────────┘  │
│                      │             │     ┌────────────────┐  │
│                      │             │────►│ revisions map  │  │
│                      └──────┬──────┘     │ (rev→KeyValue) │  │
│                             │            └────────────────┘  │
│                             ▼                                 │
│                      ┌────────────┐                           │
│                      │ AOF File   │                           │
│                      │ (with rev) │                           │
│                      └────────────┘                           │
└──────────────────────────────────────────────────────────────┘
```

**Key Data Structures:**

```go
// KeyValue with MVCC metadata
type KeyValue struct {
    Key            string
    Value          []byte
    CreateRevision int64  // Revision when key was first created
    ModRevision    int64  // Revision of this modification
    Version        int64  // Number of times key has been modified
}

// MVCCStore tracks revisions and history
type MVCCStore struct {
    currentRevision int64
    current         map[string]KeyValue    // Latest values
    keyIndex        map[string][]int64     // key → list of revisions
    revisions       map[int64]KeyValue     // revision → KeyValue snapshot
}
```

**API Endpoints (Updated):**

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/kv/{key}` | Get value with revision metadata |
| GET | `/kv/{key}?revision=N` | Point-in-time read at revision N |
| GET | `/kv?prefix=X` | Range query by prefix |
| PUT | `/kv/{key}` | Set value, returns revision |
| DELETE | `/kv/{key}` | Delete key, returns revision |
| POST | `/compact?revision=N` | Compact revisions before N |

**Response Format Changes:**

```json
// GET /kv/mykey
{
  "key": "mykey",
  "value": "bXl2YWx1ZQ==",
  "found": true,
  "create_revision": 1,
  "mod_revision": 3,
  "version": 3
}

// PUT /kv/mykey
{
  "key": "mykey",
  "success": true,
  "revision": 4
}

// GET /kv?prefix=user/
{
  "kvs": [
    {"key": "user/1", "value": "...", "create_revision": 1, ...},
    {"key": "user/2", "value": "...", "create_revision": 2, ...}
  ],
  "count": 2,
  "revision": 5
}
```

**Usage Examples:**

```bash
# Start the server
go run cmd/server/main.go --port 8080 --data-dir ./data

# Create keys (each operation increments revision)
curl -X PUT localhost:8080/kv/user/1 -d '{"name":"alice"}'
# Response: {"key":"user/1","success":true,"revision":1}

curl -X PUT localhost:8080/kv/user/2 -d '{"name":"bob"}'
# Response: {"key":"user/2","success":true,"revision":2}

curl -X PUT localhost:8080/kv/user/1 -d '{"name":"alice-updated"}'
# Response: {"key":"user/1","success":true,"revision":3}

# Get with revision metadata
curl localhost:8080/kv/user/1
# Response: create_revision=1, mod_revision=3, version=2

# Point-in-time read (get original value at revision 1)
curl "localhost:8080/kv/user/1?revision=1"
# Returns: {"name":"alice"} (original value)

# Range query by prefix
curl "localhost:8080/kv?prefix=user/"
# Returns all keys starting with "user/"

# Compact old revisions
curl -X POST "localhost:8080/compact?revision=2"
# Removes revision history before revision 2
```

**AOF File Format (Updated):**
```json
{"revision":1,"type":"PUT","key":"user/1","value":"eyJuYW1lIjoiYWxpY2UifQ=="}
{"revision":2,"type":"PUT","key":"user/2","value":"eyJuYW1lIjoiYm9iIn0="}
{"revision":3,"type":"PUT","key":"user/1","value":"eyJuYW1lIjoiYWxpY2UtdXBkYXRlZCJ9"}
```

**Backward Compatibility:**
- Old AOF files without revision field are automatically upgraded
- During recovery, sequential revisions are assigned to old entries

**What We Learned in Phase 2:**
- MVCC (Multi-Version Concurrency Control) concepts
- How to maintain key history with revision tracking
- Point-in-time queries for time-travel reads
- Range/prefix queries for key discovery
- Compaction to manage storage growth

---

### Phase 3: Watch Mechanism ✅ COMPLETE
- [x] Implement WatchHub
- [x] Server-Sent Events for HTTP
- [x] Watch with revision parameter
- [x] Watch prefix support

#### Phase 3 Implementation Details

**Files Created/Modified:**
```
pkg/watch/event.go      # WatchEvent and EventType definitions
pkg/watch/watcher.go    # Watcher struct with event channel
pkg/watch/hub.go        # WatchHub for managing watchers and dispatch
pkg/store/mvcc.go       # Added WatchPublisher integration
pkg/server/http.go      # Added SSE endpoint for watch
cmd/server/main.go      # Integrated WatchHub with MVCCStore
```

**Architecture:**
```
┌──────────────────────────────────────────────────────────────────┐
│                    Phase 3 Architecture                           │
│                                                                   │
│  ┌─────────────┐     ┌─────────────┐     ┌────────────────────┐  │
│  │   HTTP      │────►│  MVCCStore  │────►│    WatchHub        │  │
│  │   Server    │     │             │     │                    │  │
│  └─────────────┘     └─────────────┘     │  ┌──────────────┐  │  │
│         │                   │            │  │ exactWatchers│  │  │
│         │                   │ Publish()  │  │ (key→watcher)│  │  │
│         │                   └───────────►│  └──────────────┘  │  │
│         │                                │  ┌──────────────┐  │  │
│         │   SSE /watch/{key}             │  │prefixWatchers│  │  │
│         └───────────────────────────────►│  │(prefix→watch)│  │  │
│                                          │  └──────────────┘  │  │
│                                          └────────────────────┘  │
│                                                   │               │
│                                                   ▼               │
│                                          ┌────────────────┐       │
│                                          │   Watchers     │       │
│                                          │  (eventCh)     │       │
│                                          └────────────────┘       │
└──────────────────────────────────────────────────────────────────┘
```

**Key Data Structures:**

```go
// EventType represents the type of watch event
type EventType int

const (
    EventPut EventType = iota
    EventDelete
)

// WatchEvent represents a change notification sent to watchers
type WatchEvent struct {
    Type   EventType       `json:"type"`
    KV     store.KeyValue  `json:"kv"`
    PrevKV *store.KeyValue `json:"prev_kv,omitempty"`
}

// Watcher represents a single watch subscription
type Watcher struct {
    ID       int64
    Key      string
    Prefix   bool
    StartRev int64
    eventCh  chan WatchEvent
    cancelCh chan struct{}
}

// WatchHub manages all watch subscriptions
type WatchHub struct {
    exactWatchers  map[string]map[int64]*Watcher  // key → watchers
    prefixWatchers map[string]map[int64]*Watcher  // prefix → watchers
    eventCh        chan WatchEvent                 // event dispatch queue
}
```

**API Endpoints (New):**

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/watch/{key}` | SSE stream for exact key changes |
| GET | `/watch/{key}?prefix=true` | SSE stream for prefix changes |
| GET | `/watch/{key}?revision=N` | Watch starting from revision N |

**SSE Event Format:**
```
event: PUT
data: {"type":"PUT","kv":{"key":"user/1","value":"YWxpY2U=","create_revision":1,"mod_revision":5,"version":3},"prev_kv":{"key":"user/1","value":"b2xk","create_revision":1,"mod_revision":3,"version":2}}

event: DELETE
data: {"type":"DELETE","kv":{"key":"user/1"},"prev_kv":{"key":"user/1","value":"YWxpY2U=","create_revision":1,"mod_revision":5,"version":3}}
```

**Usage Examples:**

```bash
# Terminal 1: Start watching a key
curl -N "http://localhost:8080/watch/user/1"

# Terminal 2: Start watching a prefix
curl -N "http://localhost:8080/watch/user/?prefix=true"

# Terminal 3: Watch from specific revision (replay + live)
curl -N "http://localhost:8080/watch/user/1?revision=5"

# Terminal 4: Make changes
curl -X PUT localhost:8080/kv/user/1 -d "alice"
curl -X PUT localhost:8080/kv/user/2 -d "bob"
curl -X DELETE localhost:8080/kv/user/1

# Watchers receive real-time SSE events!
```

**Key Features:**

1. **Exact Key Watch** - Subscribe to changes on a specific key
2. **Prefix Watch** - Subscribe to all keys matching a prefix (e.g., `user/`)
3. **Revision-based Watch** - Start watching from a specific revision to replay history
4. **PrevKV Support** - Events include the previous value for comparison
5. **Non-blocking Dispatch** - Slow consumers don't block event delivery

**Integration with MVCCStore:**

```go
// MVCCStore publishes events on Put/Delete
func (m *MVCCStore) PutWithRevision(key string, value []byte) (int64, error) {
    // ... apply change ...

    // Publish event to watchers
    if m.watchHub != nil {
        m.watchHub.Publish(PutEvent{KV: newKV, PrevKV: prevKV})
    }
    return revision, nil
}
```

**What We Learned in Phase 3:**
- Pub/Sub patterns for real-time notifications
- Server-Sent Events (SSE) for HTTP streaming
- Fan-out event dispatch to multiple subscribers
- Channel-based concurrent communication in Go
- Graceful watcher cleanup and cancellation

**Current Limitations (to address in later phases):**
- Single node - watchers only see local changes
- No persistent watch state - reconnection loses position
- No watch ID for client-side correlation

---

### Phase 4: Raft Consensus (The Big One) ✅ COMPLETE
- [x] Implement Raft state machine
- [x] Leader election
- [x] Log replication
- [x] AppendEntries RPC
- [x] RequestVote RPC
- [x] Commit index advancement

#### Phase 4 Implementation Details

**Files Created:**
```
pkg/raft/state.go       # NodeState enum (Follower, Candidate, Leader)
pkg/raft/log.go         # Log entry management
pkg/raft/config.go      # Cluster configuration
pkg/raft/rpc.go         # RequestVote and AppendEntries messages
pkg/raft/transport.go   # HTTP transport for Raft RPCs
pkg/raft/raft.go        # Main RaftNode implementation
pkg/raft/persist.go     # State persistence (file and memory)
```

**Architecture:**
```
┌──────────────────────────────────────────────────────────────────┐
│                         RaftNode                                  │
│                                                                   │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────────┐  │
│  │ Persistent     │  │ Volatile       │  │ Leader-only        │  │
│  │ ─────────────  │  │ ─────────────  │  │ ─────────────      │  │
│  │ currentTerm    │  │ state          │  │ nextIndex[]        │  │
│  │ votedFor       │  │ commitIndex    │  │ matchIndex[]       │  │
│  │ log[]          │  │ lastApplied    │  │                    │  │
│  └────────────────┘  └────────────────┘  └────────────────────┘  │
│                                                                   │
│  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐  │
│  │   Timers     │  │  Transport   │  │    Apply Channel       │  │
│  │ ───────────  │  │ ───────────  │  │ ─────────────────────  │  │
│  │ election     │  │ HTTP RPCs    │  │ applyCh → MVCCStore    │  │
│  │ heartbeat    │  │ /raft/vote   │  │                        │  │
│  │              │  │ /raft/append │  │                        │  │
│  └──────────────┘  └──────────────┘  └────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

**Key Features:**

1. **State Machine** - Full Follower → Candidate → Leader transitions
2. **Leader Election** - Randomized timeouts, majority voting
3. **Log Replication** - Entries replicated via AppendEntries RPC
4. **Consistency Checks** - PrevLogIndex/PrevLogTerm verification
5. **Commit Advancement** - Commit on majority replication
6. **Persistence** - Term, votedFor, and log survive restarts

**Usage Example:**

```go
// Create Raft node
config := raft.DefaultConfig("node1", ":8080", []string{"node2:8080", "node3:8080"})
transport := raft.NewHTTPTransport(":8080")
persister, _ := raft.NewFilePersister("./data", "node1")

node, _ := raft.NewRaftNode(config, transport, persister)
node.Start()

// Apply committed entries to state machine
go func() {
    for msg := range node.ApplyCh() {
        switch msg.Command.Type {
        case raft.CmdPut:
            store.Put(msg.Command.Key, msg.Command.Value)
        case raft.CmdDelete:
            store.Delete(msg.Command.Key)
        }
    }
}()

// Propose commands (only works on leader)
if node.IsLeader() {
    node.Propose(raft.Command{Type: raft.CmdPut, Key: "foo", Value: []byte("bar")})
}
```

**What We Learned in Phase 4:**
- Distributed consensus and the Raft algorithm
- Leader election with randomized timeouts
- Log replication and consistency
- RPC communication between nodes
- State machine replication pattern

**Current Limitations (to address in later phases):**
- Server integration not complete - Raft module is standalone
- No client request forwarding to leader
- No cluster membership changes

---

### Phase 5: WAL and Durability
- [ ] Write-ahead log implementation
- [ ] Recovery from WAL on restart
- [ ] Snapshotting for log compaction

### Phase 6: Multi-Node Cluster
- [ ] Node discovery/configuration
- [ ] gRPC transport between nodes
- [ ] Client request forwarding to leader
- [ ] Membership changes

---

## Project Structure

```
mini-etcd/
├── cmd/
│   └── server/
│       └── main.go         # Entry point
├── pkg/
│   ├── store/
│   │   └── mvcc.go         # MVCC key-value store
│   ├── server/
│   │   └── http.go         # HTTP API handlers
│   ├── watch/
│   │   └── hub.go          # Watch mechanism
│   └── raft/               # Phase 4+
│       ├── raft.go
│       ├── log.go
│       └── transport.go
├── go.mod
├── go.sum
├── DESIGN.md               # This file
└── README.md
```

---

## Trade-offs & Decisions

| Decision | Choice | Alternative | Rationale |
|----------|--------|-------------|-----------|
| Consensus | Raft | Paxos, Viewstamped Replication | Raft is understandable |
| Storage | BoltDB | RocksDB, LevelDB | BoltDB is simpler, pure Go |
| MVCC | Keep all revisions | Overwrite | Enables watches, time-travel queries |
| Transport | gRPC | HTTP, custom TCP | gRPC has streaming, efficient |

---

## What You'll Learn

Building mini-etcd teaches you:

1. **Distributed Consensus** - How nodes agree on state
2. **Fault Tolerance** - System survives node failures
3. **Consistency Models** - Linearizability, sequential consistency
4. **Log Replication** - State machine replication
5. **Leader Election** - Automatic failover
6. **Persistence Patterns** - WAL, snapshots, compaction
7. **Watch/Pub-Sub** - Real-time change notifications

---

## References

- [etcd Documentation](https://etcd.io/docs/)
- [Raft Paper](https://raft.github.io/raft.pdf)
- [Raft Visualization](https://raft.github.io/)
- [hashicorp/raft](https://github.com/hashicorp/raft)
- [BoltDB](https://github.com/etcd-io/bbolt)
