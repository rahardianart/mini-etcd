# Raft Consensus Implementation Design

## Overview

Raft is a consensus algorithm that enables a cluster of nodes to agree on a shared state, even when some nodes fail. It's the foundation for making mini-etcd a distributed, fault-tolerant system.

## Problem Statement

```
Single Node:                     Distributed Cluster:
┌────────┐                      ┌────────┐
│ Client │──────►┌────────┐     │ Client │──────►┌────────┐
└────────┘       │ Server │     └────────┘       │ Leader │
                 │ (SPOF) │                      └────┬───┘
                 └────────┘                           │ replicates
                                               ┌─────┴─────┐
                    ❌                         │           │
              Single Point              ┌──────┴──┐ ┌──────┴──┐
              of Failure                │Follower │ │Follower │
                                        └─────────┘ └─────────┘
                                              ✅
                                        Fault Tolerant
```

**Issues with single node:**
- Single point of failure
- No data redundancy
- Downtime during maintenance
- Cannot scale reads

**Raft benefits:**
- Survives minority node failures (e.g., 1 of 3, 2 of 5)
- Data replicated across all nodes
- Automatic leader election on failure
- Strong consistency guarantees

---

## Key Concepts

### The Raft Guarantee

> If any node has applied a log entry at a given index, no other node will ever apply a different entry for that index.

### Core Terms

| Term | Description |
|------|-------------|
| **Term** | Logical clock / election epoch. Increases monotonically. |
| **Leader** | Single node handling all client writes. Replicates to followers. |
| **Follower** | Passive nodes that replicate the leader's log. |
| **Candidate** | Node seeking to become leader during election. |
| **Log** | Ordered sequence of commands to be applied to state machine. |
| **Commit Index** | Highest log entry known to be safely replicated to majority. |

### State Transitions

```
┌─────────────────────────────────────────────────────────────────┐
│                      Raft State Machine                          │
│                                                                  │
│                    starts                                        │
│                      │                                           │
│                      ▼                                           │
│               ┌──────────┐                                       │
│               │ FOLLOWER │◄─────────────────────────────┐        │
│               └────┬─────┘                              │        │
│                    │                                    │        │
│            election timeout                    discovers higher  │
│            (no heartbeat)                      term or leader    │
│                    │                                    │        │
│                    ▼                                    │        │
│               ┌──────────┐                              │        │
│          ┌───►│CANDIDATE │──────────────────────────────┤        │
│          │    └────┬─────┘                              │        │
│          │         │                                    │        │
│   election    receives majority                  loses election  │
│   timeout          votes                         (higher term)   │
│   (split)          │                                             │
│          │         ▼                                             │
│          │    ┌──────────┐                                       │
│          └────│  LEADER  │───────────────────────────────────────┘
│               └──────────┘                                       │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Architecture

### Cluster Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Raft Cluster (3 nodes)                        │
│                                                                      │
│   ┌─────────────────────────────────────────────────────────────┐   │
│   │                         LEADER                               │   │
│   │  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐  │   │
│   │  │ RaftNode    │  │ Log         │  │ State Machine       │  │   │
│   │  │ term: 3     │  │ [1][2][3][4]│  │ (MVCCStore)         │  │   │
│   │  │ state:Leader│  │ commitIdx:3 │  │ apply committed     │  │   │
│   │  └─────────────┘  └─────────────┘  └─────────────────────┘  │   │
│   └────────────────────────────┬────────────────────────────────┘   │
│                                │                                     │
│              AppendEntries     │     AppendEntries                   │
│              (heartbeat+logs)  │     (heartbeat+logs)                │
│                    ┌───────────┴───────────┐                         │
│                    ▼                       ▼                         │
│   ┌────────────────────────┐  ┌────────────────────────┐            │
│   │       FOLLOWER 1       │  │       FOLLOWER 2       │            │
│   │  ┌─────────┐ ┌───────┐ │  │  ┌─────────┐ ┌───────┐ │            │
│   │  │ term: 3 │ │Log    │ │  │  │ term: 3 │ │Log    │ │            │
│   │  │ state:F │ │[1][2] │ │  │  │ state:F │ │[1][2] │ │            │
│   │  └─────────┘ └───────┘ │  │  └─────────┘ └───────┘ │            │
│   └────────────────────────┘  └────────────────────────┘            │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### Node Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                          Raft Node                                  │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │                       RaftNode                                │  │
│  │  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  │  │
│  │  │ Persistent     │  │ Volatile       │  │ Leader-only    │  │  │
│  │  │ ─────────────  │  │ ─────────────  │  │ ─────────────  │  │  │
│  │  │ currentTerm    │  │ state          │  │ nextIndex[]    │  │  │
│  │  │ votedFor       │  │ commitIndex    │  │ matchIndex[]   │  │  │
│  │  │ log[]          │  │ lastApplied    │  │                │  │  │
│  │  └────────────────┘  └────────────────┘  └────────────────┘  │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐  │
│  │   Timers     │  │  Transport   │  │    State Machine         │  │
│  │ ───────────  │  │ ───────────  │  │ ─────────────────────    │  │
│  │ election     │  │ HTTP/gRPC    │  │ applyCh → MVCCStore      │  │
│  │ heartbeat    │  │ RPC handlers │  │                          │  │
│  └──────────────┘  └──────────────┘  └──────────────────────────┘  │
│                                                                     │
└────────────────────────────────────────────────────────────────────┘
```

---

## Data Structures

### NodeState

```go
type NodeState int

const (
    Follower NodeState = iota
    Candidate
    Leader
)

func (s NodeState) String() string {
    switch s {
    case Follower:
        return "Follower"
    case Candidate:
        return "Candidate"
    case Leader:
        return "Leader"
    default:
        return "Unknown"
    }
}
```

### LogEntry

```go
// LogEntry represents a single entry in the Raft log
type LogEntry struct {
    Term    int64   // Term when entry was received by leader
    Index   int64   // Position in the log (1-indexed)
    Command Command // The command to apply to state machine
}

// Command represents an operation on the state machine
type Command struct {
    Type  CommandType // PUT, DELETE
    Key   string
    Value []byte
}

type CommandType int

const (
    CmdPut CommandType = iota
    CmdDelete
)
```

### RaftNode

```go
// RaftNode implements the Raft consensus algorithm
type RaftNode struct {
    mu sync.RWMutex

    // Node identity
    id    string   // This node's ID
    peers []string // Other nodes in the cluster

    // Persistent state (must survive restarts)
    currentTerm int64      // Latest term server has seen
    votedFor    string     // CandidateID that received vote in current term
    log         []LogEntry // Log entries

    // Volatile state (all nodes)
    state       NodeState // Current state: Follower, Candidate, Leader
    commitIndex int64     // Index of highest log entry known to be committed
    lastApplied int64     // Index of highest log entry applied to state machine

    // Volatile state (leader only, reinitialized after election)
    nextIndex  map[string]int64 // For each peer: next log entry to send
    matchIndex map[string]int64 // For each peer: highest log entry known replicated

    // Channels
    applyCh   chan LogEntry   // Committed entries to apply to state machine
    proposeCh chan Command    // New commands from clients

    // Timers
    electionTimer  *time.Timer
    heartbeatTimer *time.Timer

    // Configuration
    electionTimeout  time.Duration // Randomized: 150-300ms
    heartbeatInterval time.Duration // Fixed: 50ms

    // Transport
    transport Transport
}
```

### RPC Messages

```go
// RequestVoteRequest is sent by candidates to gather votes
type RequestVoteRequest struct {
    Term         int64  // Candidate's term
    CandidateID  string // Candidate requesting vote
    LastLogIndex int64  // Index of candidate's last log entry
    LastLogTerm  int64  // Term of candidate's last log entry
}

// RequestVoteResponse is the response to RequestVote RPC
type RequestVoteResponse struct {
    Term        int64 // Current term, for candidate to update itself
    VoteGranted bool  // True means candidate received vote
}

// AppendEntriesRequest is sent by leader to replicate log entries
// Also used as heartbeat (with empty Entries)
type AppendEntriesRequest struct {
    Term         int64      // Leader's term
    LeaderID     string     // So follower can redirect clients
    PrevLogIndex int64      // Index of log entry immediately preceding new ones
    PrevLogTerm  int64      // Term of PrevLogIndex entry
    Entries      []LogEntry // Log entries to store (empty for heartbeat)
    LeaderCommit int64      // Leader's commitIndex
}

// AppendEntriesResponse is the response to AppendEntries RPC
type AppendEntriesResponse struct {
    Term    int64 // Current term, for leader to update itself
    Success bool  // True if follower contained entry matching PrevLogIndex/Term

    // Optimization: help leader find correct nextIndex faster
    ConflictIndex int64 // First index of conflicting term
    ConflictTerm  int64 // Term of conflicting entry
}
```

### Configuration

```go
// Config holds Raft configuration
type Config struct {
    ID                string        // This node's unique ID
    Peers             []string      // Addresses of all peers
    ElectionTimeout   time.Duration // Base election timeout (will be randomized)
    HeartbeatInterval time.Duration // How often leader sends heartbeats
    DataDir           string        // Directory for persistent state
}

// DefaultConfig returns sensible defaults
func DefaultConfig(id string, peers []string) *Config {
    return &Config{
        ID:                id,
        Peers:             peers,
        ElectionTimeout:   150 * time.Millisecond,
        HeartbeatInterval: 50 * time.Millisecond,
        DataDir:           "./data/raft",
    }
}
```

---

## Core Algorithms

### 1. Leader Election

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Leader Election                               │
│                                                                      │
│   Follower (election timeout expires)                                │
│        │                                                             │
│        ▼                                                             │
│   ┌─────────────────────────────────────────┐                       │
│   │ 1. Increment currentTerm                 │                       │
│   │ 2. Transition to Candidate               │                       │
│   │ 3. Vote for self                         │                       │
│   │ 4. Reset election timer                  │                       │
│   │ 5. Send RequestVote to all peers         │                       │
│   └─────────────────────────────────────────┘                       │
│        │                                                             │
│        ├─────────────────────────────────────┐                       │
│        ▼                                     ▼                       │
│   ┌──────────────┐                    ┌──────────────┐               │
│   │ Peer 1       │                    │ Peer 2       │               │
│   │ RequestVote  │                    │ RequestVote  │               │
│   └──────┬───────┘                    └──────┬───────┘               │
│          │                                   │                       │
│          ▼                                   ▼                       │
│   ┌──────────────┐                    ┌──────────────┐               │
│   │ VoteGranted  │                    │ VoteGranted  │               │
│   │ = true       │                    │ = true       │               │
│   └──────┬───────┘                    └──────┬───────┘               │
│          │                                   │                       │
│          └─────────────┬─────────────────────┘                       │
│                        ▼                                             │
│              ┌─────────────────────┐                                 │
│              │ Received majority?  │                                 │
│              │ (2 of 3 = yes)      │                                 │
│              └─────────┬───────────┘                                 │
│                        │ yes                                         │
│                        ▼                                             │
│              ┌─────────────────────┐                                 │
│              │ Become LEADER       │                                 │
│              │ Send heartbeats     │                                 │
│              └─────────────────────┘                                 │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 2. Log Replication

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Log Replication                               │
│                                                                      │
│   Client                                                             │
│      │                                                               │
│      │ PUT /kv/foo = "bar"                                          │
│      ▼                                                               │
│   ┌──────────────────────────────────────────────────────────────┐  │
│   │                         LEADER                                │  │
│   │                                                               │  │
│   │  1. Append entry to local log                                 │  │
│   │     log: [..., {term:3, index:5, cmd:PUT foo=bar}]           │  │
│   │                                                               │  │
│   │  2. Send AppendEntries to all followers                       │  │
│   │     (in parallel)                                             │  │
│   │                                                               │  │
│   └───────────────────────────┬──────────────────────────────────┘  │
│                               │                                      │
│              ┌────────────────┴────────────────┐                     │
│              ▼                                 ▼                     │
│   ┌─────────────────────┐           ┌─────────────────────┐         │
│   │     FOLLOWER 1      │           │     FOLLOWER 2      │         │
│   │                     │           │                     │         │
│   │ 3. Append to log    │           │ 3. Append to log    │         │
│   │ 4. Reply Success    │           │ 4. Reply Success    │         │
│   └─────────┬───────────┘           └─────────┬───────────┘         │
│             │                                 │                      │
│             └────────────┬────────────────────┘                      │
│                          ▼                                           │
│   ┌──────────────────────────────────────────────────────────────┐  │
│   │                         LEADER                                │  │
│   │                                                               │  │
│   │  5. Majority replied? (2 of 3) ✓                             │  │
│   │  6. Update commitIndex = 5                                    │  │
│   │  7. Apply to state machine (MVCCStore.Put)                    │  │
│   │  8. Respond to client: revision=5                             │  │
│   │  9. Next heartbeat: LeaderCommit=5                            │  │
│   │                                                               │  │
│   └──────────────────────────────────────────────────────────────┘  │
│                                                                      │
│   (Followers apply after learning commitIndex via heartbeat)         │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 3. Safety: Log Matching

```
Log Matching Property:
─────────────────────
If two logs contain an entry with the same index and term,
then the logs are identical in all entries up through that index.

Example - Consistent logs:

  Leader:   [1:1] [1:2] [2:3] [3:4] [3:5]
               │     │     │     │     │
  Follower: [1:1] [1:2] [2:3] [3:4] [3:5]  ✓ Identical

  Format: [term:index]

Checking in AppendEntries:
─────────────────────────
  AppendEntries(prevLogIndex=4, prevLogTerm=3, entries=[{term:3,index:5}])

  Follower checks: Do I have entry at index 4 with term 3?
  - Yes → Append new entries, reply Success=true
  - No  → Reply Success=false, leader decrements nextIndex and retries
```

---

## Implementation

### 1. Node Initialization

```go
func NewRaftNode(config *Config) *RaftNode {
    node := &RaftNode{
        id:                config.ID,
        peers:             config.Peers,
        currentTerm:       0,
        votedFor:          "",
        log:               make([]LogEntry, 0),
        state:             Follower,
        commitIndex:       0,
        lastApplied:       0,
        nextIndex:         make(map[string]int64),
        matchIndex:        make(map[string]int64),
        applyCh:           make(chan LogEntry, 100),
        proposeCh:         make(chan Command, 100),
        electionTimeout:   config.ElectionTimeout,
        heartbeatInterval: config.HeartbeatInterval,
        transport:         NewHTTPTransport(config.ID),
    }

    // Load persistent state if exists
    node.loadState()

    // Start the main loop
    go node.run()

    return node
}

func (n *RaftNode) run() {
    n.resetElectionTimer()

    for {
        switch n.getState() {
        case Follower:
            n.runFollower()
        case Candidate:
            n.runCandidate()
        case Leader:
            n.runLeader()
        }
    }
}
```

### 2. Follower Loop

```go
func (n *RaftNode) runFollower() {
    for n.getState() == Follower {
        select {
        case <-n.electionTimer.C:
            // No heartbeat received, start election
            n.becomeCandidate()
            return

        case rpc := <-n.transport.RequestVoteCh():
            n.handleRequestVote(rpc)

        case rpc := <-n.transport.AppendEntriesCh():
            n.handleAppendEntries(rpc)
        }
    }
}
```

### 3. Candidate Loop

```go
func (n *RaftNode) runCandidate() {
    // Start election
    n.mu.Lock()
    n.currentTerm++
    n.votedFor = n.id
    currentTerm := n.currentTerm
    lastLogIndex, lastLogTerm := n.lastLogInfo()
    n.mu.Unlock()

    n.persistState()
    n.resetElectionTimer()

    // Vote for self
    votes := 1
    voteCh := make(chan bool, len(n.peers))

    // Request votes from all peers
    for _, peer := range n.peers {
        go func(peer string) {
            req := &RequestVoteRequest{
                Term:         currentTerm,
                CandidateID:  n.id,
                LastLogIndex: lastLogIndex,
                LastLogTerm:  lastLogTerm,
            }
            resp, err := n.transport.RequestVote(peer, req)
            if err != nil {
                voteCh <- false
                return
            }

            n.mu.Lock()
            if resp.Term > n.currentTerm {
                n.currentTerm = resp.Term
                n.state = Follower
                n.votedFor = ""
                n.mu.Unlock()
                n.persistState()
                voteCh <- false
                return
            }
            n.mu.Unlock()

            voteCh <- resp.VoteGranted
        }(peer)
    }

    // Count votes
    for n.getState() == Candidate {
        select {
        case <-n.electionTimer.C:
            // Election timeout, start new election
            return

        case granted := <-voteCh:
            if granted {
                votes++
                if votes > (len(n.peers)+1)/2 {
                    n.becomeLeader()
                    return
                }
            }

        case rpc := <-n.transport.AppendEntriesCh():
            // Another leader exists
            n.handleAppendEntries(rpc)
            if n.getState() == Follower {
                return
            }
        }
    }
}
```

### 4. Leader Loop

```go
func (n *RaftNode) runLeader() {
    // Initialize leader state
    n.mu.Lock()
    for _, peer := range n.peers {
        n.nextIndex[peer] = n.lastLogIndex() + 1
        n.matchIndex[peer] = 0
    }
    n.mu.Unlock()

    // Start heartbeat timer
    heartbeat := time.NewTicker(n.heartbeatInterval)
    defer heartbeat.Stop()

    // Send initial heartbeat
    n.broadcastAppendEntries()

    for n.getState() == Leader {
        select {
        case <-heartbeat.C:
            n.broadcastAppendEntries()

        case cmd := <-n.proposeCh:
            // New command from client
            n.mu.Lock()
            entry := LogEntry{
                Term:    n.currentTerm,
                Index:   n.lastLogIndex() + 1,
                Command: cmd,
            }
            n.log = append(n.log, entry)
            n.mu.Unlock()
            n.persistState()
            n.broadcastAppendEntries()

        case rpc := <-n.transport.RequestVoteCh():
            n.handleRequestVote(rpc)

        case rpc := <-n.transport.AppendEntriesCh():
            n.handleAppendEntries(rpc)
        }
    }
}
```

### 5. RequestVote Handler

```go
func (n *RaftNode) handleRequestVote(rpc *RequestVoteRPC) {
    req := rpc.Request
    resp := &RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}

    n.mu.Lock()
    defer n.mu.Unlock()

    // Reply false if term < currentTerm
    if req.Term < n.currentTerm {
        rpc.Respond(resp)
        return
    }

    // If RPC term > currentTerm, update term and convert to follower
    if req.Term > n.currentTerm {
        n.currentTerm = req.Term
        n.state = Follower
        n.votedFor = ""
    }

    resp.Term = n.currentTerm

    // Check if we can vote for this candidate
    lastLogIndex, lastLogTerm := n.lastLogInfo()
    logOK := req.LastLogTerm > lastLogTerm ||
        (req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

    if (n.votedFor == "" || n.votedFor == req.CandidateID) && logOK {
        n.votedFor = req.CandidateID
        resp.VoteGranted = true
        n.resetElectionTimer()
    }

    n.persistState()
    rpc.Respond(resp)
}
```

### 6. AppendEntries Handler

```go
func (n *RaftNode) handleAppendEntries(rpc *AppendEntriesRPC) {
    req := rpc.Request
    resp := &AppendEntriesResponse{Term: n.currentTerm, Success: false}

    n.mu.Lock()
    defer n.mu.Unlock()

    // Reply false if term < currentTerm
    if req.Term < n.currentTerm {
        rpc.Respond(resp)
        return
    }

    // Valid leader, reset election timer
    n.resetElectionTimer()

    // Update term if needed
    if req.Term > n.currentTerm {
        n.currentTerm = req.Term
        n.votedFor = ""
    }
    n.state = Follower
    resp.Term = n.currentTerm

    // Check log consistency
    if req.PrevLogIndex > 0 {
        if req.PrevLogIndex > int64(len(n.log)) {
            // Log too short
            resp.ConflictIndex = int64(len(n.log)) + 1
            resp.ConflictTerm = 0
            rpc.Respond(resp)
            return
        }
        if n.log[req.PrevLogIndex-1].Term != req.PrevLogTerm {
            // Term mismatch
            resp.ConflictTerm = n.log[req.PrevLogIndex-1].Term
            // Find first index of conflicting term
            for i := req.PrevLogIndex - 1; i >= 0; i-- {
                if n.log[i].Term != resp.ConflictTerm {
                    resp.ConflictIndex = i + 2
                    break
                }
                resp.ConflictIndex = i + 1
            }
            rpc.Respond(resp)
            return
        }
    }

    // Append new entries (if any)
    for i, entry := range req.Entries {
        idx := req.PrevLogIndex + int64(i) + 1
        if idx <= int64(len(n.log)) {
            if n.log[idx-1].Term != entry.Term {
                // Conflict: delete this and all following
                n.log = n.log[:idx-1]
                n.log = append(n.log, req.Entries[i:]...)
                break
            }
        } else {
            n.log = append(n.log, req.Entries[i:]...)
            break
        }
    }

    // Update commit index
    if req.LeaderCommit > n.commitIndex {
        n.commitIndex = min(req.LeaderCommit, int64(len(n.log)))
        n.applyCommitted()
    }

    resp.Success = true
    n.persistState()
    rpc.Respond(resp)
}
```

### 7. Apply Committed Entries

```go
func (n *RaftNode) applyCommitted() {
    for n.lastApplied < n.commitIndex {
        n.lastApplied++
        entry := n.log[n.lastApplied-1]

        // Send to state machine
        select {
        case n.applyCh <- entry:
        default:
            // Apply channel full, this shouldn't happen
        }
    }
}
```

---

## Transport Layer

### HTTP Transport

```go
// Transport handles RPC communication between nodes
type Transport interface {
    RequestVote(peer string, req *RequestVoteRequest) (*RequestVoteResponse, error)
    AppendEntries(peer string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
    RequestVoteCh() <-chan *RequestVoteRPC
    AppendEntriesCh() <-chan *AppendEntriesRPC
}

// HTTPTransport implements Transport using HTTP
type HTTPTransport struct {
    addr            string
    requestVoteCh   chan *RequestVoteRPC
    appendEntriesCh chan *AppendEntriesRPC
    client          *http.Client
}

// RPC endpoint handlers
func (t *HTTPTransport) handleRequestVote(w http.ResponseWriter, r *http.Request) {
    var req RequestVoteRequest
    json.NewDecoder(r.Body).Decode(&req)

    respCh := make(chan *RequestVoteResponse, 1)
    t.requestVoteCh <- &RequestVoteRPC{Request: &req, ResponseCh: respCh}

    resp := <-respCh
    json.NewEncoder(w).Encode(resp)
}

func (t *HTTPTransport) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
    var req AppendEntriesRequest
    json.NewDecoder(r.Body).Decode(&req)

    respCh := make(chan *AppendEntriesResponse, 1)
    t.appendEntriesCh <- &AppendEntriesRPC{Request: &req, ResponseCh: respCh}

    resp := <-respCh
    json.NewEncoder(w).Encode(resp)
}
```

### API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/raft/vote` | RequestVote RPC |
| POST | `/raft/append` | AppendEntries RPC |
| GET | `/raft/status` | Node status (term, state, leader) |

---

## Integration with MVCCStore

```go
// Server integrates Raft with MVCCStore
type Server struct {
    raft  *RaftNode
    store *MVCCStore
}

func (s *Server) Start() {
    // Apply committed entries to store
    go func() {
        for entry := range s.raft.ApplyCh() {
            switch entry.Command.Type {
            case CmdPut:
                s.store.Put(entry.Command.Key, entry.Command.Value)
            case CmdDelete:
                s.store.Delete(entry.Command.Key)
            }
        }
    }()
}

// Client write request handler
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
    // Only leader handles writes
    if !s.raft.IsLeader() {
        // Redirect to leader
        leader := s.raft.LeaderAddr()
        http.Redirect(w, r, leader+r.URL.Path, http.StatusTemporaryRedirect)
        return
    }

    key := mux.Vars(r)["key"]
    value, _ := io.ReadAll(r.Body)

    // Propose to Raft
    cmd := Command{Type: CmdPut, Key: key, Value: value}
    if err := s.raft.Propose(cmd); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }

    json.NewEncoder(w).Encode(map[string]interface{}{
        "success": true,
    })
}
```

---

## File Structure

```
pkg/raft/
├── raft.go         # Main RaftNode implementation
├── state.go        # NodeState enum, state transitions
├── log.go          # LogEntry, log management
├── rpc.go          # RequestVote, AppendEntries handlers
├── transport.go    # HTTP transport implementation
├── persist.go      # State persistence (term, votedFor, log)
└── config.go       # Configuration
```

---

## Testing Strategy

### 1. Unit Tests

| Test | Description |
|------|-------------|
| TestLeaderElection | Single node becomes leader |
| TestLeaderElectionThreeNodes | Leader elected with majority |
| TestRequestVote | Vote granting logic |
| TestAppendEntries | Log replication |
| TestLogConsistency | Logs match across nodes |

### 2. Integration Tests

| Test | Description |
|------|-------------|
| TestClusterStartup | 3-node cluster starts, elects leader |
| TestWriteReplication | Write replicated to all nodes |
| TestReadAfterWrite | Read returns written value |
| TestLeaderFailover | New leader elected after failure |

### 3. Failure Tests

| Test | Description |
|------|-------------|
| TestLeaderCrash | Cluster recovers when leader dies |
| TestFollowerCrash | Cluster continues with minority failure |
| TestNetworkPartition | Split-brain prevention |
| TestSlowFollower | Leader handles slow replication |

---

## Timeouts & Tuning

```go
const (
    // Election timeout: randomized to prevent split votes
    ElectionTimeoutMin = 150 * time.Millisecond
    ElectionTimeoutMax = 300 * time.Millisecond

    // Heartbeat: must be << election timeout
    HeartbeatInterval = 50 * time.Millisecond

    // RPC timeout
    RPCTimeout = 100 * time.Millisecond
)

func randomElectionTimeout() time.Duration {
    return ElectionTimeoutMin +
        time.Duration(rand.Int63n(int64(ElectionTimeoutMax-ElectionTimeoutMin)))
}
```

**Rules of thumb:**
- `HeartbeatInterval << ElectionTimeout` (prevent unnecessary elections)
- `ElectionTimeout` randomized (prevent split votes)
- `RPCTimeout < HeartbeatInterval` (detect failures quickly)

---

## Edge Cases & Considerations

### 1. Split Brain Prevention

```
Network partition:

  [Node A] ←→ [Node B]     [Node C] ←→ [Node D] ←→ [Node E]
       Partition 1              Partition 2 (majority)

- Partition 1 cannot elect leader (no majority)
- Partition 2 elects new leader, continues operation
- When healed, Partition 1 nodes catch up from new leader
```

### 2. Log Conflicts

```
Leader crashes after partial replication:

Before crash:
  Leader:    [1:1] [2:2] [2:3]
  Follower1: [1:1] [2:2] [2:3]  (replicated)
  Follower2: [1:1] [2:2]        (not yet)

New leader (Follower2) elected, receives new entry:
  New Leader: [1:1] [2:2] [3:3]  (term 3)

Follower1 will truncate [2:3] and accept [3:3]
```

### 3. Stale Reads

```
To prevent stale reads, options:
1. All reads through leader (simple but bottleneck)
2. Read index: leader confirms it's still leader before read
3. Lease-based: leader has lease, reads safe during lease
```

---

## Implementation Phases

| Phase | Tasks | Complexity |
|-------|-------|------------|
| 4.1 | Core structs, state machine | Low |
| 4.2 | Election timer, RequestVote | Medium |
| 4.3 | Leader election (single node) | Medium |
| 4.4 | AppendEntries (heartbeats) | Medium |
| 4.5 | Log replication | High |
| 4.6 | Commit advancement | Medium |
| 4.7 | State machine integration | Medium |
| 4.8 | HTTP transport | Medium |
| 4.9 | Multi-node testing | High |
| 4.10 | Persistence | Medium |

---

## References

- [Raft Paper](https://raft.github.io/raft.pdf) - The original paper
- [Raft Visualization](https://raft.github.io/) - Interactive visualization
- [etcd/raft](https://github.com/etcd-io/raft) - Production implementation
- [hashicorp/raft](https://github.com/hashicorp/raft) - Go library
- [Raft Lecture (Ousterhout)](https://www.youtube.com/watch?v=YbZ3zDzDnrw) - Video explanation
