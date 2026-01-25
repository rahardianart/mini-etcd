package raft

// RequestVoteRequest is sent by candidates to gather votes
type RequestVoteRequest struct {
	// Term is the candidate's term
	Term int64 `json:"term"`

	// CandidateID is the candidate requesting the vote
	CandidateID string `json:"candidate_id"`

	// LastLogIndex is the index of candidate's last log entry
	LastLogIndex int64 `json:"last_log_index"`

	// LastLogTerm is the term of candidate's last log entry
	LastLogTerm int64 `json:"last_log_term"`
}

// RequestVoteResponse is the response to RequestVote RPC
type RequestVoteResponse struct {
	// Term is the current term, for candidate to update itself
	Term int64 `json:"term"`

	// VoteGranted is true if candidate received vote
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesRequest is sent by leader to replicate log entries
// Also used as heartbeat (with empty Entries)
type AppendEntriesRequest struct {
	// Term is the leader's term
	Term int64 `json:"term"`

	// LeaderID is the leader's ID so follower can redirect clients
	LeaderID string `json:"leader_id"`

	// PrevLogIndex is the index of log entry immediately preceding new ones
	PrevLogIndex int64 `json:"prev_log_index"`

	// PrevLogTerm is the term of PrevLogIndex entry
	PrevLogTerm int64 `json:"prev_log_term"`

	// Entries are the log entries to store (empty for heartbeat)
	Entries []LogEntry `json:"entries"`

	// LeaderCommit is the leader's commitIndex
	LeaderCommit int64 `json:"leader_commit"`
}

// AppendEntriesResponse is the response to AppendEntries RPC
type AppendEntriesResponse struct {
	// Term is the current term, for leader to update itself
	Term int64 `json:"term"`

	// Success is true if follower contained entry matching PrevLogIndex/PrevLogTerm
	Success bool `json:"success"`

	// ConflictIndex is the first index of conflicting term (optimization)
	ConflictIndex int64 `json:"conflict_index,omitempty"`

	// ConflictTerm is the term of the conflicting entry (optimization)
	ConflictTerm int64 `json:"conflict_term,omitempty"`
}

// RequestVoteRPC wraps a RequestVote request with response channel
type RequestVoteRPC struct {
	Request    *RequestVoteRequest
	ResponseCh chan *RequestVoteResponse
}

// Respond sends the response back
func (r *RequestVoteRPC) Respond(resp *RequestVoteResponse) {
	select {
	case r.ResponseCh <- resp:
	default:
	}
}

// AppendEntriesRPC wraps an AppendEntries request with response channel
type AppendEntriesRPC struct {
	Request    *AppendEntriesRequest
	ResponseCh chan *AppendEntriesResponse
}

// Respond sends the response back
func (r *AppendEntriesRPC) Respond(resp *AppendEntriesResponse) {
	select {
	case r.ResponseCh <- resp:
	default:
	}
}
