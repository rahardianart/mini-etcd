package raft

// CommandType represents the type of command
type CommandType int

const (
	CmdPut CommandType = iota
	CmdDelete
)

// String returns the string representation of CommandType
func (c CommandType) String() string {
	switch c {
	case CmdPut:
		return "PUT"
	case CmdDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// Command represents an operation to apply to the state machine
type Command struct {
	Type  CommandType `json:"type"`
	Key   string      `json:"key"`
	Value []byte      `json:"value,omitempty"`
}

// LogEntry represents a single entry in the Raft log
type LogEntry struct {
	Term    int64   `json:"term"`    // Term when entry was received by leader
	Index   int64   `json:"index"`   // Position in the log (1-indexed)
	Command Command `json:"command"` // The command to apply to state machine
}

// Log manages the Raft log entries
type Log struct {
	entries []LogEntry
}

// NewLog creates a new empty log
func NewLog() *Log {
	return &Log{
		entries: make([]LogEntry, 0),
	}
}

// Append adds entries to the log
func (l *Log) Append(entries ...LogEntry) {
	l.entries = append(l.entries, entries...)
}

// Get returns the entry at the given index (1-indexed)
// Returns nil if index is out of bounds
func (l *Log) Get(index int64) *LogEntry {
	if index <= 0 || index > int64(len(l.entries)) {
		return nil
	}
	entry := l.entries[index-1]
	return &entry
}

// LastIndex returns the index of the last entry (0 if empty)
func (l *Log) LastIndex() int64 {
	return int64(len(l.entries))
}

// LastTerm returns the term of the last entry (0 if empty)
func (l *Log) LastTerm() int64 {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// LastInfo returns the index and term of the last entry
func (l *Log) LastInfo() (index int64, term int64) {
	if len(l.entries) == 0 {
		return 0, 0
	}
	last := l.entries[len(l.entries)-1]
	return last.Index, last.Term
}

// Slice returns entries from startIndex to end (inclusive, 1-indexed)
func (l *Log) Slice(startIndex int64) []LogEntry {
	if startIndex <= 0 || startIndex > int64(len(l.entries)) {
		return nil
	}
	// Return a copy to prevent external modification
	result := make([]LogEntry, len(l.entries)-int(startIndex-1))
	copy(result, l.entries[startIndex-1:])
	return result
}

// TruncateFrom removes all entries from index onwards (1-indexed)
func (l *Log) TruncateFrom(index int64) {
	if index <= 0 || index > int64(len(l.entries)) {
		return
	}
	l.entries = l.entries[:index-1]
}

// Len returns the number of entries in the log
func (l *Log) Len() int {
	return len(l.entries)
}

// Entries returns all log entries (copy)
func (l *Log) Entries() []LogEntry {
	result := make([]LogEntry, len(l.entries))
	copy(result, l.entries)
	return result
}

// SetEntries replaces all entries (used during recovery)
func (l *Log) SetEntries(entries []LogEntry) {
	l.entries = make([]LogEntry, len(entries))
	copy(l.entries, entries)
}
