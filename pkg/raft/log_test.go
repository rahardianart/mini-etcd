package raft

import (
	"testing"
)

func TestNewLog(t *testing.T) {
	log := NewLog()
	if log == nil {
		t.Fatal("NewLog returned nil")
	}
	if log.Len() != 0 {
		t.Errorf("expected empty log, got %d entries", log.Len())
	}
	if log.LastIndex() != 0 {
		t.Errorf("expected LastIndex 0, got %d", log.LastIndex())
	}
	if log.LastTerm() != 0 {
		t.Errorf("expected LastTerm 0, got %d", log.LastTerm())
	}
}

func TestLogAppend(t *testing.T) {
	log := NewLog()

	entry1 := LogEntry{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "k1"}}
	entry2 := LogEntry{Term: 1, Index: 2, Command: Command{Type: CmdPut, Key: "k2"}}
	entry3 := LogEntry{Term: 2, Index: 3, Command: Command{Type: CmdDelete, Key: "k1"}}

	log.Append(entry1)
	if log.Len() != 1 {
		t.Errorf("expected 1 entry, got %d", log.Len())
	}

	log.Append(entry2, entry3)
	if log.Len() != 3 {
		t.Errorf("expected 3 entries, got %d", log.Len())
	}

	if log.LastIndex() != 3 {
		t.Errorf("expected LastIndex 3, got %d", log.LastIndex())
	}
	if log.LastTerm() != 2 {
		t.Errorf("expected LastTerm 2, got %d", log.LastTerm())
	}
}

func TestLogGet(t *testing.T) {
	log := NewLog()

	// Get from empty log
	if entry := log.Get(1); entry != nil {
		t.Error("expected nil for empty log")
	}

	entry1 := LogEntry{Term: 1, Index: 1, Command: Command{Type: CmdPut, Key: "k1"}}
	entry2 := LogEntry{Term: 2, Index: 2, Command: Command{Type: CmdPut, Key: "k2"}}
	log.Append(entry1, entry2)

	// Get valid index
	e := log.Get(1)
	if e == nil {
		t.Fatal("expected entry at index 1")
	}
	if e.Term != 1 || e.Command.Key != "k1" {
		t.Errorf("unexpected entry: %+v", e)
	}

	e = log.Get(2)
	if e == nil {
		t.Fatal("expected entry at index 2")
	}
	if e.Term != 2 || e.Command.Key != "k2" {
		t.Errorf("unexpected entry: %+v", e)
	}

	// Get invalid index
	if entry := log.Get(0); entry != nil {
		t.Error("expected nil for index 0")
	}
	if entry := log.Get(3); entry != nil {
		t.Error("expected nil for index out of bounds")
	}
	if entry := log.Get(-1); entry != nil {
		t.Error("expected nil for negative index")
	}
}

func TestLogLastInfo(t *testing.T) {
	log := NewLog()

	idx, term := log.LastInfo()
	if idx != 0 || term != 0 {
		t.Errorf("expected (0, 0), got (%d, %d)", idx, term)
	}

	log.Append(LogEntry{Term: 1, Index: 1})
	idx, term = log.LastInfo()
	if idx != 1 || term != 1 {
		t.Errorf("expected (1, 1), got (%d, %d)", idx, term)
	}

	log.Append(LogEntry{Term: 3, Index: 2})
	idx, term = log.LastInfo()
	if idx != 2 || term != 3 {
		t.Errorf("expected (2, 3), got (%d, %d)", idx, term)
	}
}

func TestLogSlice(t *testing.T) {
	log := NewLog()

	// Slice empty log
	if slice := log.Slice(1); slice != nil {
		t.Error("expected nil for empty log")
	}

	log.Append(
		LogEntry{Term: 1, Index: 1},
		LogEntry{Term: 1, Index: 2},
		LogEntry{Term: 2, Index: 3},
		LogEntry{Term: 2, Index: 4},
	)

	// Slice from start
	slice := log.Slice(1)
	if len(slice) != 4 {
		t.Errorf("expected 4 entries, got %d", len(slice))
	}

	// Slice from middle
	slice = log.Slice(3)
	if len(slice) != 2 {
		t.Errorf("expected 2 entries, got %d", len(slice))
	}
	if slice[0].Index != 3 || slice[1].Index != 4 {
		t.Errorf("unexpected slice: %+v", slice)
	}

	// Slice from end
	slice = log.Slice(4)
	if len(slice) != 1 {
		t.Errorf("expected 1 entry, got %d", len(slice))
	}

	// Slice out of bounds
	if slice := log.Slice(5); slice != nil {
		t.Error("expected nil for out of bounds")
	}
	if slice := log.Slice(0); slice != nil {
		t.Error("expected nil for index 0")
	}
}

func TestLogTruncateFrom(t *testing.T) {
	log := NewLog()

	log.Append(
		LogEntry{Term: 1, Index: 1},
		LogEntry{Term: 1, Index: 2},
		LogEntry{Term: 2, Index: 3},
		LogEntry{Term: 2, Index: 4},
	)

	// Truncate from middle
	log.TruncateFrom(3)
	if log.Len() != 2 {
		t.Errorf("expected 2 entries, got %d", log.Len())
	}
	if log.LastIndex() != 2 {
		t.Errorf("expected LastIndex 2, got %d", log.LastIndex())
	}

	// Truncate from start
	log.TruncateFrom(1)
	if log.Len() != 0 {
		t.Errorf("expected 0 entries, got %d", log.Len())
	}

	// Truncate empty log (should be no-op)
	log.TruncateFrom(1)
	if log.Len() != 0 {
		t.Errorf("expected 0 entries, got %d", log.Len())
	}
}

func TestLogEntries(t *testing.T) {
	log := NewLog()

	entries := log.Entries()
	if len(entries) != 0 {
		t.Errorf("expected empty slice, got %d entries", len(entries))
	}

	log.Append(
		LogEntry{Term: 1, Index: 1},
		LogEntry{Term: 2, Index: 2},
	)

	entries = log.Entries()
	if len(entries) != 2 {
		t.Errorf("expected 2 entries, got %d", len(entries))
	}

	// Verify it's a copy
	entries[0].Term = 999
	if log.Get(1).Term == 999 {
		t.Error("Entries() should return a copy")
	}
}

func TestLogSetEntries(t *testing.T) {
	log := NewLog()

	entries := []LogEntry{
		{Term: 1, Index: 1},
		{Term: 2, Index: 2},
		{Term: 2, Index: 3},
	}

	log.SetEntries(entries)
	if log.Len() != 3 {
		t.Errorf("expected 3 entries, got %d", log.Len())
	}

	// Verify it's a copy
	entries[0].Term = 999
	if log.Get(1).Term == 999 {
		t.Error("SetEntries() should make a copy")
	}
}

func TestCommandTypeString(t *testing.T) {
	tests := []struct {
		cmdType  CommandType
		expected string
	}{
		{CmdPut, "PUT"},
		{CmdDelete, "DELETE"},
		{CommandType(99), "UNKNOWN"},
	}

	for _, tt := range tests {
		if got := tt.cmdType.String(); got != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, got)
		}
	}
}
