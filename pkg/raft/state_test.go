package raft

import (
	"testing"
)

func TestNodeStateString(t *testing.T) {
	tests := []struct {
		state    NodeState
		expected string
	}{
		{Follower, "Follower"},
		{Candidate, "Candidate"},
		{Leader, "Leader"},
		{NodeState(99), "Unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, got)
		}
	}
}

func TestNodeStateValues(t *testing.T) {
	// Ensure the order is correct (Follower < Candidate < Leader)
	if Follower != 0 {
		t.Errorf("expected Follower=0, got %d", Follower)
	}
	if Candidate != 1 {
		t.Errorf("expected Candidate=1, got %d", Candidate)
	}
	if Leader != 2 {
		t.Errorf("expected Leader=2, got %d", Leader)
	}
}
