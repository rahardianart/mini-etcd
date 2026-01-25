package raft

import "time"

// Config holds Raft configuration
type Config struct {
	// ID is this node's unique identifier
	ID string

	// Peers is a list of other node addresses in the cluster
	// Format: "host:port"
	Peers []string

	// ElectionTimeout is the base election timeout
	// Actual timeout is randomized between ElectionTimeout and 2*ElectionTimeout
	ElectionTimeout time.Duration

	// HeartbeatInterval is how often the leader sends heartbeats
	// Should be significantly less than ElectionTimeout
	HeartbeatInterval time.Duration

	// DataDir is the directory for storing persistent state
	DataDir string

	// ListenAddr is the address to listen on for Raft RPCs
	ListenAddr string
}

// DefaultConfig returns a Config with sensible defaults
func DefaultConfig(id string, listenAddr string, peers []string) *Config {
	return &Config{
		ID:                id,
		Peers:             peers,
		ElectionTimeout:   150 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		DataDir:           "./data/raft",
		ListenAddr:        listenAddr,
	}
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.ID == "" {
		return ErrInvalidConfig("ID cannot be empty")
	}
	if c.ListenAddr == "" {
		return ErrInvalidConfig("ListenAddr cannot be empty")
	}
	if c.ElectionTimeout <= 0 {
		return ErrInvalidConfig("ElectionTimeout must be positive")
	}
	if c.HeartbeatInterval <= 0 {
		return ErrInvalidConfig("HeartbeatInterval must be positive")
	}
	if c.HeartbeatInterval >= c.ElectionTimeout {
		return ErrInvalidConfig("HeartbeatInterval must be less than ElectionTimeout")
	}
	return nil
}

// ErrInvalidConfig represents a configuration error
type ErrInvalidConfig string

func (e ErrInvalidConfig) Error() string {
	return "invalid config: " + string(e)
}
