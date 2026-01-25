package raft

import (
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig("node1", ":8080", []string{"node2:8080", "node3:8080"})

	if config.ID != "node1" {
		t.Errorf("expected ID 'node1', got '%s'", config.ID)
	}
	if config.ListenAddr != ":8080" {
		t.Errorf("expected ListenAddr ':8080', got '%s'", config.ListenAddr)
	}
	if len(config.Peers) != 2 {
		t.Errorf("expected 2 peers, got %d", len(config.Peers))
	}
	if config.ElectionTimeout != 150*time.Millisecond {
		t.Errorf("expected ElectionTimeout 150ms, got %v", config.ElectionTimeout)
	}
	if config.HeartbeatInterval != 50*time.Millisecond {
		t.Errorf("expected HeartbeatInterval 50ms, got %v", config.HeartbeatInterval)
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		config  *Config
		wantErr bool
	}{
		{
			name:    "valid config",
			config:  DefaultConfig("node1", ":8080", nil),
			wantErr: false,
		},
		{
			name: "empty ID",
			config: &Config{
				ID:                "",
				ListenAddr:        ":8080",
				ElectionTimeout:   150 * time.Millisecond,
				HeartbeatInterval: 50 * time.Millisecond,
			},
			wantErr: true,
		},
		{
			name: "empty ListenAddr",
			config: &Config{
				ID:                "node1",
				ListenAddr:        "",
				ElectionTimeout:   150 * time.Millisecond,
				HeartbeatInterval: 50 * time.Millisecond,
			},
			wantErr: true,
		},
		{
			name: "zero ElectionTimeout",
			config: &Config{
				ID:                "node1",
				ListenAddr:        ":8080",
				ElectionTimeout:   0,
				HeartbeatInterval: 50 * time.Millisecond,
			},
			wantErr: true,
		},
		{
			name: "zero HeartbeatInterval",
			config: &Config{
				ID:                "node1",
				ListenAddr:        ":8080",
				ElectionTimeout:   150 * time.Millisecond,
				HeartbeatInterval: 0,
			},
			wantErr: true,
		},
		{
			name: "HeartbeatInterval >= ElectionTimeout",
			config: &Config{
				ID:                "node1",
				ListenAddr:        ":8080",
				ElectionTimeout:   50 * time.Millisecond,
				HeartbeatInterval: 100 * time.Millisecond,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestErrInvalidConfig(t *testing.T) {
	err := ErrInvalidConfig("test error")
	expected := "invalid config: test error"
	if err.Error() != expected {
		t.Errorf("expected '%s', got '%s'", expected, err.Error())
	}
}
