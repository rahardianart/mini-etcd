package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Transport handles RPC communication between Raft nodes
type Transport interface {
	// RequestVote sends a RequestVote RPC to a peer
	RequestVote(peer string, req *RequestVoteRequest) (*RequestVoteResponse, error)

	// AppendEntries sends an AppendEntries RPC to a peer
	AppendEntries(peer string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)

	// RequestVoteCh returns channel for incoming RequestVote RPCs
	RequestVoteCh() <-chan *RequestVoteRPC

	// AppendEntriesCh returns channel for incoming AppendEntries RPCs
	AppendEntriesCh() <-chan *AppendEntriesRPC

	// Start starts the transport server
	Start() error

	// Stop stops the transport server
	Stop() error
}

// HTTPTransport implements Transport using HTTP
type HTTPTransport struct {
	addr            string
	requestVoteCh   chan *RequestVoteRPC
	appendEntriesCh chan *AppendEntriesRPC
	client          *http.Client
	server          *http.Server
	mu              sync.Mutex
	running         bool
}

// NewHTTPTransport creates a new HTTP transport
func NewHTTPTransport(addr string) *HTTPTransport {
	return &HTTPTransport{
		addr:            addr,
		requestVoteCh:   make(chan *RequestVoteRPC, 100),
		appendEntriesCh: make(chan *AppendEntriesRPC, 100),
		client: &http.Client{
			Timeout: 100 * time.Millisecond,
		},
	}
}

// Start starts the HTTP server for receiving RPCs
func (t *HTTPTransport) Start() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.running {
		return nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/raft/vote", t.handleRequestVote)
	mux.HandleFunc("/raft/append", t.handleAppendEntries)

	t.server = &http.Server{
		Addr:    t.addr,
		Handler: mux,
	}

	go func() {
		if err := t.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			// Log error but don't panic - server might be stopping
		}
	}()

	t.running = true
	return nil
}

// Stop stops the HTTP server
func (t *HTTPTransport) Stop() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.running {
		return nil
	}

	t.running = false
	if t.server != nil {
		return t.server.Close()
	}
	return nil
}

// RequestVoteCh returns the channel for incoming RequestVote RPCs
func (t *HTTPTransport) RequestVoteCh() <-chan *RequestVoteRPC {
	return t.requestVoteCh
}

// AppendEntriesCh returns the channel for incoming AppendEntries RPCs
func (t *HTTPTransport) AppendEntriesCh() <-chan *AppendEntriesRPC {
	return t.appendEntriesCh
}

// RequestVote sends a RequestVote RPC to a peer
func (t *HTTPTransport) RequestVote(peer string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	url := fmt.Sprintf("http://%s/raft/vote", peer)
	resp, err := t.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	var voteResp RequestVoteResponse
	if err := json.NewDecoder(resp.Body).Decode(&voteResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &voteResp, nil
}

// AppendEntries sends an AppendEntries RPC to a peer
func (t *HTTPTransport) AppendEntries(peer string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	url := fmt.Sprintf("http://%s/raft/append", peer)
	resp, err := t.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	var appendResp AppendEntriesResponse
	if err := json.NewDecoder(resp.Body).Decode(&appendResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &appendResp, nil
}

// handleRequestVote handles incoming RequestVote RPCs
func (t *HTTPTransport) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	var req RequestVoteRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "failed to parse request", http.StatusBadRequest)
		return
	}

	// Create RPC with response channel
	respCh := make(chan *RequestVoteResponse, 1)
	rpc := &RequestVoteRPC{
		Request:    &req,
		ResponseCh: respCh,
	}

	// Send to processing channel
	select {
	case t.requestVoteCh <- rpc:
	default:
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}

	// Wait for response
	select {
	case resp := <-respCh:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	case <-time.After(500 * time.Millisecond):
		http.Error(w, "timeout", http.StatusGatewayTimeout)
	}
}

// handleAppendEntries handles incoming AppendEntries RPCs
func (t *HTTPTransport) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	var req AppendEntriesRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "failed to parse request", http.StatusBadRequest)
		return
	}

	// Create RPC with response channel
	respCh := make(chan *AppendEntriesResponse, 1)
	rpc := &AppendEntriesRPC{
		Request:    &req,
		ResponseCh: respCh,
	}

	// Send to processing channel
	select {
	case t.appendEntriesCh <- rpc:
	default:
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}

	// Wait for response
	select {
	case resp := <-respCh:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	case <-time.After(500 * time.Millisecond):
		http.Error(w, "timeout", http.StatusGatewayTimeout)
	}
}
