package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/rahardianart/mini-etcd/pkg/store"
	"github.com/rahardianart/mini-etcd/pkg/watch"
)

// Server handles HTTP requests for the KV store
type Server struct {
	store    *store.MVCCStore
	watchHub *watch.WatchHub
	mux      *http.ServeMux
	logger   *log.Logger
}

// NewServer creates a new HTTP server with the given store and watch hub
func NewServer(s *store.MVCCStore, hub *watch.WatchHub, logger *log.Logger) *Server {
	srv := &Server{
		store:    s,
		watchHub: hub,
		mux:      http.NewServeMux(),
		logger:   logger,
	}
	srv.routes()
	return srv
}

// routes sets up the HTTP routes
func (s *Server) routes() {
	s.mux.HandleFunc("/health", s.handleHealth)
	s.mux.HandleFunc("/kv/", s.handleKV)
	s.mux.HandleFunc("/kv", s.handleListKeys)
	s.mux.HandleFunc("/compact", s.handleCompact)
	s.mux.HandleFunc("/watch/", s.handleWatch)
	s.mux.HandleFunc("/watch", s.handleWatch)
}

// ServeHTTP implements http.Handler
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.logger.Printf("%s %s", r.Method, r.URL.Path)
	s.mux.ServeHTTP(w, r)
}

// Response types

type GetResponse struct {
	Key            string `json:"key"`
	Value          string `json:"value"` // base64 encoded
	Found          bool   `json:"found"`
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
	Version        int64  `json:"version,omitempty"`
}

type PutResponse struct {
	Key      string `json:"key"`
	Success  bool   `json:"success"`
	Revision int64  `json:"revision"`
}

type DeleteResponse struct {
	Key      string `json:"key"`
	Success  bool   `json:"success"`
	Revision int64  `json:"revision"`
}

type ListResponse struct {
	Keys     []string `json:"keys"`
	Count    int      `json:"count"`
	Revision int64    `json:"revision"`
}

type RangeResponse struct {
	KeyValues []KeyValueResponse `json:"kvs"`
	Count     int                `json:"count"`
	Revision  int64              `json:"revision"`
}

type KeyValueResponse struct {
	Key            string `json:"key"`
	Value          string `json:"value"` // base64 encoded
	CreateRevision int64  `json:"create_revision"`
	ModRevision    int64  `json:"mod_revision"`
	Version        int64  `json:"version"`
}

type CompactResponse struct {
	Revision int64 `json:"revision"`
	Success  bool  `json:"success"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

// handleHealth handles GET /health
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w, []string{http.MethodGet})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// handleListKeys handles GET /kv (list all keys or range query)
func (s *Server) handleListKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w, []string{http.MethodGet})
		return
	}

	prefix := r.URL.Query().Get("prefix")
	revisionStr := r.URL.Query().Get("revision")

	var revision int64
	if revisionStr != "" {
		var err error
		revision, err = strconv.ParseInt(revisionStr, 10, 64)
		if err != nil {
			s.errorResponse(w, http.StatusBadRequest, "invalid revision")
			return
		}
	}

	// Handle prefix query
	if prefix != "" {
		kvs := s.store.RangePrefix(prefix, revision)
		kvResponses := make([]KeyValueResponse, len(kvs))
		for i, kv := range kvs {
			kvResponses[i] = KeyValueResponse{
				Key:            kv.Key,
				Value:          base64.StdEncoding.EncodeToString(kv.Value),
				CreateRevision: kv.CreateRevision,
				ModRevision:    kv.ModRevision,
				Version:        kv.Version,
			}
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(RangeResponse{
			KeyValues: kvResponses,
			Count:     len(kvResponses),
			Revision:  s.store.CurrentRevision(),
		})
		return
	}

	// Simple key listing
	keys := s.store.Keys()
	if keys == nil {
		keys = []string{}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ListResponse{
		Keys:     keys,
		Count:    len(keys),
		Revision: s.store.CurrentRevision(),
	})
}

// handleKV handles /kv/{key} for GET, PUT, DELETE
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	// Extract key from path: /kv/{key}
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		s.errorResponse(w, http.StatusBadRequest, "key is required")
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGet(w, r, key)
	case http.MethodPut:
		s.handlePut(w, r, key)
	case http.MethodDelete:
		s.handleDelete(w, key)
	default:
		s.methodNotAllowed(w, []string{http.MethodGet, http.MethodPut, http.MethodDelete})
	}
}

// handleGet handles GET /kv/{key}
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	revisionStr := r.URL.Query().Get("revision")

	w.Header().Set("Content-Type", "application/json")

	if revisionStr != "" {
		// Point-in-time read
		revision, err := strconv.ParseInt(revisionStr, 10, 64)
		if err != nil {
			s.errorResponse(w, http.StatusBadRequest, "invalid revision")
			return
		}

		kv, found := s.store.GetAt(key, revision)
		if !found {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(GetResponse{
				Key:   key,
				Value: "",
				Found: false,
			})
			return
		}

		json.NewEncoder(w).Encode(GetResponse{
			Key:            key,
			Value:          base64.StdEncoding.EncodeToString(kv.Value),
			Found:          true,
			CreateRevision: kv.CreateRevision,
			ModRevision:    kv.ModRevision,
			Version:        kv.Version,
		})
		return
	}

	// Get current value
	kv, found := s.store.GetKeyValue(key)
	if !found {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(GetResponse{
			Key:   key,
			Value: "",
			Found: false,
		})
		return
	}

	json.NewEncoder(w).Encode(GetResponse{
		Key:            key,
		Value:          base64.StdEncoding.EncodeToString(kv.Value),
		Found:          true,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
	})
}

// handlePut handles PUT /kv/{key}
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.errorResponse(w, http.StatusBadRequest, "failed to read body")
		return
	}
	defer r.Body.Close()

	revision, err := s.store.PutWithRevision(key, body)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(PutResponse{
		Key:      key,
		Success:  true,
		Revision: revision,
	})
}

// handleDelete handles DELETE /kv/{key}
func (s *Server) handleDelete(w http.ResponseWriter, key string) {
	revision, err := s.store.DeleteWithRevision(key)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(DeleteResponse{
		Key:      key,
		Success:  true,
		Revision: revision,
	})
}

// handleCompact handles POST /compact
func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.methodNotAllowed(w, []string{http.MethodPost})
		return
	}

	revisionStr := r.URL.Query().Get("revision")
	if revisionStr == "" {
		s.errorResponse(w, http.StatusBadRequest, "revision is required")
		return
	}

	revision, err := strconv.ParseInt(revisionStr, 10, 64)
	if err != nil {
		s.errorResponse(w, http.StatusBadRequest, "invalid revision")
		return
	}

	if err := s.store.Compact(revision); err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(CompactResponse{
		Revision: revision,
		Success:  true,
	})
}

// Helper methods

func (s *Server) errorResponse(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}

func (s *Server) methodNotAllowed(w http.ResponseWriter, allowed []string) {
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	s.errorResponse(w, http.StatusMethodNotAllowed, "method not allowed")
}

// WatchEventResponse is the JSON response for watch events
type WatchEventResponse struct {
	Type           string `json:"type"`
	Key            string `json:"key"`
	Value          string `json:"value,omitempty"` // base64 encoded
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
	Version        int64  `json:"version,omitempty"`
	PrevValue      string `json:"prev_value,omitempty"` // base64 encoded
}

// handleWatch handles GET /watch/{key} with Server-Sent Events
func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w, []string{http.MethodGet})
		return
	}

	// Extract key from path
	key := strings.TrimPrefix(r.URL.Path, "/watch/")
	prefix := r.URL.Query().Get("prefix") == "true"

	var startRev int64
	if revStr := r.URL.Query().Get("revision"); revStr != "" {
		var err error
		startRev, err = strconv.ParseInt(revStr, 10, 64)
		if err != nil {
			s.errorResponse(w, http.StatusBadRequest, "invalid revision")
			return
		}
	}

	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		s.errorResponse(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	// Create watcher
	watcher := s.watchHub.Watch(key, prefix, startRev)
	defer watcher.Cancel()

	s.logger.Printf("Watch started: key=%s prefix=%v startRev=%d", key, prefix, startRev)

	// Send initial connected event
	fmt.Fprintf(w, "event: connected\ndata: {\"watching\":\"%s\",\"prefix\":%v}\n\n", key, prefix)
	flusher.Flush()

	// Stream events
	for {
		select {
		case event, ok := <-watcher.Events():
			if !ok {
				return
			}

			resp := WatchEventResponse{
				Type:           event.Type.String(),
				Key:            event.KV.Key,
				CreateRevision: event.KV.CreateRevision,
				ModRevision:    event.KV.ModRevision,
				Version:        event.KV.Version,
			}

			if event.KV.Value != nil {
				resp.Value = base64.StdEncoding.EncodeToString(event.KV.Value)
			}

			if event.PrevKV != nil && event.PrevKV.Value != nil {
				resp.PrevValue = base64.StdEncoding.EncodeToString(event.PrevKV.Value)
			}

			data, _ := json.Marshal(resp)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()

		case <-r.Context().Done():
			s.logger.Printf("Watch cancelled: key=%s", key)
			return
		}
	}
}
