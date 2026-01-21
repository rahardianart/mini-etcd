package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/rahardianart/mini-etcd/pkg/server"
	"github.com/rahardianart/mini-etcd/pkg/store"
	"github.com/rahardianart/mini-etcd/pkg/watch"
)

func main() {
	// Parse command line flags
	port := flag.Int("port", 8080, "HTTP server port")
	dataDir := flag.String("data-dir", "./data", "Directory for data storage")
	flag.Parse()

	// Setup logger
	logger := log.New(os.Stdout, "[mini-etcd] ", log.LstdFlags|log.Lshortfile)

	// Ensure data directory exists
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		logger.Fatalf("Failed to create data directory: %v", err)
	}

	// Initialize MVCC store with persistence
	aofPath := filepath.Join(*dataDir, "mini-etcd.aof")
	kvStore, err := store.NewMVCCStore(aofPath)
	if err != nil {
		logger.Fatalf("Failed to initialize store: %v", err)
	}
	logger.Printf("Initialized MVCC store at %s", aofPath)
	logger.Printf("Recovered %d keys from AOF (current revision: %d)", kvStore.RecoveredKeys(), kvStore.CurrentRevision())

	// Initialize WatchHub and connect to store
	watchHub := watch.NewWatchHub()
	kvStore.SetWatchHub(watchHub)
	logger.Printf("Watch mechanism enabled")

	// Create HTTP server
	srv := server.NewServer(kvStore, watchHub, logger)

	// Configure HTTP server
	// Note: WriteTimeout is 0 to support SSE streaming for watch
	httpServer := &http.Server{
		Addr:        fmt.Sprintf(":%d", *port),
		Handler:     srv,
		ReadTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second,
	}

	// Start server in goroutine
	go func() {
		logger.Printf("Starting server on port %d", *port)
		logger.Printf("Data directory: %s", *dataDir)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("Server error: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Println("Shutting down server...")

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Fatalf("Server forced to shutdown: %v", err)
	}

	// Close AOF store
	if err := kvStore.Close(); err != nil {
		logger.Printf("Error closing store: %v", err)
	}

	logger.Println("Server stopped")
}
