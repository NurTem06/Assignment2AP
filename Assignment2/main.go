package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Server holds shared resources
type Server struct {
	mu       sync.Mutex
	data     map[string]string
	requests int
}

// Constructor
func NewServer() *Server {
	return &Server{
		data: make(map[string]string),
	}
}

// POST /data
func (s *Server) postDataHandler(w http.ResponseWriter, r *http.Request) {
	s.incrementRequests()

	var payload map[string]string
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	for k, v := range payload {
		s.data[k] = v
	}
	s.mu.Unlock()

	w.WriteHeader(http.StatusCreated)
}

// GET /data
func (s *Server) getDataHandler(w http.ResponseWriter, r *http.Request) {
	s.incrementRequests()

	s.mu.Lock()
	defer s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.data)
}

// DELETE /data/{key}
func (s *Server) deleteDataHandler(w http.ResponseWriter, r *http.Request) {
	s.incrementRequests()

	key := r.PathValue("key")

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.data[key]; !ok {
		http.Error(w, "Key not found", http.StatusNotFound)
		return
	}

	delete(s.data, key)
	w.WriteHeader(http.StatusNoContent)
}

// GET /stats
func (s *Server) statsHandler(w http.ResponseWriter, r *http.Request) {
	s.incrementRequests()

	s.mu.Lock()
	defer s.mu.Unlock()

	stats := map[string]int{
		"total_requests": s.requests,
		"database_size":  len(s.data),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// Increment request counter safely
func (s *Server) incrementRequests() {
	s.mu.Lock()
	s.requests++
	s.mu.Unlock()
}

// Background worker
func (s *Server) startBackgroundWorker(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.mu.Lock()
			fmt.Printf(
				"[Worker] Requests: %d | Database size: %d\n",
				s.requests,
				len(s.data),
			)
			s.mu.Unlock()
		case <-ctx.Done():
			fmt.Println("[Worker] Stopped")
			return
		}
	}
}

func main() {
	serverLogic := NewServer()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /data", serverLogic.postDataHandler)
	mux.HandleFunc("GET /data", serverLogic.getDataHandler)
	mux.HandleFunc("DELETE /data/{key}", serverLogic.deleteDataHandler)
	mux.HandleFunc("GET /stats", serverLogic.statsHandler)

	httpServer := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	ctx, cancel := context.WithCancel(context.Background())
	go serverLogic.startBackgroundWorker(ctx)

	go func() {
		fmt.Println("Server started on :8080")
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ListenAndServe error: %v", err)
		}
	}()

	// Graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	fmt.Println("\nShutting down server...")
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("Server shutdown failed: %v", err)
	}

	fmt.Println("Server exited cleanly")
}
