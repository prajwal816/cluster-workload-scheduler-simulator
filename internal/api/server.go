package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/metrics"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/simulation"
)

// Server wraps the HTTP router and its dependencies.
type Server struct {
	engine  *simulation.Engine
	metrics *metrics.Store
	router  chi.Router
}

// New builds the fully wired HTTP server.
func New(eng *simulation.Engine, m *metrics.Store) *Server {
	s := &Server{engine: eng, metrics: m}
	s.router = s.buildRouter()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

func (s *Server) buildRouter() chi.Router {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(10 * time.Second))

	r.Get("/health", s.health)

	// Workloads
	r.Post("/workloads", s.submitWorkload)
	r.Get("/workloads", s.listWorkloads)

	// Nodes
	r.Get("/nodes", s.listNodes)

	// Metrics
	r.Get("/metrics", s.getMetrics)

	// Events
	r.Get("/events", s.listEvents)

	// Simulation control
	r.Post("/simulation/start", s.startSimulation)
	r.Post("/simulation/stop", s.stopSimulation)
	r.Post("/simulation/reset", s.resetSimulation)

	return r
}

// -----------------------------------------------------------------
// Handlers
// -----------------------------------------------------------------

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"running": s.engine.IsRunning(),
		"time":    time.Now().UTC(),
	})
}

// submitWorkloadRequest is the deserialized body for POST /workloads.
type submitWorkloadRequest struct {
	Name          string  `json:"name"`
	CPURequest    float64 `json:"cpu_request_millicores"` // e.g. 500
	MemoryRequest float64 `json:"memory_request_mib"`     // e.g. 256
	Priority      int     `json:"priority"`               // 1–10
	DurationTicks int     `json:"duration_ticks"`         // how many ticks until completion
}

func (s *Server) submitWorkload(w http.ResponseWriter, r *http.Request) {
	var req submitWorkloadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if req.Name == "" {
		respondErr(w, http.StatusBadRequest, "name is required")
		return
	}
	if req.CPURequest <= 0 || req.MemoryRequest <= 0 {
		respondErr(w, http.StatusBadRequest, "cpu_request_millicores and memory_request_mib must be positive")
		return
	}
	if req.DurationTicks <= 0 {
		req.DurationTicks = 20
	}
	if req.Priority < 1 || req.Priority > 10 {
		req.Priority = 5
	}

	wl := models.NewWorkload(req.Name, models.Resources{
		CPU:    req.CPURequest,
		Memory: req.MemoryRequest,
	}, req.Priority, req.DurationTicks)

	s.engine.Submit(wl)
	slog.Info("workload submitted via API", "id", wl.ID, "name", wl.Name)
	respond(w, http.StatusAccepted, map[string]any{
		"message":     "workload queued for scheduling",
		"workload_id": wl.ID,
	})
}

func (s *Server) listWorkloads(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, s.engine.AllWorkloads())
}

func (s *Server) listNodes(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, s.engine.Nodes())
}

func (s *Server) getMetrics(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, s.metrics.Snapshot())
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, s.engine.Events())
}

func (s *Server) startSimulation(w http.ResponseWriter, r *http.Request) {
	if err := s.engine.Start(r.Context()); err != nil {
		respondErr(w, http.StatusConflict, err.Error())
		return
	}
	respond(w, http.StatusOK, map[string]string{"status": "started"})
}

func (s *Server) stopSimulation(w http.ResponseWriter, r *http.Request) {
	s.engine.Stop()
	respond(w, http.StatusOK, map[string]string{"status": "stopped"})
}

func (s *Server) resetSimulation(w http.ResponseWriter, r *http.Request) {
	s.engine.Reset()
	respond(w, http.StatusOK, map[string]string{"status": "reset"})
}

// -----------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("failed to encode response", "err", err)
	}
}

func respondErr(w http.ResponseWriter, status int, msg string) {
	respond(w, status, map[string]string{"error": msg})
}
