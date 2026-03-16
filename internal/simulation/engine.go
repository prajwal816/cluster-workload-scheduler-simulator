package simulation

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/metrics"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/prediction"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/scheduler"
)

// Config holds simulation-level parameters, typically loaded from YAML.
type Config struct {
	TickInterval          time.Duration `yaml:"tick_interval"`
	EWMAAlpha             float64       `yaml:"ewma_alpha"`
	SchedulerStrategy     scheduler.Strategy `yaml:"scheduler_strategy"`
	UsePredictedResources bool          `yaml:"use_predicted_resources"`
	OverProvisionGuard    float64       `yaml:"over_provision_guard_fraction"`
	Seed                  int64         `yaml:"seed"`
}

// DefaultConfig returns sensible defaults for local development.
func DefaultConfig() Config {
	return Config{
		TickInterval:          500 * time.Millisecond,
		EWMAAlpha:             0.2,
		SchedulerStrategy:     scheduler.StrategyScoreBased,
		UsePredictedResources: true,
		OverProvisionGuard:    0.10,
		Seed:                  42,
	}
}

// Engine is the core simulation loop. It manages nodes, workloads,
// the scheduler, EWMA predictors, and event/metrics emission.
type Engine struct {
	cfg        Config
	nodes      []*models.Node
	workloadQ  chan *models.Workload
	events     []models.Event
	metrics    *metrics.Store
	scheduler  *scheduler.Scheduler
	predictors map[string]*prediction.ResourcePredictor // keyed by workload ID
	rng        *rand.Rand

	mu      sync.RWMutex
	running bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// New creates a simulation Engine with the given configuration and pre-built nodes.
func New(cfg Config, nodes []*models.Node, m *metrics.Store) *Engine {
	sched := scheduler.New(cfg.SchedulerStrategy, cfg.UsePredictedResources, cfg.OverProvisionGuard)
	return &Engine{
		cfg:        cfg,
		nodes:      nodes,
		workloadQ:  make(chan *models.Workload, 256),
		events:     make([]models.Event, 0, 512),
		metrics:    m,
		scheduler:  sched,
		predictors: make(map[string]*prediction.ResourcePredictor),
		rng:        rand.New(rand.NewSource(cfg.Seed)),
		stopCh:     make(chan struct{}),
	}
}

// Submit queues a workload for scheduling. It is non-blocking.
func (e *Engine) Submit(w *models.Workload) {
	e.workloadQ <- w
}

// Start launches the simulation tick loop in a goroutine.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return fmt.Errorf("simulation already running")
	}
	e.running = true
	e.stopCh = make(chan struct{})
	e.mu.Unlock()

	e.wg.Add(1)
	go e.loop(ctx)
	slog.Info("simulation started", "strategy", e.cfg.SchedulerStrategy,
		"tick_interval", e.cfg.TickInterval)
	return nil
}

// Stop halts the simulation loop gracefully.
func (e *Engine) Stop() {
	e.mu.Lock()
	if !e.running {
		e.mu.Unlock()
		return
	}
	e.running = false
	e.mu.Unlock()
	close(e.stopCh)
	e.wg.Wait()
	slog.Info("simulation stopped")
}

// IsRunning reports whether the engine is active.
func (e *Engine) IsRunning() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.running
}

// Nodes returns a snapshot of the current node states.
func (e *Engine) Nodes() []*models.Node { return e.nodes }

// Events returns a snapshot of all recorded events.
func (e *Engine) Events() []models.Event {
	e.mu.RLock()
	defer e.mu.RUnlock()
	cp := make([]models.Event, len(e.events))
	copy(cp, e.events)
	return cp
}

// AllWorkloads returns every workload currently tracked across all nodes,
// plus those still in the pending queue.
func (e *Engine) AllWorkloads() []*models.Workload {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []*models.Workload
	for _, n := range e.nodes {
		n.RLock()
		out = append(out, n.Workloads...)
		n.RUnlock()
	}
	return out
}

// Reset stops the simulation and clears all state.
func (e *Engine) Reset() {
	e.Stop()
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, n := range e.nodes {
		n.Lock()
		n.UsedCPU = 0
		n.UsedMemory = 0
		n.Workloads = n.Workloads[:0]
		n.Unlock()
	}
	e.events = e.events[:0]
	e.predictors = make(map[string]*prediction.ResourcePredictor)
	e.metrics.Reset()
	// drain the queue
	for len(e.workloadQ) > 0 {
		<-e.workloadQ
	}
	e.stopCh = make(chan struct{})
	slog.Info("simulation reset")
}

// -----------------------------------------------------------------
// Internal tick loop
// -----------------------------------------------------------------

func (e *Engine) loop(ctx context.Context) {
	defer e.wg.Done()
	ticker := time.NewTicker(e.cfg.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.tick()
		}
	}
}

func (e *Engine) tick() {
	// 1. Drain newly submitted workloads and attempt scheduling.
	for {
		select {
		case w := <-e.workloadQ:
			e.schedule(w)
		default:
			goto doneScheduling
		}
	}
doneScheduling:

	// 2. Advance all running workloads: simulate usage, update EWMA,
	//    enforce CGroup-inspired limits, check completion.
	e.mu.Lock()
	defer e.mu.Unlock()

	totalCPUCapacity := 0.0
	totalMemCapacity := 0.0
	totalCPUUsed := 0.0
	totalMemUsed := 0.0

	for _, n := range e.nodes {
		n.Lock()
		totalCPUCapacity += n.TotalCPU
		totalMemCapacity += n.TotalMemory

		// Reset observed usage; recompute from active workloads.
		n.UsedCPU = 0
		n.UsedMemory = 0

		surviving := n.Workloads[:0]
		for _, w := range n.Workloads {
			w.Lock()
			if w.State == StateRunning || w.State == StateThrottled {
				// Simulate usage drift around the requested value (±20%).
				w.Actual.CPU = e.jitter(w.Requested.CPU, 0.20)
				w.Actual.Memory = e.jitter(w.Requested.Memory, 0.10)

				// Update EWMA predictor.
				pred, ok := e.predictors[w.ID]
				if !ok {
					pred = prediction.NewResourcePredictor(e.cfg.EWMAAlpha)
					e.predictors[w.ID] = pred
				}
				pCPU, pMem := pred.Update(w.Actual.CPU, w.Actual.Memory)
				w.PredictedEWMA.CPU = pCPU
				w.PredictedEWMA.Memory = pMem

				// CGroup-inspired enforcement.
				if w.Actual.CPU > w.HardLimit.CPU {
					// Hard CPU limit breached → throttle.
					w.State = StateThrottled
					w.ThrottleCount++
					e.metrics.IncThrottleCount()
					e.appendEvent(models.Event{
						Type: "throttled", WorkloadID: w.ID, NodeID: n.ID,
						State:   StateThrottled,
						Message: fmt.Sprintf("CPU %.0fm > hard limit %.0fm", w.Actual.CPU, w.HardLimit.CPU),
					})
				} else if w.Actual.Memory > w.HardLimit.Memory {
					// Hard memory limit breached → OOM eviction.
					w.State = StateEvicted
					e.metrics.IncEvictionCount()
					now := time.Now()
					w.CompletedAt = &now
					e.appendEvent(models.Event{
						Type: "evicted", WorkloadID: w.ID, NodeID: n.ID,
						State:   StateEvicted,
						Message: fmt.Sprintf("OOM: mem %.0fMiB > hard %.0fMiB", w.Actual.Memory, w.HardLimit.Memory),
					})
					w.Unlock()
					continue // drop from node
				} else if w.State == StateThrottled && w.Actual.CPU <= w.SoftLimit.CPU {
					// Recovered from throttle.
					w.State = StateRunning
				}

				// Advance lifecycle clock.
				w.TicksElapsed++
				if w.TicksElapsed >= w.DurationTicks && w.State != StateThrottled {
					w.State = StateCompleted
					now := time.Now()
					w.CompletedAt = &now
					e.metrics.IncCompletedCount()
					e.appendEvent(models.Event{
						Type: "completed", WorkloadID: w.ID, NodeID: n.ID,
						State:   StateCompleted,
						Message: "workload completed normally",
					})
					w.Unlock()
					continue // drop from node
				}

				n.UsedCPU += w.Actual.CPU
				n.UsedMemory += w.Actual.Memory
				surviving = append(surviving, w)
			}
			w.Unlock()
		}
		n.Workloads = surviving
		totalCPUUsed += n.UsedCPU
		totalMemUsed += n.UsedMemory
		n.Unlock()
	}

	// 3. Update cluster-wide utilization metrics.
	if totalCPUCapacity > 0 {
		cpuUtil := (totalCPUUsed / totalCPUCapacity) * 100.0
		memUtil := (totalMemUsed / totalMemCapacity) * 100.0
		e.metrics.SetClusterUtilization(cpuUtil, memUtil)
	}
}

// schedule attempts to place a single workload and records the outcome.
func (e *Engine) schedule(w *models.Workload) {
	node, dec, err := e.scheduler.Schedule(w, e.nodes)
	if err != nil {
		w.Lock()
		w.State = StateRejected
		w.Unlock()
		e.metrics.IncRejectedCount()
		e.mu.Lock()
		e.appendEvent(models.Event{
			Type: "rejected", WorkloadID: w.ID,
			State:   StateRejected,
			Message: err.Error(),
		})
		e.mu.Unlock()
		slog.Warn("workload rejected", "id", w.ID, "name", w.Name, "reason", err)
		return
	}

	node.Lock()
	w.Lock()

	node.UsedCPU += w.Requested.CPU
	node.UsedMemory += w.Requested.Memory
	w.NodeID = node.ID
	now := time.Now()
	w.ScheduledAt = &now
	w.State = StateRunning
	node.Workloads = append(node.Workloads, w)

	w.Unlock()
	node.Unlock()

	e.metrics.IncScheduledCount()
	e.mu.Lock()
	e.appendEvent(models.Event{
		Type:     "scheduled",
		WorkloadID: w.ID,
		NodeID:   dec.NodeID,
		State:    StateRunning,
		Message:  fmt.Sprintf("placed on %s score=%.3f strategy=%s", dec.NodeName, dec.Score, dec.Strategy),
	})
	e.mu.Unlock()
	slog.Info("workload scheduled", "id", w.ID, "name", w.Name,
		"node", dec.NodeName, "score", fmt.Sprintf("%.3f", dec.Score))
}

// appendEvent appends an event, caller must hold e.mu.Lock().
func (e *Engine) appendEvent(ev models.Event) {
	ev.Timestamp = time.Now()
	e.events = append(e.events, ev)
}

// jitter returns a value within ±fraction of base, always positive.
func (e *Engine) jitter(base, fraction float64) float64 {
	delta := base * fraction * (2*e.rng.Float64() - 1)
	return math.Max(base+delta, 1)
}

// Re-export state constants from models for convenience.
const (
	StateRunning   = models.StateRunning
	StateThrottled = models.StateThrottled
	StateEvicted   = models.StateEvicted
	StateCompleted = models.StateCompleted
	StateRejected  = models.StateRejected
)
