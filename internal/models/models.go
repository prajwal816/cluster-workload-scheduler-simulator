package models

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

// WorkloadState represents the lifecycle state of a workload.
type WorkloadState string

const (
	StatePending   WorkloadState = "pending"
	StateScheduled WorkloadState = "scheduled"
	StateRunning   WorkloadState = "running"
	StateThrottled WorkloadState = "throttled"
	StateCompleted WorkloadState = "completed"
	StateEvicted   WorkloadState = "evicted"
	StateRejected  WorkloadState = "rejected"
)

// Resources represents a CPU (millicores) and memory (MiB) pair.
type Resources struct {
	CPU    float64 `json:"cpu_millicores"` // e.g. 500 = 0.5 vCPU
	Memory float64 `json:"memory_mib"`
}

// Workload models a single schedulable job/pod with requested,
// actual, and predicted resource envelopes.
type Workload struct {
	ID            string        `json:"id"`
	Name          string        `json:"name"`
	Priority      int           `json:"priority"` // 1 (lowest) – 10 (highest)
	Requested     Resources     `json:"requested"`
	Actual        Resources     `json:"actual"`         // live simulated usage
	PredictedEWMA Resources     `json:"predicted_ewma"` // EWMA-smoothed prediction
	SoftLimit     Resources     `json:"soft_limit"`
	HardLimit     Resources     `json:"hard_limit"`
	State         WorkloadState `json:"state"`
	NodeID        string        `json:"node_id,omitempty"`
	ScheduledAt   *time.Time    `json:"scheduled_at,omitempty"`
	CompletedAt   *time.Time    `json:"completed_at,omitempty"`
	DurationTicks int           `json:"duration_ticks"` // simulation ticks before completion
	TicksElapsed  int           `json:"ticks_elapsed"`
	ThrottleCount int           `json:"throttle_count"`

	mu sync.RWMutex `json:"-"`
}

// NewWorkload creates a Workload with sane defaults.
func NewWorkload(name string, req Resources, priority, durationTicks int) *Workload {
	return &Workload{
		ID:            uuid.New().String(),
		Name:          name,
		Priority:      priority,
		Requested:     req,
		Actual:        req,
		PredictedEWMA: req,
		// soft limit = 110% of requested; hard limit = 130%
		SoftLimit:     Resources{CPU: req.CPU * 1.1, Memory: req.Memory * 1.1},
		HardLimit:     Resources{CPU: req.CPU * 1.3, Memory: req.Memory * 1.3},
		State:         StatePending,
		DurationTicks: durationTicks,
	}
}

// Lock / Unlock helpers for safe concurrent access.
func (w *Workload) Lock()    { w.mu.Lock() }
func (w *Workload) Unlock()  { w.mu.Unlock() }
func (w *Workload) RLock()   { w.mu.RLock() }
func (w *Workload) RUnlock() { w.mu.RUnlock() }

// ------------------------------------------------------------------

// Node models a single cluster node with its capacity and assignments.
type Node struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	TotalCPU    float64     `json:"total_cpu_millicores"`
	TotalMemory float64     `json:"total_memory_mib"`
	UsedCPU     float64     `json:"used_cpu_millicores"`
	UsedMemory  float64     `json:"used_memory_mib"`
	Workloads   []*Workload `json:"workloads"`

	mu sync.RWMutex `json:"-"`
}

// NewNode creates a node with the given capacity.
func NewNode(id, name string, cpu, memory float64) *Node {
	return &Node{
		ID:          id,
		Name:        name,
		TotalCPU:    cpu,
		TotalMemory: memory,
		Workloads:   make([]*Workload, 0),
	}
}

func (n *Node) Lock()    { n.mu.Lock() }
func (n *Node) Unlock()  { n.mu.Unlock() }
func (n *Node) RLock()   { n.mu.RLock() }
func (n *Node) RUnlock() { n.mu.RUnlock() }

// AvailableCPU returns the remaining allocatable CPU on this node.
func (n *Node) AvailableCPU() float64 { return n.TotalCPU - n.UsedCPU }

// AvailableMemory returns the remaining allocatable memory on this node.
func (n *Node) AvailableMemory() float64 { return n.TotalMemory - n.UsedMemory }

// CPUUtilizationPct returns CPU utilization as a percentage.
func (n *Node) CPUUtilizationPct() float64 {
	if n.TotalCPU == 0 {
		return 0
	}
	return (n.UsedCPU / n.TotalCPU) * 100.0
}

// MemUtilizationPct returns memory utilization as a percentage.
func (n *Node) MemUtilizationPct() float64 {
	if n.TotalMemory == 0 {
		return 0
	}
	return (n.UsedMemory / n.TotalMemory) * 100.0
}

// ------------------------------------------------------------------

// Event captures a significant simulation lifecycle event.
type Event struct {
	Timestamp  time.Time     `json:"timestamp"`
	Type       string        `json:"type"` // scheduled, throttled, evicted, completed, rejected
	WorkloadID string        `json:"workload_id"`
	NodeID     string        `json:"node_id,omitempty"`
	Message    string        `json:"message"`
	State      WorkloadState `json:"state"`
}
