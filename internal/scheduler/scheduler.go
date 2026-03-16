package scheduler

import (
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
)

// Strategy is the scheduling algorithm selection.
type Strategy string

const (
	StrategyFirstFit  Strategy = "first-fit"
	StrategyBestFit   Strategy = "best-fit"
	StrategyScoreBased Strategy = "score-based"
)

// ErrNoFit is returned when no node can accommodate the workload.
var ErrNoFit = errors.New("scheduler: no suitable node found")

// Decision captures a scheduler's placement decision.
type Decision struct {
	WorkloadID string
	NodeID     string
	NodeName   string
	Score      float64
	Strategy   Strategy
	Reason     string
}

// Scheduler assigns workloads to nodes using a pluggable strategy.
type Scheduler struct {
	strategy Strategy
	// usePredicatedResources uses EWMA-predicted rather than requested
	// resources for placement, enabling safe over-provisioning.
	usePredictedResources bool
	// overProvisioningGuard rejects scheduling if remaining headroom
	// on the target node falls below this fraction (0–1).
	overProvisioningGuard float64
}

// New creates a Scheduler from the given config values.
func New(strategy Strategy, usePredicted bool, guardFraction float64) *Scheduler {
	return &Scheduler{
		strategy:              strategy,
		usePredictedResources: usePredicted,
		overProvisioningGuard: guardFraction,
	}
}

// Schedule attempts to place w on one of the nodes.
// It returns the chosen node and a Decision record, or ErrNoFit.
func (s *Scheduler) Schedule(w *models.Workload, nodes []*models.Node) (*models.Node, *Decision, error) {
	// Determine the resource footprint used for capacity checking.
	res := w.Requested
	if s.usePredictedResources && w.PredictedEWMA.CPU > 0 {
		res = w.PredictedEWMA
	}

	candidates := s.filterNodes(nodes, res)
	if len(candidates) == 0 {
		return nil, nil, fmt.Errorf("%w for workload %s (cpu=%.0f mem=%.0f)",
			ErrNoFit, w.Name, res.CPU, res.Memory)
	}

	var (
		chosen *models.Node
		score  float64
	)

	switch s.strategy {
	case StrategyFirstFit:
		chosen = candidates[0]
		score = 1.0
	case StrategyBestFit:
		chosen, score = s.bestFit(candidates, res)
	case StrategyScoreBased:
		chosen, score = s.scoreBased(candidates, res)
	default:
		chosen, score = s.scoreBased(candidates, res)
	}

	// Guard: ensure post-placement headroom of the chosen node
	// stays above the configured fraction.
	postCPUUsed := (chosen.UsedCPU + res.CPU) / chosen.TotalCPU
	postMemUsed := (chosen.UsedMemory + res.Memory) / chosen.TotalMemory
	if postCPUUsed > (1.0-s.overProvisioningGuard) || postMemUsed > (1.0-s.overProvisioningGuard) {
		return nil, nil, fmt.Errorf("%w: placement on %s would breach headroom guard (%.0f%%)",
			ErrNoFit, chosen.Name, s.overProvisioningGuard*100)
	}

	dec := &Decision{
		WorkloadID: w.ID,
		NodeID:     chosen.ID,
		NodeName:   chosen.Name,
		Score:      score,
		Strategy:   s.strategy,
		Reason:     fmt.Sprintf("strategy=%s predicted=%v", s.strategy, s.usePredictedResources),
	}
	return chosen, dec, nil
}

// filterNodes returns nodes that can satisfy the given resource ask.
func (s *Scheduler) filterNodes(nodes []*models.Node, res models.Resources) []*models.Node {
	out := make([]*models.Node, 0, len(nodes))
	for _, n := range nodes {
		n.RLock()
		fits := n.AvailableCPU() >= res.CPU && n.AvailableMemory() >= res.Memory
		n.RUnlock()
		if fits {
			out = append(out, n)
		}
	}
	return out
}

// bestFit picks the node with the least remaining capacity after placement.
// This minimises fragmentation, mirroring Kubernetes bin-packing.
func (s *Scheduler) bestFit(nodes []*models.Node, res models.Resources) (*models.Node, float64) {
	sort.Slice(nodes, func(i, j int) bool {
		remI := nodes[i].AvailableCPU() - res.CPU + nodes[i].AvailableMemory() - res.Memory
		remJ := nodes[j].AvailableCPU() - res.CPU + nodes[j].AvailableMemory() - res.Memory
		return remI < remJ
	})
	return nodes[0], 1.0 - ((nodes[0].AvailableCPU()-res.CPU)/nodes[0].TotalCPU)
}

// scoreBased scores each node on a balanced CPU + memory utilization metric
// and picks the highest-scored (most loaded without overflow) node.
func (s *Scheduler) scoreBased(nodes []*models.Node, res models.Resources) (*models.Node, float64) {
	best := nodes[0]
	bestScore := -math.MaxFloat64

	for _, n := range nodes {
		n.RLock()
		cpuScore := (n.UsedCPU + res.CPU) / n.TotalCPU
		memScore := (n.UsedMemory + res.Memory) / n.TotalMemory
		// Balanced score: geometric mean of projected utilizations.
		score := (cpuScore + memScore) / 2.0
		n.RUnlock()

		if score > bestScore {
			bestScore = score
			best = n
		}
	}
	return best, bestScore
}
