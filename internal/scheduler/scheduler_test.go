package scheduler_test

import (
	"testing"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/scheduler"
)

func makeNodes(count int, cpu, mem float64) []*models.Node {
	nodes := make([]*models.Node, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("node-%02d", i+1)
		nodes[i] = models.NewNode(id, id, cpu, mem)
	}
	return nodes
}

func TestScheduler_FirstFit_PlacesOnFirstAvailableNode(t *testing.T) {
	nodes := makeNodes(3, 4000, 8192)
	// Pre-fill node-01 so it's almost full.
	nodes[0].UsedCPU = 3800
	nodes[0].UsedMemory = 8000

	sched := scheduler.New(scheduler.StrategyFirstFit, false, 0.05)
	wl := models.NewWorkload("test-wl", models.Resources{CPU: 500, Memory: 512}, 5, 10)
	chosen, dec, err := sched.Schedule(wl, nodes)

	if err != nil {
		t.Fatalf("expected successful placement, got: %v", err)
	}
	if chosen.ID != "node-02" {
		t.Errorf("expected node-02 (first that fits), got %s", chosen.ID)
	}
	if dec == nil {
		t.Fatal("decision must not be nil")
	}
}

func TestScheduler_BestFit_PacksTightly(t *testing.T) {
	nodes := makeNodes(3, 4000, 8192)
	// node-01: 3500/4000 CPU used (tight but fits 400)
	// node-02: 0/4000 CPU used (lots of space)
	nodes[0].UsedCPU = 3500
	nodes[0].UsedMemory = 7000

	sched := scheduler.New(scheduler.StrategyBestFit, false, 0.02)
	wl := models.NewWorkload("test-wl", models.Resources{CPU: 400, Memory: 512}, 5, 10)
	chosen, _, err := sched.Schedule(wl, nodes)
	if err != nil {
		t.Fatalf("expected placement: %v", err)
	}
	// Best-fit should pick node-01 (smallest remaining space after placement).
	if chosen.ID != "node-01" {
		t.Errorf("expected node-01 (best-fit tightly packed), got %s", chosen.ID)
	}
}

func TestScheduler_NoFit_ReturnsError(t *testing.T) {
	nodes := makeNodes(2, 1000, 2048)
	// Completely fill both nodes.
	for _, n := range nodes {
		n.UsedCPU = 1000
		n.UsedMemory = 2048
	}
	sched := scheduler.New(scheduler.StrategyFirstFit, false, 0.05)
	wl := models.NewWorkload("big-wl", models.Resources{CPU: 500, Memory: 256}, 5, 10)
	_, _, err := sched.Schedule(wl, nodes)
	if err == nil {
		t.Fatal("expected ErrNoFit, got nil")
	}
}

func TestScheduler_GuardRejects_WhenHeadroomTooLow(t *testing.T) {
	nodes := makeNodes(2, 1000, 2048)
	// node sits at 85% CPU; placing 100m more pushes to 95% which
	// breaches the 10% guard (requires ≥10% free = ≤90% used).
	nodes[0].UsedCPU = 850

	sched := scheduler.New(scheduler.StrategyFirstFit, false, 0.10)
	wl := models.NewWorkload("guard-wl", models.Resources{CPU: 100, Memory: 64}, 5, 10)
	_, _, err := sched.Schedule(wl, nodes)
	if err == nil {
		t.Error("expected rejection due to headroom guard breach")
	}
}
