package generator

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/simulation"
)

// Generator continuously submits synthetic workloads to the engine
// at a configurable rate, simulating cluster traffic.
type Generator struct {
	engine    *simulation.Engine
	rng       *rand.Rand
	stopCh    chan struct{}
	burstSize int
	interval  time.Duration
}

// New creates a Generator that submits burstSize workloads every interval.
func New(engine *simulation.Engine, seed int64, burstSize int, interval time.Duration) *Generator {
	return &Generator{
		engine:    engine,
		rng:       rand.New(rand.NewSource(seed)),
		burstSize: burstSize,
		interval:  interval,
		stopCh:    make(chan struct{}),
	}
}

// Start begins the background workload generation loop.
func (g *Generator) Start() {
	go g.loop()
}

// Stop halts the generator.
func (g *Generator) Stop() { close(g.stopCh) }

func (g *Generator) loop() {
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	counter := 0

	for {
		select {
		case <-g.stopCh:
			return
		case <-ticker.C:
			for i := 0; i < g.burstSize; i++ {
				counter++
				w := g.randomWorkload(counter)
				g.engine.Submit(w)
			}
		}
	}
}

// randomWorkload creates a synthetic workload with plausible resource demands.
func (g *Generator) randomWorkload(seq int) *models.Workload {
	// CPU: 100–2000 millicores
	cpu := float64(100 + g.rng.Intn(1900))
	// Memory: 64–1024 MiB
	mem := float64(64 + g.rng.Intn(960))
	// Priority: 1-10
	priority := 1 + g.rng.Intn(10)
	// Duration: 10–50 ticks
	duration := 10 + g.rng.Intn(40)

	return models.NewWorkload(
		fmt.Sprintf("wl-%04d", seq),
		models.Resources{CPU: cpu, Memory: mem},
		priority, duration,
	)
}
