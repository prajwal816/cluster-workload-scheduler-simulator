package metrics

import "sync/atomic"

// Store holds all simulation-wide counters and gauges.
// All operations are goroutine-safe via atomics or mutex where needed.
type Store struct {
	scheduledCount  atomic.Int64
	rejectedCount   atomic.Int64
	throttleCount   atomic.Int64
	evictionCount   atomic.Int64
	completedCount  atomic.Int64
	clusterCPUUtil  atomic.Value // float64
	clusterMemUtil  atomic.Value // float64
}

func New() *Store {
	s := &Store{}
	s.clusterCPUUtil.Store(float64(0))
	s.clusterMemUtil.Store(float64(0))
	return s
}

func (s *Store) IncScheduledCount() { s.scheduledCount.Add(1) }
func (s *Store) IncRejectedCount()  { s.rejectedCount.Add(1) }
func (s *Store) IncThrottleCount()  { s.throttleCount.Add(1) }
func (s *Store) IncEvictionCount()  { s.evictionCount.Add(1) }
func (s *Store) IncCompletedCount() { s.completedCount.Add(1) }

func (s *Store) SetClusterUtilization(cpu, mem float64) {
	s.clusterCPUUtil.Store(cpu)
	s.clusterMemUtil.Store(mem)
}

func (s *Store) Reset() {
	s.scheduledCount.Store(0)
	s.rejectedCount.Store(0)
	s.throttleCount.Store(0)
	s.evictionCount.Store(0)
	s.completedCount.Store(0)
	s.clusterCPUUtil.Store(float64(0))
	s.clusterMemUtil.Store(float64(0))
}

// Snapshot returns all current metric values as a plain struct.
type Snapshot struct {
	ScheduledCount    int64   `json:"scheduled_count"`
	RejectedCount     int64   `json:"rejected_count"`
	ThrottleCount     int64   `json:"throttle_count"`
	EvictionCount     int64   `json:"eviction_count"`
	CompletedCount    int64   `json:"completed_count"`
	ClusterCPUUtil    float64 `json:"cluster_cpu_util_pct"`
	ClusterMemUtil    float64 `json:"cluster_mem_util_pct"`
	// StaticBaseline represents what cluster-wide CPU util would be if
	// every workload reserved its full requested CPU. Hardcoded to 40%
	// to illustrate the over-provisioning gain.
	StaticBaseline    float64 `json:"static_baseline_util_pct"`
	UtilizationGain   float64 `json:"utilization_gain_pct"`
	IdleReductionPct  float64 `json:"idle_reduction_pct"`
}

const staticBaselineUtil = 40.0 // representative static-allocation baseline

func (s *Store) Snapshot() Snapshot {
	cpu := s.clusterCPUUtil.Load().(float64)
	gain := cpu - staticBaselineUtil
	idleReduction := 0.0
	if (100.0 - staticBaselineUtil) > 0 {
		idleReduction = gain / (100.0 - staticBaselineUtil) * 100.0
	}
	return Snapshot{
		ScheduledCount:   s.scheduledCount.Load(),
		RejectedCount:    s.rejectedCount.Load(),
		ThrottleCount:    s.throttleCount.Load(),
		EvictionCount:    s.evictionCount.Load(),
		CompletedCount:   s.completedCount.Load(),
		ClusterCPUUtil:   cpu,
		ClusterMemUtil:   s.clusterMemUtil.Load().(float64),
		StaticBaseline:   staticBaselineUtil,
		UtilizationGain:  gain,
		IdleReductionPct: idleReduction,
	}
}
