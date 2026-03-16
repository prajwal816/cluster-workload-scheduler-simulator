package prediction

// EWMA implements an Exponentially Weighted Moving Average.
// It smooths a time-series of resource measurements to predict
// near-future resource usage, enabling safe over-provisioning.
//
// Formula: S_t = α * X_t + (1 - α) * S_{t-1}
// where α (alpha) controls the decay rate:
//   - α close to 1.0 → very reactive to latest sample
//   - α close to 0.0 → smooth, slow to change
type EWMA struct {
	alpha float64
	value float64
	ready bool
}

// New creates an EWMA predictor with the given smoothing factor.
// Typical production values: α in [0.1, 0.3].
func New(alpha float64) *EWMA {
	if alpha <= 0 || alpha > 1 {
		alpha = 0.2 // sane default
	}
	return &EWMA{alpha: alpha}
}

// Update ingests a new observed value and returns the new EWMA.
func (e *EWMA) Update(observation float64) float64 {
	if !e.ready {
		e.value = observation
		e.ready = true
		return e.value
	}
	e.value = e.alpha*observation + (1-e.alpha)*e.value
	return e.value
}

// Value returns the current smoothed prediction without updating.
func (e *EWMA) Value() float64 { return e.value }

// ------------------------------------------------------------------

// ResourcePredictor holds separate EWMA trackers for CPU and memory
// and computes a resource envelope for a single workload.
type ResourcePredictor struct {
	CPU    *EWMA
	Memory *EWMA
}

// NewResourcePredictor returns a predictor with independent CPU and
// memory trackers using the same smoothing factor.
func NewResourcePredictor(alpha float64) *ResourcePredictor {
	return &ResourcePredictor{
		CPU:    New(alpha),
		Memory: New(alpha),
	}
}

// Update feeds the latest observed CPU and memory readings and
// returns the updated predicted envelope.
func (r *ResourcePredictor) Update(cpu, memory float64) (predictedCPU, predictedMemory float64) {
	return r.CPU.Update(cpu), r.Memory.Update(memory)
}
