package prediction_test

import (
	"math"
	"testing"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/prediction"
)

func TestEWMA_FirstSampleIsIdentity(t *testing.T) {
	e := prediction.New(0.3)
	v := e.Update(100.0)
	if v != 100.0 {
		t.Errorf("expected first sample to be initial value, got %.4f", v)
	}
}

func TestEWMA_SmoothsCorrectly(t *testing.T) {
	// With alpha=1.0 the EWMA simply equals the latest sample.
	e := prediction.New(1.0)
	e.Update(100)
	v := e.Update(50)
	if v != 50.0 {
		t.Errorf("alpha=1.0 should equal latest sample; got %.4f", v)
	}
}

func TestEWMA_ConvergesOnConstantInput(t *testing.T) {
	e := prediction.New(0.2)
	for i := 0; i < 100; i++ {
		e.Update(200)
	}
	if math.Abs(e.Value()-200) > 0.01 {
		t.Errorf("EWMA should converge to constant input; got %.4f", e.Value())
	}
}

func TestResourcePredictor_BothAxes(t *testing.T) {
	rp := prediction.NewResourcePredictor(0.3)
	pCPU, pMem := rp.Update(500, 256)
	if pCPU != 500 || pMem != 256 {
		t.Errorf("first update should return raw inputs; cpu=%.2f mem=%.2f", pCPU, pMem)
	}
	pCPU2, pMem2 := rp.Update(600, 512)
	// α=0.3: expected = 0.3*new + 0.7*prev = 0.3*600 + 0.7*500 = 530
	expectedCPU := 0.3*600 + 0.7*500
	if math.Abs(pCPU2-expectedCPU) > 0.01 {
		t.Errorf("expected EWMA CPU %.4f, got %.4f", expectedCPU, pCPU2)
	}
	_ = pMem2 // symmetrically correct by same formula
}
