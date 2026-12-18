package hatSql

import (
	"math"
	"testing"
)

type m052aeLeftControlPair struct {
	firstArm      string
	secondArm     string
	queriesPerArm int
}

type m052aeLeftResourceWindow struct {
	executions uint64
	bytes      uint64
	allocs     uint64
}

const (
	m052aeLeftControlPairCount     = 16
	m052aeLeftControlQueriesPerArm = 32
)

func m052aeLeftControlSchedule() [m052aeLeftControlPairCount]m052aeLeftControlPair {
	var schedule [m052aeLeftControlPairCount]m052aeLeftControlPair
	for pair := range schedule {
		firstArm, secondArm := "automatic", "fallback"
		if pair%2 == 1 {
			firstArm, secondArm = secondArm, firstArm
		}
		schedule[pair] = m052aeLeftControlPair{
			firstArm:      firstArm,
			secondArm:     secondArm,
			queriesPerArm: m052aeLeftControlQueriesPerArm,
		}
	}
	return schedule
}

func m052aeLeftSpreadAtMost(values []float64, limit float64) bool {
	if len(values) == 0 || limit < 0 || math.IsNaN(limit) || math.IsInf(limit, 0) {
		return false
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	return (maximum-minimum)/minimum <= limit
}

func m052aeLeftPairedRatios(automatic, fallback []float64) ([]float64, bool) {
	if len(automatic) == 0 || len(automatic) != len(fallback) {
		return nil, false
	}
	ratios := make([]float64, len(automatic))
	for index := range automatic {
		if automatic[index] <= 0 || fallback[index] <= 0 ||
			math.IsNaN(automatic[index]) || math.IsNaN(fallback[index]) ||
			math.IsInf(automatic[index], 0) || math.IsInf(fallback[index], 0) {
			return nil, false
		}
		ratios[index] = automatic[index] / fallback[index]
		if math.IsNaN(ratios[index]) || math.IsInf(ratios[index], 0) {
			return nil, false
		}
	}
	return ratios, true
}

func m052aeLeftResourceWindowsEqual(first, second m052aeLeftResourceWindow) bool {
	return first.executions == m052aeLeftControlQueriesPerArm &&
		second.executions == m052aeLeftControlQueriesPerArm &&
		first.bytes == second.bytes && first.allocs == second.allocs
}

func TestM052AELeftPairedControlScheduleAlternates(t *testing.T) {
	schedule := m052aeLeftControlSchedule()
	if len(schedule) != 16 {
		t.Fatalf("pair count = %d, want 16", len(schedule))
	}
	for pair, window := range schedule {
		wantFirst, wantSecond := "automatic", "fallback"
		if pair%2 == 1 {
			wantFirst, wantSecond = wantSecond, wantFirst
		}
		if window.firstArm != wantFirst || window.secondArm != wantSecond {
			t.Errorf("pair %d arms = %s/%s, want %s/%s", pair+1, window.firstArm, window.secondArm, wantFirst, wantSecond)
		}
		if window.queriesPerArm != 32 {
			t.Errorf("pair %d queries per arm = %d, want 32", pair+1, window.queriesPerArm)
		}
	}
}

func TestM052AELeftPairedControlSpreadGate(t *testing.T) {
	tests := []struct {
		name   string
		values []float64
		limit  float64
		want   bool
	}{
		{name: "at five percent", values: []float64{100, 105}, limit: 0.05, want: true},
		{name: "below five percent", values: []float64{100, 104.9}, limit: 0.05, want: true},
		{name: "above five percent", values: []float64{100, 105.1}, limit: 0.05},
		{name: "empty", limit: 0.05},
		{name: "zero", values: []float64{0, 1}, limit: 0.05},
		{name: "non finite", values: []float64{1, math.NaN()}, limit: 0.05},
		{name: "invalid limit", values: []float64{1, 1}, limit: math.NaN()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := m052aeLeftSpreadAtMost(test.values, test.limit); got != test.want {
				t.Fatalf("spread gate = %t, want %t", got, test.want)
			}
		})
	}
}

func TestM052AELeftPairedRatiosUseAdjacentPairs(t *testing.T) {
	automatic := []float64{104, 100, 102}
	fallback := []float64{100, 100, 100}
	ratios, ok := m052aeLeftPairedRatios(automatic, fallback)
	if !ok {
		t.Fatal("paired ratios unexpectedly rejected equal nonzero sample counts")
	}
	want := []float64{1.04, 1.00, 1.02}
	if len(ratios) != len(want) {
		t.Fatalf("ratio count = %d, want %d", len(ratios), len(want))
	}
	for index := range want {
		if math.Abs(ratios[index]-want[index]) > 1e-12 {
			t.Errorf("ratio %d = %.12f, want %.12f", index, ratios[index], want[index])
		}
	}
	if _, ok := m052aeLeftPairedRatios(automatic, fallback[:2]); ok {
		t.Fatal("paired ratio helper accepted mismatched sample counts")
	}
	if _, ok := m052aeLeftPairedRatios([]float64{0}, []float64{1}); ok {
		t.Fatal("paired ratio helper accepted a nonpositive arm sample")
	}
}

func TestM052AELeftPairedResourceWindowsRequireExactEquality(t *testing.T) {
	base := m052aeLeftResourceWindow{executions: 32, bytes: 8_406_752, allocs: 49_716}
	if !m052aeLeftResourceWindowsEqual(base, base) {
		t.Fatal("identical fixed-work resource windows did not match")
	}
	if m052aeLeftResourceWindowsEqual(base, m052aeLeftResourceWindow{executions: 31, bytes: base.bytes, allocs: base.allocs}) {
		t.Fatal("resource gate accepted a non-fixed execution count")
	}
	if m052aeLeftResourceWindowsEqual(base, m052aeLeftResourceWindow{executions: 32, bytes: base.bytes + 1, allocs: base.allocs}) {
		t.Fatal("resource gate accepted different byte totals")
	}
	if m052aeLeftResourceWindowsEqual(base, m052aeLeftResourceWindow{executions: 32, bytes: base.bytes, allocs: base.allocs + 1}) {
		t.Fatal("resource gate accepted different allocation totals")
	}
}
