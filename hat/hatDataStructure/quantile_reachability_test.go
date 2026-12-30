//go:build quantile_reachability

package hatDataStructure

import (
	"math"
	"runtime"
	"runtime/debug"
	"testing"
	"weak"
)

// Keep the probe allocation separate from the fixture and let this frame
// return before GC. Only the retained control exports a strong reference.
//
//go:noinline
func quantileProbe(t *testing.T, s QuantileSketch, mode string, calls int, want int64) (weak.Pointer[QuantileSketchSample], []QuantileSketchSample) {
	t.Helper()
	src := s.summary
	s.summary = make([]QuantileSketchSample, len(src), cap(src))
	copy(s.summary[:cap(src)], src[:cap(src)])
	p := weak.Make(&s.summary[0])
	switch mode {
	case "retained":
		return p, s.summary
	case "detached":
		return p, s.Snapshot().Summary
	case "encoded":
		for range calls {
			if got := s.EncodedSize(); got != want {
				t.Fatalf("size %d, want %d", got, want)
			}
		}
	default:
		t.Fatal("unknown probe")
	}
	runtime.KeepAlive(s)
	return p, nil
}

func TestQuantileSketchReachability(t *testing.T) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("use make test-quantile-reachability")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	cases := quantileSizeCases(t)
	cases = append(cases, quantileSizeCase{"invalid", QuantileSketch{
		epsilon: DefaultQuantileSketchEpsilon, count: 1, summary: make([]QuantileSketchSample, 1, 4096),
	}})
	cases[len(cases)-1].sketch.summary[0] = QuantileSketchSample{Value: math.Inf(1), Gap: 1}
	for _, tc := range cases {
		if len(tc.sketch.summary) == 0 {
			continue
		}
		var want int64
		if tc.name != "invalid" {
			want = int64(len(tc.reference(t)))
		}
		for _, mode := range []string{"retained", "detached", "encoded"} {
			for _, calls := range []int{1, 64} {
				if mode != "encoded" && calls != 1 {
					continue
				}
				runtime.GC()
				p, keep := quantileProbe(t, tc.sketch, mode, calls, want)
				runtime.GC()
				first := p.Value() != nil
				runtime.GC()
				second := p.Value() != nil
				runtime.KeepAlive(keep)
				t.Logf("quantile-probe %s %s %d %t %t", tc.name, mode, calls, first, second)
				if first != (mode == "retained") || second != first {
					t.Errorf("%s %s %d unexpected reachability", tc.name, mode, calls)
				}
			}
		}
	}
}
