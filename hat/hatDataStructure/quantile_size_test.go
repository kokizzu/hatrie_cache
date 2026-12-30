package hatDataStructure

import (
	"bytes"
	"crypto/sha256"
	"math"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"

	json "github.com/goccy/go-json"
)

type quantileSizeCase struct {
	name   string
	sketch QuantileSketch
}

// Keep the candidate test-only until its allocation and CPU gates pass.
func marshalQuantileView(s QuantileSketch, view *QuantileSketchSnapshot) ([]byte, error) {
	*view = QuantileSketchSnapshot{Epsilon: s.epsilon, Count: s.count, Summary: s.summary}
	if view.Summary == nil {
		view.Summary = []QuantileSketchSample{}
	}
	data, err := json.Marshal(view)
	view.Summary = nil // Pooled encoder contexts can retain the input pointer.
	return data, err
}

func borrowedQuantileSize(s QuantileSketch) int64 {
	var view QuantileSketchSnapshot
	data, err := marshalQuantileView(s, &view)
	if err != nil {
		return 0
	}
	return int64(len(data))
}

func (tc quantileSizeCase) reference(t testing.TB) []byte {
	t.Helper()
	data, err := json.Marshal(tc.sketch.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestQuantileSketchSizeBenchmarkInputs(t *testing.T) {
	names := []string{"zero", "empty", "restored-empty", "one", "spare", "extremes", "compressed", "wide"}
	cases := quantileSizeCases(t)
	if len(cases) != len(names) {
		t.Fatalf("expected %d cases, got %d", len(names), len(cases))
	}
	for i, tc := range cases {
		if tc.name != names[i] {
			t.Fatalf("case %d got %s, want %s", i, tc.name, names[i])
		}
		data := tc.reference(t)
		s := tc.sketch
		backing := s.summary[:cap(s.summary)]
		before := slices.Clone(backing)
		for j := range 7 {
			if s.EncodedSize() != int64(len(data)) || !slices.Equal(backing, before) {
				t.Fatalf("%s call %d changed size or backing array", tc.name, j)
			}
		}
		if !bytes.Equal(tc.reference(t), data) {
			t.Fatalf("%s snapshot changed", tc.name)
		}
		t.Logf("quantile-input %s 7 %t %d %d %d %x", tc.name, s.summary == nil,
			len(s.summary), cap(s.summary), len(data), sha256.Sum256(data))
	}
}

func BenchmarkQuantileSketchSize(b *testing.B) {
	for _, tc := range quantileSizeCases(b) {
		b.Run(tc.name, func(b *testing.B) {
			want := int64(len(tc.reference(b)))
			if tc.sketch.EncodedSize() != want {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			for b.Loop() {
				if tc.sketch.EncodedSize() != want {
					b.Fatal("encoded size mismatch")
				}
			}
		})
	}
}

func TestQuantileSketchSizeHeap(t *testing.T) {
	if os.Getenv("HATRIE_QUANTILE_HEAP") != "1" {
		t.Skip("use make test-quantile-size-heap")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("heap comparison requires one P")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	arms := [...]func(QuantileSketch) int64{QuantileSketch.EncodedSize, borrowedQuantileSize}
	for _, tc := range quantileSizeCases(t) {
		data, err := json.Marshal(tc.sketch.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		want := int64(len(data))
		var allocated, allocs [2][5]uint64
		var before, after runtime.MemStats
		var sizes [100]int64
		for pair := range 5 {
			for step := range arms {
				arm := (step + pair) % 2
				size := arms[arm]
				runtime.GC()
				if size(tc.sketch) != want {
					t.Fatalf("%s arm %d warmup mismatch", tc.name, arm)
				}
				runtime.ReadMemStats(&before)
				for i := range sizes {
					sizes[i] = size(tc.sketch)
				}
				runtime.ReadMemStats(&after)
				if before.NumGC != after.NumGC {
					t.Fatal("GC during measurement")
				}
				allocated[arm][pair] = after.TotalAlloc - before.TotalAlloc
				allocs[arm][pair] = after.Mallocs - before.Mallocs
				for i, got := range sizes {
					if got != want {
						t.Fatalf("%s arm %d pair %d call %d got %d want %d", tc.name, arm, pair, i, got, want)
					}
				}
			}
		}
		for arm := range arms {
			slices.Sort(allocated[arm][:])
			slices.Sort(allocs[arm][:])
		}
		b0, b1 := allocated[0][2], allocated[1][2]
		a0, a1 := allocs[0][2], allocs[1][2]
		t.Logf("quantile-heap %s %d %d %d %d", tc.name, b0, b1, a0, a1)
		strict := tc.name == "compressed" || tc.name == "wide"
		if b1 > b0 || a1 > a0 || (strict && (b1 == b0 || a1 == a0)) {
			t.Errorf("%s failed heap gate: bytes %v allocations %v", tc.name, allocated, allocs)
		}
	}
}

func TestQuantileSketchBorrowedEncoding(t *testing.T) {
	cases := quantileSizeCases(t)
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		cases = append(cases, quantileSizeCase{"invalid", QuantileSketch{
			epsilon: DefaultQuantileSketchEpsilon, count: 1,
			summary: []QuantileSketchSample{{Value: value, Gap: 1}},
		}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.sketch
			snap := s.Snapshot()
			want, wantErr := json.Marshal(snap)
			for range 3 {
				var view QuantileSketchSnapshot
				got, err := marshalQuantileView(s, &view)
				if view.Summary != nil {
					t.Fatal("encoder input still references the summary")
				}
				if !bytes.Equal(got, want) || reflect.TypeOf(err) != reflect.TypeOf(wantErr) ||
					(err != nil && err.Error() != wantErr.Error()) {
					t.Fatalf("different encoding or error: %d/%v vs %d/%v", len(got), err, len(want), wantErr)
				}
			}
			for i, sample := range snap.Summary {
				got := s.summary[i]
				if math.Float64bits(got.Value) != math.Float64bits(sample.Value) ||
					got.Gap != sample.Gap || got.Delta != sample.Delta {
					t.Fatalf("modified sample %d", i)
				}
			}
			if tc.name == "spare" && !math.IsInf(s.summary[:2][1].Value, 1) {
				t.Fatal("modified spare capacity")
			}
		})
	}
}

func quantileSizeCases(t testing.TB) []quantileSizeCase {
	t.Helper()
	empty := NewDefaultQuantileSketch()
	restored, err := NewQuantileSketchFromSnapshot(empty.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	one := NewDefaultQuantileSketch()
	one.Add(42)
	spare := one
	spare.summary = make([]QuantileSketchSample, 1, 4096)
	copy(spare.summary, one.summary)
	spare.summary[:2][1].Value = math.Inf(1)
	extremes := NewDefaultQuantileSketch()
	extremes.Add(-math.MaxFloat64, math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, math.MaxFloat64)
	compressed := NewDefaultQuantileSketch()
	wide, err := NewQuantileSketch(MinQuantileSketchEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4096 {
		value := float64((i * 997) % 4096)
		compressed.Add(value)
		wide.Add(value)
	}
	if len(compressed.summary) >= len(wide.summary) || len(wide.summary) != 4096 {
		t.Fatal("expected distinct compressed and full summaries")
	}
	return []quantileSizeCase{
		{"zero", QuantileSketch{}}, {"empty", empty}, {"restored-empty", restored},
		{"one", one}, {"spare", spare}, {"extremes", extremes}, {"compressed", compressed}, {"wide", wide},
	}
}

func TestQuantileSketchEncodedSize(t *testing.T) {
	for _, tc := range quantileSizeCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.sketch
			before := slices.Clone(s.summary)
			snap := s.Snapshot()
			data, err := json.Marshal(snap)
			if err != nil {
				t.Fatal(err)
			}
			if len(before) == 0 && (snap.Summary == nil || !bytes.Contains(data, []byte(`"summary":[]`))) {
				t.Fatalf("empty summary encoding changed: %s", data)
			}
			for range 3 {
				if s.EncodedSize() != int64(len(data)) || s.Info().EncodedBytes != int64(len(data)) {
					t.Fatalf("size differs from %d snapshot bytes", len(data))
				}
			}
			if !slices.Equal(s.summary, before) || !slices.Equal(snap.Summary, before) {
				t.Fatal("size calculation changed the summary")
			}
			if tc.name == "spare" && !math.IsInf(s.summary[:2][1].Value, 1) {
				t.Fatal("size calculation overwrote spare capacity")
			}
			if len(before) > 0 {
				snap.Summary[0].Gap++
				if !slices.Equal(s.summary, before) {
					t.Fatal("public snapshot aliases sketch")
				}
				other := s.Snapshot()
				s.summary[0].Gap++
				if !slices.Equal(other.Summary, before) {
					t.Fatal("sketch mutation changed existing snapshot")
				}
			}
		})
	}
}

func TestQuantileSketchEncodedSizeError(t *testing.T) {
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		s := QuantileSketch{epsilon: DefaultQuantileSketchEpsilon, count: 1,
			summary: []QuantileSketchSample{{Value: value, Gap: 1}}}
		if _, err := json.Marshal(s.Snapshot()); err == nil {
			t.Fatal("expected nonfinite summary to fail encoding")
		}
		if s.EncodedSize() != 0 || s.Info().EncodedBytes != 0 {
			t.Fatal("marshal failure must return size zero")
		}
	}
}
