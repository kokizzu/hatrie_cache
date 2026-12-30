package hatDataStructure

import (
	"bytes"
	"math"
	"slices"
	"testing"

	json "github.com/goccy/go-json"
)

type quantileSizeCase struct {
	name   string
	sketch QuantileSketch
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
