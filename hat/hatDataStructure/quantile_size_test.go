package hatDataStructure

import (
	"bytes"
	"math"
	"reflect"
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
