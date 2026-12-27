package hatDataStructure_test

import (
	"math"
	"slices"
	"testing"
	"time"

	"hatrie_cache/hat/hatDataStructure"
)

func TestFTS160Edges(t *testing.T) {
	start := time.Date(2026, 12, 31, 23, 59, 59, 999999997, time.FixedZone("west", -5*3600))
	end := start.Add(7)
	points := []hatDataStructure.TimeSeriesPoint{
		{Time: end, Value: math.Inf(1)},
		{Time: start.Add(6), Value: 7},
		{Time: start.Add(1), Value: 4},
		{Time: start, Value: 2},
		{Time: start, Value: 3},
		{Time: start.Add(-1), Value: math.NaN()},
	}
	s := start.UTC()
	want := []hatDataStructure.TimeSeriesBucket{
		{Start: s, End: s.Add(2), Count: 3, Sum: 9, Average: 3},
		{Start: s.Add(2), End: s.Add(4)},
		{Start: s.Add(4), End: s.Add(6)},
		{Start: s.Add(6), End: end.UTC(), Count: 1, Sum: 7, Average: 7},
	}
	got, err := hatDataStructure.BucketTimeSeries(points, start, end, 2)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v, want %+v", got, err, want)
	}
	if points[3].Time != start || !math.IsNaN(points[5].Value) {
		t.Fatal("input changed")
	}
	points[0].Time = end.Add(-1)
	if got, err := hatDataStructure.BucketTimeSeries(points, start, end, 2); got != nil ||
		err == nil || err.Error() != "hatriecache: time-series values must be finite" {
		t.Fatalf("invalid value inside final bucket: %v, %v", got, err)
	}
}

var fts160Cases = []struct {
	name string
	bins int
	rows int
}{
	{"empty", 4096, 0}, {"sparse", 4096, 32}, {"partial", 1024, 17},
	{"one", 1, 1}, {"small", 8, 8}, {"dense", 256, 4096},
	{"hot", 1, 4096}, {"balanced", 1024, 1024},
}

func fts160Fixture(bins, rows int, partial bool) ([]hatDataStructure.TimeSeriesPoint, time.Time, time.Time) {
	start := time.Unix(-123, 99).UTC()
	end := start.Add(time.Duration(bins) * time.Second)
	if partial {
		end = end.Add(-time.Millisecond)
	}
	points := make([]hatDataStructure.TimeSeriesPoint, rows)
	for i := range points {
		points[i] = hatDataStructure.TimeSeriesPoint{Time: start.Add(time.Duration(i*31%bins) * time.Second), Value: 1}
	}
	return points, start, end
}

func TestFTS160Boundaries(t *testing.T) {
	for _, tc := range fts160Cases {
		t.Run(tc.name, func(t *testing.T) {
			points, start, end := fts160Fixture(tc.bins, tc.rows, tc.name == "partial")
			want := make([]hatDataStructure.TimeSeriesBucket, tc.bins)
			for i := range want {
				want[i].Start = start.Add(time.Duration(i) * time.Second)
				want[i].End = start.Add(time.Duration(i+1) * time.Second)
			}
			want[len(want)-1].End = end
			for _, p := range points {
				bucket := &want[p.Time.Unix()-start.Unix()]
				bucket.Count++
				bucket.Sum++
				bucket.Average = 1
			}
			n := testing.AllocsPerRun(5, func() {
				got, err := hatDataStructure.BucketTimeSeries(points, start, end, time.Second)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("bucket mismatch: %v", err)
				}
			})
			t.Logf("FTS160 %s allocs=%.0f", tc.name, n)
		})
	}
}

func BenchmarkFTS160Boundaries(b *testing.B) {
	for _, tc := range fts160Cases {
		b.Run(tc.name, func(b *testing.B) {
			points, start, end := fts160Fixture(tc.bins, tc.rows, tc.name == "partial")
			b.ReportAllocs()
			for b.Loop() {
				got, err := hatDataStructure.BucketTimeSeries(points, start, end, time.Second)
				if err != nil || len(got) != tc.bins || got[tc.bins-1].End != end {
					b.Fatal("unexpected bucket range")
				}
			}
		})
	}
}
