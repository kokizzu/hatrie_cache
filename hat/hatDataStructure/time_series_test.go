package hatDataStructure_test

import (
	"math"
	"slices"
	"testing"
	"time"

	"hatrie_cache/hat/hatDataStructure"
)

func TestTimeSeriesBucketsSumOrder(t *testing.T) {
	start := time.Unix(0, 0).UTC()
	end := start.Add(2 * time.Second)
	// Timestamp order would cancel the large terms first. Input order
	// rounds away both ones. Compensating for that loss would also give 2.
	points := []hatDataStructure.TimeSeriesPoint{
		{Time: start, Value: 1 << 53},
		{Time: start.Add(2), Value: 1},
		{Time: start.Add(3), Value: 1},
		{Time: start.Add(1), Value: -(1 << 53)},
	}
	for _, want := range []float64{0, 2} {
		got, err := hatDataStructure.BucketTimeSeries(points, start, end, time.Second)
		if err != nil || len(got) != 2 {
			t.Fatalf("buckets %v, error %v", got, err)
		}
		if got[0].Count != 4 || got[0].Sum != want || got[0].Average != want/4 {
			t.Fatalf("got %+v, want sum %v", got[0], want)
		}
		if got[1].Count != 0 || got[1].Sum != 0 || got[1].Average != 0 {
			t.Fatalf("empty bucket: %+v", got[1])
		}
		points[1], points[3] = points[3], points[1]
	}
	for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		points[3].Value = invalid
		got, err := hatDataStructure.BucketTimeSeries(points, start, end, time.Second)
		if got != nil || err == nil || err.Error() != "hatriecache: time-series values must be finite" {
			t.Fatalf("input %v: got %v, %v", invalid, got, err)
		}
	}
}

func TestRollingAverageEvictionOrder(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("east", 8*3600))
	points := []hatDataStructure.TimeSeriesPoint{
		{Time: start.Add(2 * time.Hour), Value: 6},
		{Time: start, Value: 1 << 54},
		{Time: start, Value: 1},
	}
	original := slices.Clone(points)
	// The incoming 1 rounds away before eviction. Subtracting first gives 1.
	for _, tc := range []struct {
		window int
		want   [3]float64
	}{
		{1, [3]float64{1 << 54, 0, 5}},
		{2, [3]float64{1 << 54, 1 << 53, 4}},
	} {
		got, err := hatDataStructure.RollingAverage(points, tc.window)
		if err != nil || len(got) != len(tc.want) {
			t.Fatalf("window %d: got %v, %v", tc.window, got, err)
		}
		for i, source := range []int{1, 2, 0} {
			if got[i].Time != original[source].Time.UTC() || got[i].Value != tc.want[i] {
				t.Errorf("window %d index %d: got %v, want %v at %v", tc.window, i, got[i], tc.want[i], original[source].Time.UTC())
			}
		}
		got[0].Value = -1
		if !slices.Equal(points, original) {
			t.Fatal("rolling result changed caller input")
		}
	}
}

func TestTimeSeriesBucketsIncludeGapsAndRollingAverage(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	points := []hatDataStructure.TimeSeriesPoint{
		{Time: start.Add(10 * time.Minute), Value: 2},
		{Time: start.Add(2*time.Hour + 10*time.Minute), Value: 8},
	}
	buckets, err := hatDataStructure.BucketTimeSeries(points, start, start.Add(3*time.Hour), time.Hour)
	if err != nil || len(buckets) != 3 || buckets[1].Count != 0 || buckets[0].Average != 2 || buckets[2].Average != 8 {
		t.Fatalf("BucketTimeSeries() = %#v, %v", buckets, err)
	}
	rolling, err := hatDataStructure.RollingAverage(points, 2)
	if err != nil || len(rolling) != 2 || rolling[1].Value != 5 {
		t.Fatalf("RollingAverage() = %#v, %v", rolling, err)
	}
}
