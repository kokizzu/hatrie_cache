package hatSql

import (
	"math"
	"reflect"
	"strconv"
	"testing"
)

var fts179Cases = []struct {
	name   string
	count  int
	center GeoPoint
	radius float64
}{
	{"dense", 4096, GeoPoint{37, 12}, 5000},
	{"mixed", 512, GeoPoint{-31, 115}, 3500},
	{"dateline", 512, GeoPoint{12, 179.99}, 5000},
	{"polar", 128, GeoPoint{89.98, 0}, 4000},
	{"world", 128, GeoPoint{}, 21000000},
	{"small", 8, GeoPoint{4, 5}, 6000},
	{"one", 1, GeoPoint{}, 0},
	{"empty", 0, GeoPoint{}, 100},
}

func fts179Grid(t testing.TB, center GeoPoint, count int) *GeoIndex {
	t.Helper()
	index, err := NewGeoIndex(0.1)
	if err != nil {
		t.Fatal(err)
	}
	for i := range count {
		point := center
		if i > 0 {
			point.Latitude = math.Min(90, center.Latitude+float64(i%83-41)/1000)
			point.Longitude += float64(i*31%97-48) / 1000
			if point.Longitude > 180 {
				point.Longitude -= 360
			}
		}
		if err := index.Upsert(strconv.Itoa(i), point); err != nil {
			t.Fatal(err)
		}
	}
	return index
}

// Keep the original box selection, sort order and public distance calculation
// as the oracle. The fixture is immutable after construction.
func fts179Check(t *testing.T, index *GeoIndex, center GeoPoint, radius float64) {
	t.Helper()
	want, err := index.WithinBox(geoRadiusBounds(center, radius))
	if err != nil {
		t.Fatal(err)
	}
	ids := want[:0]
	for _, id := range want {
		d, err := GeoDistanceMeters(center, index.points[id])
		if err != nil {
			t.Fatal(err)
		}
		if d <= radius {
			ids = append(ids, id)
		}
	}
	got, err := index.WithinRadius(center, radius)
	if err != nil || !reflect.DeepEqual(got, ids) {
		t.Fatalf("center %v radius %.17g got %d IDs, want %d in exact order, error %v", center, radius, len(got), len(ids), err)
	}
}

func TestFTS179Radius(t *testing.T) {
	for _, tc := range fts179Cases {
		t.Run(tc.name, func(t *testing.T) {
			fts179Check(t, fts179Grid(t, tc.center, tc.count), tc.center, tc.radius)
		})
	}
}

func TestFTS179Thresholds(t *testing.T) {
	for _, center := range []GeoPoint{{37, 12}, {-31, 115}, {89.98, 0}, {12, 179.99}} {
		index := fts179Grid(t, center, 32)
		for _, point := range index.points {
			d, err := GeoDistanceMeters(center, point)
			if err != nil {
				t.Fatal(err)
			}
			for _, radius := range []float64{math.Nextafter(d, 0), d, math.Nextafter(d, math.Inf(1))} {
				fts179Check(t, index, center, radius)
			}
		}
	}
}

func BenchmarkFTS179Radius(b *testing.B) {
	for _, tc := range fts179Cases {
		b.Run(tc.name, func(b *testing.B) {
			index := fts179Grid(b, tc.center, tc.count)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := index.WithinRadius(tc.center, tc.radius); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
