package hatJournal

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

var segmentCounts = []int{-1, 0, 1, 16, 256}

func segmentFixture(t testing.TB, count int) (string, []Segment) {
	t.Helper()
	return segmentFixtureAt(t, count, filepath.Join(t.TempDir(), "commands.journal"))
}

func segmentFixtureAt(t testing.TB, count int, path string) (string, []Segment) {
	t.Helper()
	want := []Segment{}
	if count < 0 {
		return path, want
	}
	if err := os.Mkdir(SegmentDirectory(path), 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= count; i++ {
		n := uint64(i)
		codec := SegmentCompressionNone
		if i%2 == 0 {
			codec = SegmentCompressionZstd
		}
		name := SegmentPathWithCompression(path, n, n, codec)
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		want = append(want, Segment{Path: name, Start: n, End: n, Compression: codec})
	}
	return path, want
}

func TestSegmentListWorkloads(t *testing.T) {
	for _, count := range segmentCounts {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			path, want := segmentFixture(t, count)
			for pass := 0; pass < 2; pass++ {
				got, err := ListSegments(path)
				if err != nil || !reflect.DeepEqual(got, want) || cap(got) != len(got) {
					t.Fatalf("pass %d: got %v cap %d error %v, want %v", pass, got, cap(got), err, want)
				}
				if len(got) > 0 {
					got[0] = Segment{}
				}
			}
		})
	}
}

func TestSegmentListErrors(t *testing.T) {
	path, _ := segmentFixture(t, 1)
	dir := SegmentDirectory(path)
	check := func(want string) {
		t.Helper()
		got, err := ListSegments(path)
		if got != nil || err == nil || err.Error() != want {
			t.Fatalf("got %v, %v, want nil, %q", got, err, want)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "1-2.journal"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	check(fmt.Sprintf("hatJournal: overlapping journal segments %q and %q", filepath.Base(SegmentPath(path, 1, 1)), "1-2.journal"))
	if err := os.WriteFile(filepath.Join(dir, "9-2.journal"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	check("hatJournal: invalid journal segment file \"9-2.journal\"")
	if err := os.Mkdir(filepath.Join(dir, "0"), 0o700); err != nil {
		t.Fatal(err)
	}
	check("hatJournal: unexpected journal segment entry \"0\"")
}

func TestSegmentCosts(t *testing.T) {
	name := os.Getenv("SEGMENT_COST")
	if name == "" {
		t.Skip("run make inspect-segment-list-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P with automatic GC disabled")
	}
	for _, count := range segmentCounts {
		if fmt.Sprint(count) != name {
			continue
		}
		// Keep allocator size classes identical across random temporary roots.
		dir := t.TempDir()
		if len(dir) >= 119 {
			t.Fatal("temporary root too long for fixed 128-byte path")
		}
		base := strings.Repeat("x", 119-len(dir)) + ".journal"
		path, want := segmentFixtureAt(t, count, filepath.Join(dir, base))
		run := func() {
			got, err := ListSegments(path)
			if err != nil || len(got) != len(want) {
				t.Fatal(len(got), err)
			}
		}
		run()
		run()
		var samples [10][2]uint64
		var before, after runtime.MemStats
		for i := range samples {
			runtime.ReadMemStats(&before)
			run()
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during listing")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("segment-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatalf("unknown segment count %q", name)
}

func BenchmarkSegmentList(b *testing.B) {
	for _, count := range segmentCounts {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			path, want := segmentFixture(b, count)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := ListSegments(path)
				if err != nil || len(got) != len(want) {
					b.Fatal(len(got), err)
				}
			}
		})
	}
}
