package hatJournal

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

var segmentCounts = []int{-1, 0, 1, 16, 256}

func segmentFixture(t testing.TB, count int) (string, []Segment) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "commands.journal")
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
