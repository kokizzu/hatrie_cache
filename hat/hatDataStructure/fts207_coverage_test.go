package hatDataStructure

import (
	"slices"
	"testing"
)

func TestFTS207Coverage(t *testing.T) {
	index := NewTokenPostingsIndex()
	const last = ^uint32(0)
	check := func(want ...uint32) {
		t.Helper()
		const query = "a Z z missing"
		if got := index.MatchAny(query); !slices.Equal(got, want) || cap(got) != len(want) {
			t.Fatalf("got %v cap %d, want %v", got, cap(got), want)
		}
		buf := []uint32{77, 88, 88, 88, 88, 88}
		got := index.MatchAnyInto(buf[:1], query)
		if &got[0] != &buf[0] || got[0] != 77 || !slices.Equal(got[1:], want) || buf[len(got)] != 88 {
			t.Fatalf("prefix, reuse or tail changed: %v, buffer %v", got, buf)
		}
	}
	index.Upsert(0, "a z")
	index.Upsert(65535, "z")
	index.Upsert(65536, "z")
	index.Upsert(last, "a z")
	check(0, 65535, 65536, last)
	index.Upsert(0, "a")
	check(0, 65535, 65536, last)
	index.Upsert(65535, "other")
	check(0, 65536, last)
	index.Delete(0)
	index.Upsert(65535, "")
	check(65536, last)
	index.Upsert(65536, "a")
	index.Upsert(last, "a")
	index.Upsert(1, "other")
	index.Upsert(2, "z")
	check(2, 65536, last)
	index.Clear()
	check()
}
