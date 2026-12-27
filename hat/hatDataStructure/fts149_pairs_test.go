package hatDataStructure

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

var fts149Cases = []struct{ name, text string }{
	{"run", strings.Repeat("a ", 128)},
	{"alternating", strings.Repeat("a b ", 64)},
	{"dense", strings.Repeat("a b ", 64)},
	{"short", "a b "},
	{"distinct", "a b c d e f g h i j k l m n o p "},
	{"period3", strings.Repeat("a b c ", 32)},
	{"unicode", "猫 猫 猫 犬 猫 犬 "},
	{"single", ""},
}

func fts149Fixture(name, text string) (*TokenPostingsIndex, func()) {
	idx := NewTokenPostingsIndexWithPhrases()
	limit := 1
	var base uint32
	if name == "dense" {
		limit = RoaringBitmapArrayMaxSize + 2
		base = 0xffff0000
	}
	for i := 0; i < limit; i++ {
		idx.Upsert(base+uint32(i), "a b a b left right")
	}
	left, right := text+"left", text+"right"
	idx.Upsert(math.MaxUint32, left)
	return idx, func() {
		idx.Upsert(math.MaxUint32, right)
		idx.Upsert(math.MaxUint32, left)
	}
}

func checkFTS149(t *testing.T, idx *TokenPostingsIndex, text string) {
	t.Helper()
	var encoded []byte
	want := make(map[uint64]bool)
	var previous uint32
	for i, token := range strings.Fields(text) {
		id, ok := idx.termIDs[token]
		if !ok {
			t.Fatalf("lost term %q", token)
		}
		encoded = binary.AppendUvarint(encoded, uint64(id))
		if i != 0 {
			want[uint64(previous)<<32|uint64(id)] = true
		}
		previous = id
	}
	if !bytes.Equal(encoded, idx.phrase.sequences[math.MaxUint32]) {
		t.Fatal("ordered sequence changed")
	}
	for key, posting := range idx.phrase.postings {
		if posting.Count() == 0 || posting.Contains(math.MaxUint32) != want[key] {
			t.Fatalf("wrong membership for pair %d", key)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing pairs %v", want)
	}
}

func TestFTS149Pairs(t *testing.T) {
	for _, tc := range fts149Cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, run := fts149Fixture(tc.name, tc.text)
			if tc.name == "dense" {
				key := tokenPhrasePairKey(idx.termIDs["a"], idx.termIDs["b"])
				cs := idx.phrase.postings[key].containers
				if len(cs) != 1 || cs[0].bits == nil {
					t.Fatal("expected a single dense pair posting")
				}
			}
			checkFTS149(t, idx, tc.text+"left")
			t.Logf("FTS149 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
			checkFTS149(t, idx, tc.text+"left")
			if !idx.Delete(math.MaxUint32) {
				t.Fatal("missing row")
			}
			checkFTS149(t, idx, "")
			if got := idx.MatchPhrase("a b a b"); len(got) != idx.Len() {
				t.Fatal("lost neighboring rows")
			}
		})
	}
}

func TestFTS149Lifecycle(t *testing.T) {
	idx := NewTokenPostingsIndexWithPhrases()
	idx.Upsert(math.MaxUint32, "a a a a")
	checkFTS149(t, idx, "a a a a")
	for i := range 150 {
		idx.Upsert(uint32(i), fmt.Sprintf("token%d", i))
	}
	for _, text := range []string{"token148 token149 token148 token149", "b b b b", "c c c d d d", "a b a b a b"} {
		idx.Upsert(math.MaxUint32, text)
		checkFTS149(t, idx, text)
		if !slices.Equal(idx.MatchPhrase(text), []uint32{math.MaxUint32}) {
			t.Fatal("wrong exact phrase match")
		}
	}
}

func TestFTS149Concurrent(t *testing.T) {
	idx, run := fts149Fixture("alternating", "a b a b ")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			run()
		}
	}()
	for range 200 {
		if !slices.Equal(idx.MatchPhrase("a b a b"), []uint32{0, math.MaxUint32}) {
			<-done
			t.Fatal("reader saw partial posting state")
		}
	}
	<-done
}

func BenchmarkFTS149Pairs(b *testing.B) {
	for _, tc := range fts149Cases {
		b.Run(tc.name, func(b *testing.B) {
			_, run := fts149Fixture(tc.name, tc.text)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
