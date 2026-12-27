package hatDataStructure

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestFTS197Pairs(t *testing.T) {
	for _, tc := range []struct{ name, text string }{
		{"short", "fox dog cat bee"},
		{"sixteen", "abcd mnopqrstuvwx"},
		{"seventeen", "abcd mnopqrstuvwxy"},
		{"mixed", "猫 red red brown dog apple"},
		{"single", "singleton"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := NewTokenPostingsIndexWithPhrases()
			index.Upsert(1, "brown")
			index.Upsert(2, tc.text)
			if !slices.Equal(index.MatchPhrase(tc.text), []uint32{2}) {
				t.Fatal("incorrect phrase")
			}
			if !index.Delete(2) {
				t.Fatal("missing row")
			}
			allocs := testing.AllocsPerRun(50, func() {
				index.Upsert(2, tc.text)
				index.Delete(2)
			})
			if index.Info().Terms != 1 || !slices.Equal(index.RowsForToken("brown"), []uint32{1}) {
				t.Fatal("recycled shared term")
			}
			t.Logf("FTS197 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS197ShortSurvivors(t *testing.T) {
	for _, prefix := range []string{"a", "z"} {
		t.Run(prefix, func(t *testing.T) {
			const count = 4096
			other := strings.Repeat("m", 12)
			before := fts197LiveBytes()
			index := NewTokenPostingsIndex()
			for i := uint32(0); i < count; i++ {
				short := fmt.Sprintf("%s%03x", prefix, i)
				index.Upsert(count, short+" "+other)
				index.Upsert(i, short)
				if !index.Delete(count) {
					t.Fatal("failed to delete transient row")
				}
			}
			if info := index.Info(); info.Terms != count || info.Postings != count || info.Rows != count || len(index.RowsForToken(other)) != 0 {
				t.Fatalf("wrong final index %+v", info)
			}
			for i := uint32(0); i < count; i++ {
				if !slices.Equal(index.RowsForToken(fmt.Sprintf("%s%03x", prefix, i)), []uint32{i}) {
					t.Fatalf("lost survivor %d", i)
				}
			}
			retained := fts197LiveBytes() - before
			runtime.KeepAlive(index)
			t.Logf("FTS197 %s retained=%d", prefix, retained)
		})
	}
}
