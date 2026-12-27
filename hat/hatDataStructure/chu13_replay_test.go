package hatDataStructure

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestCHU13Replay(t *testing.T) {
	index := NewTokenPostingsIndexWithPhrases()
	for i := range uint32(150) {
		index.Upsert(i+1, fmt.Sprintf("seed%d", i))
	}
	check := func(text string, want ...string) {
		t.Helper()
		index.Upsert(0, text)
		var encoded []byte
		for _, word := range want {
			id, ok := index.termIDs[word]
			if !ok {
				t.Fatalf("missing term %q", word)
			}
			encoded = binary.AppendUvarint(encoded, uint64(id))
		}
		if !slices.Equal(index.phrase.sequences[0], encoded) {
			t.Fatalf("sequence mismatch for %q", text)
		}
		if !slices.Equal(index.MatchPhrase(strings.Join(want, " ")), []uint32{0}) {
			t.Fatalf("phrase mismatch for %q", text)
		}
	}
	check("seed0 K 猫 k", "seed0", "k", "猫", "k")
	before := index.Info()
	check("SEED0-K\xff猫 K", "seed0", "k", "猫", "k")
	if index.Info() != before || index.termIDs["seed0"] != 0 || index.termIDs["猫"] < 128 {
		t.Fatal("normalized replay changed stats or missed mixed-width IDs")
	}
	check("seed0 k k 猫", "seed0", "k", "k", "猫")
	if len(index.MatchPhrase("猫 k")) != 0 {
		t.Fatal("stale phrase after reorder")
	}
	check("seed0 k 猫", "seed0", "k", "猫")
	check("seed0 k 猫 猫", "seed0", "k", "猫", "猫")
	check("seed0 k 猫 z", "seed0", "k", "猫", "z")
	last := index.termIDs["z"]
	check("seed0 k 猫", "seed0", "k", "猫")
	check("seed0 k 猫 y", "seed0", "k", "猫", "y")
	if index.termIDs["y"] != last || len(index.MatchAll("z")) != 0 {
		t.Fatal("unexpected recycled term")
	}
	for _, n := range []int{1, 8, 128, 1024} {
		text := strings.Repeat("猫 k ", n)
		index.Upsert(0, text)
		run := func() { index.Upsert(0, text) }
		t.Logf("CHU13S replay%d allocs=%.0f", n, testing.AllocsPerRun(32, run))
		if !slices.Equal(index.MatchPhrase(text), []uint32{0}) {
			t.Fatalf("lost replay at %d pairs", n)
		}
	}
	index.Upsert(0, "!!")
	if index.Delete(0) || len(index.MatchAll("猫")) != 0 {
		t.Fatal("empty replacement did not remove row")
	}
}
