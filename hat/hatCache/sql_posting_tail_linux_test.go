package hatCache

import (
	"reflect"
	"testing"
)

var postingShapes = []string{"prefix", "repeat", "mixed", "empty", "distinct", "fold", "reuse"}

func postingPlan(t testing.TB, shape string) (func(), func()) {
	rows, want := postingFixture(t, shape)
	var index sqlJSONTextIndex
	source := sqlJSONSource{tracked: true, generation: 1}
	reuse := shape == "reuse"
	refresh := func() {
		if !reuse {
			source.generation++
		}
		if err := refreshSQLJSONTextIndexSourceRows(&index, "body", source, rows); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	index.positionsReady = true
	return refresh, func() {
		if index.positionsReady != reuse || !source.current(index.sqlJSONIndexState) ||
			!reflect.DeepEqual(index.tokens, want) || !reflect.DeepEqual(index.tokenKeys, sortedSQLTextTokenKeys(want)) {
			t.Fatal("unexpected SQL text refresh or reuse")
		}
	}
}

func TestSQLPostingTailPlan(t *testing.T) {
	for _, shape := range postingShapes {
		t.Run(shape, func(t *testing.T) {
			refresh, check := postingPlan(t, shape)
			for range 2 {
				refresh()
				check()
			}
		})
	}
}

func BenchmarkSQLPostingTail(b *testing.B) {
	for _, shape := range postingShapes {
		b.Run(shape, func(b *testing.B) {
			refresh, check := postingPlan(b, shape)
			b.ResetTimer()
			start := row50CPU(b)
			for range b.N {
				refresh()
			}
			elapsed := row50CPU(b) - start
			b.StopTimer()
			b.ReportMetric(float64(elapsed)/float64(b.N), "cpu-ns/op")
			check()
		})
	}
}
