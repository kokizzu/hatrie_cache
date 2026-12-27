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

func positionPlan(t testing.TB, shape string) (func(), func()) {
	rows, tokens := postingFixture(t, shape)
	var index sqlJSONTextIndex
	if err := refreshSQLJSONTextIndexSourceRows(&index, "body", sqlJSONSource{raw: "fixture"}, rows); err != nil {
		t.Fatal(err)
	}
	want := referencePositions(rows, "body")
	reuse := shape == "reuse"
	refresh := func() {
		if !reuse {
			index.positions = nil
			index.positionsReady = false
		}
		ensureSQLJSONTextPositions(&index, "body")
	}
	refresh()
	var first *sqlJSONTextPosition
	if reuse {
		first = &index.positions["record"][0]
	}
	check := func() {
		if !index.positionsReady || !reflect.DeepEqual(index.positions, want) || !reflect.DeepEqual(index.tokens, tokens) {
			t.Fatal("incorrect position index")
		}
		if reuse && first != &index.positions["record"][0] {
			t.Fatal("rebuilt ready positions")
		}
	}
	check()
	return refresh, check
}

func TestSQLPositionPlan(t *testing.T) {
	checkSQLIndexPlan(t, positionPlan)
}

func TestSQLPostingTailPlan(t *testing.T) {
	checkSQLIndexPlan(t, postingPlan)
}

func checkSQLIndexPlan(t *testing.T, plan func(testing.TB, string) (func(), func())) {
	for _, shape := range postingShapes {
		t.Run(shape, func(t *testing.T) {
			refresh, check := plan(t, shape)
			for range 2 {
				refresh()
				check()
			}
		})
	}
}

func BenchmarkSQLPostingTail(b *testing.B) {
	benchmarkSQLIndexPlan(b, postingPlan)
}

func BenchmarkSQLPosition(b *testing.B) {
	benchmarkSQLIndexPlan(b, positionPlan)
}

func benchmarkSQLIndexPlan(b *testing.B, plan func(testing.TB, string) (func(), func())) {
	for _, shape := range postingShapes {
		b.Run(shape, func(b *testing.B) {
			refresh, check := plan(b, shape)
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
