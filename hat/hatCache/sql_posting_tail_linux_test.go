package hatCache

import (
	"reflect"
	"testing"
)

var postingShapes = []string{"prefix", "repeat", "mixed", "empty", "distinct", "fold", "reuse"}
var unionShapes = []string{"overlap", "sparse", "dense", "boundary", "miss", "rows1", "rows63", "rows64", "rows65"}

func phraseUnionPlan(t testing.TB, shape string) (func(), func()) {
	size := 20000
	if n, ok := map[string]int{"rows1": 1, "rows63": 63, "rows64": 64, "rows65": 65}[shape]; ok {
		shape, size = "boundary", n
	}
	trie, queries, want := phraseUnionFixture(t, shape, size)
	var rows []SQLRow
	resolve := func() { rows = resolvePhraseUnion(t, trie, queries) }
	check := func() { checkPhraseUnion(t, rows, want) }
	resolve()
	check()
	return resolve, check
}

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

func TestSQLPhraseUnionPlan(t *testing.T) {
	checkSQLIndexPlan(t, unionShapes, phraseUnionPlan)
}

func TestSQLPositionPlan(t *testing.T) {
	checkSQLIndexPlan(t, postingShapes, positionPlan)
}

func TestSQLPostingTailPlan(t *testing.T) {
	checkSQLIndexPlan(t, postingShapes, postingPlan)
}

func checkSQLIndexPlan(t *testing.T, shapes []string, plan func(testing.TB, string) (func(), func())) {
	for _, shape := range shapes {
		t.Run(shape, func(t *testing.T) {
			refresh, check := plan(t, shape)
			for range 2 {
				refresh()
				check()
			}
		})
	}
}

func BenchmarkSQLPhraseUnion(b *testing.B) {
	benchmarkSQLIndexPlan(b, unionShapes, phraseUnionPlan)
}

func BenchmarkSQLPostingTail(b *testing.B) {
	benchmarkSQLIndexPlan(b, postingShapes, postingPlan)
}

func BenchmarkSQLPosition(b *testing.B) {
	benchmarkSQLIndexPlan(b, postingShapes, positionPlan)
}

func benchmarkSQLIndexPlan(b *testing.B, shapes []string, plan func(testing.TB, string) (func(), func())) {
	for _, shape := range shapes {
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
