package hatCache

import (
	"reflect"
	"slices"
	"strings"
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

var splitPostingShapes = append(slices.Clone(postingShapes), "eight", "nine", "many")

func TestSQLSplitPostingPlan(t *testing.T) {
	checkSQLIndexPlan(t, splitPostingShapes, postingPlan)
}

func BenchmarkSQLSplitPosting(b *testing.B) {
	benchmarkSQLIndexPlan(b, splitPostingShapes, postingPlan)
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

var compositeScratchShapes = []string{"triple", "wide", "pair", "invalid", "empty", "reuse", "mixed"}

func compositePostingsEqual(got, want map[string][]SQLRow) bool {
	if !reflect.DeepEqual(got, want) {
		return false
	}
	for key, expected := range want {
		rows := got[key]
		for i, row := range expected {
			if reflect.ValueOf(rows[i]).Pointer() != reflect.ValueOf(row).Pointer() {
				return false
			}
		}
	}
	return true
}

func TestSQLCompositePostingIdentity(t *testing.T) {
	a, b := SQLRow{"v": true}, SQLRow{"v": true}
	want := map[string][]SQLRow{"k": {a, b}}
	for name, rows := range map[string][]SQLRow{
		"reversed":  {b, a},
		"duplicate": {a, a},
		"copy":      {a, {"v": true}},
	} {
		t.Run(name, func(t *testing.T) {
			if compositePostingsEqual(map[string][]SQLRow{"k": rows}, want) {
				t.Fatal("accepted incorrect row identity")
			}
		})
	}
	if !compositePostingsEqual(map[string][]SQLRow{"k": {a, b}}, want) {
		t.Fatal("rejected original rows")
	}
}

func compositeScratchPlan(t testing.TB, shape string) (func(), func()) {
	fields, rows := compositeScratchFixture(t, shape)
	index := sqlJSONCompositeIndex{fields: fields}
	source := sqlJSONSource{tracked: true, generation: 1}
	refresh := func() {
		if shape != "reuse" {
			source.generation++
		}
		if err := refreshSQLJSONCompositeIndexSourceRows(&index, source, rows); err != nil {
			t.Fatal(err)
		}
	}
	want := make(map[string][]SQLRow)
	if shape == "mixed" {
		keys := [...]string{
			"0\x00s:e\x00u\x00b:1", "1\x00s:us\x00b:0", "2\x00s:e\x00u\x00b:1",
			"0\x00s:us\x00b:0", "1\x00s:e\x00u\x00b:1", "2\x00s:us\x00b:0",
		}
		for i, row := range rows {
			if i%5 != 4 {
				key := keys[i%len(keys)]
				want[key] = append(want[key], row)
			}
		}
	} else if shape != "invalid" {
		for i, row := range rows {
			part := "b:0"
			if i%10 == 0 {
				part = "b:1"
			}
			key := part + strings.Repeat("\x00"+part, len(fields)-1)
			want[key] = append(want[key], row)
		}
	}
	refresh()
	key := "b:1" + strings.Repeat("\x00b:1", len(fields)-1)
	var first *SQLRow
	if shape == "reuse" {
		first = &index.rows[key][0]
	}
	check := func() {
		if !source.current(index.sqlJSONIndexState) || !compositePostingsEqual(index.rows, want) {
			t.Fatal("unexpected composite postings")
		}
		if first != nil && first != &index.rows[key][0] {
			t.Fatal("ready index was rebuilt")
		}
	}
	check()
	return refresh, check
}

func TestSQLCompositeScratchPlan(t *testing.T) {
	checkSQLIndexPlan(t, compositeScratchShapes, compositeScratchPlan)
}

func BenchmarkSQLCompositeScratch(b *testing.B) {
	benchmarkSQLIndexPlan(b, compositeScratchShapes, compositeScratchPlan)
}
