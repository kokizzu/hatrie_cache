package hatCache

import (
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func referencePositions(rows []SQLRow, field string) map[string][]sqlJSONTextPosition {
	want := make(map[string][]sqlJSONTextPosition)
	for i, row := range rows {
		text, _ := row[field].(string)
		for _, token := range hatSql.TextTokenPositions(text) {
			want[token.Token] = append(want[token.Token], sqlJSONTextPosition{row: uint32(i), position: uint32(token.Position)})
		}
	}
	return want
}

func TestSQLTextPositionStream(t *testing.T) {
	const field = "note"
	var index sqlJSONTextIndex
	for i, rows := range [][]SQLRow{
		{nil, {field: 1}, {field: "a a K k İ i ⅲ\xffⅢ 世界"}, {field: "a!a", "body": "unused"}},
		{{field: strings.Repeat("x z x ", 4096)}, {field: "z x"}},
		nil,
	} {
		source := sqlJSONSource{tracked: true, generation: uint64(i + 1)}
		if err := refreshSQLJSONTextIndexSourceRows(&index, field, source, rows); err != nil {
			t.Fatal(err)
		}
		if index.positionsReady || index.positions != nil {
			t.Fatal("refresh must invalidate positions")
		}
		ensureSQLJSONTextPositions(&index, field)
		want := referencePositions(rows, field)
		if !index.positionsReady || !reflect.DeepEqual(index.positions, want) {
			t.Fatalf("wrong positions for batch %d", i)
		}
		if n := testing.AllocsPerRun(5, func() { ensureSQLJSONTextPositions(&index, field) }); n != 0 {
			t.Fatalf("ready index allocated %v times", n)
		}
	}
}

func TestSQLPositionMemory(t *testing.T) {
	shape := os.Getenv("SQL_POSTING_MEMORY")
	if shape == "" {
		t.Skip("run make test-sql-position-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("need complete allocation sampling and a single P")
	}
	rows, _ := postingFixture(t, shape)
	var index sqlJSONTextIndex
	if err := refreshSQLJSONTextIndexSourceRows(&index, "body", sqlJSONSource{raw: "fixture"}, rows); err != nil {
		t.Fatal(err)
	}
	ensureSQLJSONTextPositions(&index, "body")
	if !reflect.DeepEqual(index.positions, referencePositions(rows, "body")) {
		t.Fatal("position mismatch")
	}
	allocated, held := postingRefreshBytes(t, ensureSQLJSONTextPositions)
	runtime.KeepAlive(index)
	index = sqlJSONTextIndex{}
	total, released := postingRefreshBytes(t, ensureSQLJSONTextPositions)
	if total != allocated || held <= 0 || held > allocated || released != 0 {
		t.Fatalf("invalid profile allocated=%d held=%d total=%d remaining=%d", allocated, held, total, released)
	}
	t.Logf("posting-memory %s %d %d %d", shape, allocated, held, released)
}
