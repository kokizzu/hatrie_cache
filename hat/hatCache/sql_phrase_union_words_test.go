package hatCache

import (
	"encoding/json"
	"os"
	"reflect"
	"runtime"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func phraseUnionFixture(t testing.TB, shape string, size int) (*HatTrie, []hatSql.SQLTextProximityQuery, []SQLRow) {
	t.Helper()
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	rows := make([]SQLRow, size)
	want := make([]SQLRow, 0)
	queries := []hatSql.SQLTextProximityQuery{{Query: "release notes"}, {Query: "alpha beta"}}
	for i := range rows {
		body := "alpha unrelated document"
		switch shape {
		case "overlap":
			if i%500 == 0 {
				body = "alpha beta gamma release notes"
			}
		case "sparse":
			if i%500 == 0 {
				body = "alpha beta"
			} else if i%500 == 250 {
				body = "release notes"
			}
		case "dense":
			if i%10 != 0 {
				body = "alpha beta"
			}
		case "boundary":
			queries[0].MaxGap = 1
			if i%64 == 0 || i%64 == 63 || i == size-1 {
				body = "release old notes"
			}
		case "miss":
		default:
			t.Fatal("unexpected union fixture")
		}
		rows[i] = SQLRow{"id": float64(i), "body": body}
		if body != "alpha unrelated document" {
			want = append(want, rows[i])
		}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	trie.UpsertString("articles", string(data))
	if err := trie.CreateSQLJSONTextIndex("articles", "body"); err != nil {
		t.Fatal(err)
	}
	return trie, queries, want
}

func resolvePhraseUnion(t testing.TB, trie *HatTrie, queries []hatSql.SQLTextProximityQuery) []SQLRow {
	rows, ok, err := trie.ResolveSQLTextProximityUnionSource("CACHE", "articles", "body", queries)
	if err != nil || !ok {
		t.Fatalf("availability=%t error=%v", ok, err)
	}
	return rows
}

func checkPhraseUnion(t testing.TB, rows, want []SQLRow) {
	if cap(rows) != cap(want) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("union len/cap=%d/%d want %d/%d or mismatched rows", len(rows), cap(rows), len(want), cap(want))
	}
}

func TestSQLTextPhraseUnionWords(t *testing.T) {
	for _, size := range []int{0, 1, 63, 64, 65, 127, 128, 129, 257} {
		trie, queries, want := phraseUnionFixture(t, "boundary", size)
		rows := resolvePhraseUnion(t, trie, queries)
		checkPhraseUnion(t, rows, want)
		queries[0], queries[1] = queries[1], queries[0]
		again := resolvePhraseUnion(t, trie, append(queries, queries[1]))
		checkPhraseUnion(t, again, want)
		if len(rows) > 0 && reflect.ValueOf(rows[0]).Pointer() != reflect.ValueOf(again[0]).Pointer() {
			t.Fatal("lost shared snapshot row")
		}
		checkPhraseUnion(t, resolvePhraseUnion(t, trie, nil), []SQLRow{})
	}
}

func TestSQLPhraseUnionMemory(t *testing.T) {
	shape := os.Getenv("SQL_POSTING_MEMORY")
	if shape == "" {
		t.Skip("run make test-sql-union-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("need complete allocation sampling and a single P")
	}
	trie, queries, want := phraseUnionFixture(t, shape, 20000)
	if _, ok, err := trie.ResolveSQLTextProximitySource("CACHE", "articles", "body", "alpha beta", 0); err != nil || !ok {
		t.Fatalf("warmup availability=%t error=%v", ok, err)
	}
	rows := resolvePhraseUnion(t, trie, queries)
	checkPhraseUnion(t, rows, want)
	build := (*HatTrie).resolveSQLTextProximityUnionSource
	allocated, held := postingRefreshBytes(t, build)
	runtime.KeepAlive(rows)
	rows = nil
	total, remaining := postingRefreshBytes(t, build)
	if total != allocated || allocated == 0 || held > allocated || remaining != 0 {
		t.Fatalf("invalid union profile allocated=%d held=%d total=%d remaining=%d", allocated, held, total, remaining)
	}
	t.Logf("posting-memory %s %d %d %d", shape, allocated, held, remaining)
}
