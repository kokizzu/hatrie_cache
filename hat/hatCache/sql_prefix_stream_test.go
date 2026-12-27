package hatCache

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestSQLTextPrefixStreamScan(t *testing.T) {
	measure := os.Getenv("SQL_PREFIX_BYTES") == "1"
	if measure && runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("resource checks require one P")
	}
	words := make([]string, 128)
	for i := range words {
		words[i] = fmt.Sprintf("word%03d", i)
	}
	long := strings.Join(words, " ")
	for _, tc := range []struct {
		name, body, prefix string
		hit                bool
	}{
		{"early", "marker " + long, "mar", true},
		{"late", long + " marker", "mar", true},
		{"miss", long, "ord", false},
		{"repeat", strings.Repeat("word ", 256), "wo", true},
		{"mixed", strings.ToUpper(long) + " École", "éC", true},
		{"duplicate", "Kelp", "K k K", true},
		{"invalid", long, "w x", false},
		{"empty", long, "!!!", false},
		{"short", "one", "one", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trie := newTestTrie(t)
			rows := make([]SQLRow, 16)
			var want []SQLRow
			for i := range rows {
				body := tc.body
				if i%4 == 0 {
					body = "unrelated"
				} else if tc.hit {
					want = append(want, SQLRow{"id": float64(i)})
				}
				rows[i] = SQLRow{"body": body, "id": i}
			}
			data, err := json.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			trie.UpsertString("articles", string(data))
			query := "FROM CACHE('articles') AS a WHERE CONTAINS_PREFIX(a.body, '" + tc.prefix + "') SELECT a.id ORDER BY a.id"
			check := func() {
				result, err := ExecuteSQLQuery(query, trie)
				if err != nil {
					t.Fatal(err)
				}
				if len(result.Rows) != len(want) || len(want) > 0 && !reflect.DeepEqual(result.Rows, want) {
					t.Fatalf("rows = %#v, want %#v", result.Rows, want)
				}
			}
			check()
			if !measure {
				return
			}
			runtime.GC()
			defer debug.SetGCPercent(debug.SetGCPercent(-1))
			check()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 32 {
				check()
			}
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("GC during scan sample")
			}
			t.Logf("prefix32 %s %d %d", tc.name, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
		})
	}
}
