package hatCache

import (
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"hatrie_cache/hat/hatSql"
)

func TestSQLPostingTailMemory(t *testing.T) {
	shape := os.Getenv("SQL_POSTING_MEMORY")
	if shape == "" {
		t.Skip("run make test-sql-text-posting-tail-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("need complete allocation sampling and a single P")
	}
	rows, want := postingFixture(t, shape)
	var index sqlJSONTextIndex
	source := sqlJSONSource{raw: "fixture"}
	controlled := os.Getenv("SQL_POSTING_CONTROL") == "1"
	var before, after runtime.MemStats
	if controlled {
		if os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
			t.Fatal("controlled profile requires automatic GC disabled")
		}
		runtime.GC()
		runtime.ReadMemStats(&before)
	}
	if err := refreshSQLJSONTextIndexSourceRows(&index, "body", source, rows); err != nil {
		t.Fatal(err)
	}
	if controlled {
		if shape == "reuse" {
			index.positionsReady = true
			if err := refreshSQLJSONTextIndexSourceRows(&index, "body", source, rows); err != nil || !index.positionsReady {
				t.Fatal("expected current index reuse")
			}
		}
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC {
			t.Fatal("collection during controlled refresh")
		}
		t.Log("posting-controlled", shape)
	}
	if !reflect.DeepEqual(index.tokens, want) || !reflect.DeepEqual(index.tokenKeys, sortedSQLTextTokenKeys(want)) {
		t.Fatal("refresh differs from TextTokens")
	}
	allocated, held := postingRefreshProfile(t, refreshSQLJSONTextIndexSourceRows, os.Getenv("SQL_POSTING_SITES") == "1")
	runtime.KeepAlive(index)
	index = sqlJSONTextIndex{}
	total, released := postingRefreshBytes(t, refreshSQLJSONTextIndexSourceRows)
	if total != allocated || held <= 0 || held > allocated || released != 0 {
		t.Fatalf("invalid profile allocated=%d held=%d total=%d remaining=%d", allocated, held, total, released)
	}
	t.Logf("posting-memory %s %d %d %d", shape, allocated, held, released)
}

func postingFixture(t testing.TB, shape string) ([]SQLRow, map[string][]int) {
	rows := make([]SQLRow, 10000)
	if shape == "fold" {
		rows = rows[:32]
	}
	var vocabulary string
	if shape == "many" {
		rows = rows[:512]
		words := make([]string, 128)
		for i := range words {
			words[i] = "term" + strconv.Itoa(i)
		}
		vocabulary = strings.Join(words, " ") + " term0 term127"
	}
	want := make(map[string][]int)
	for i := range rows {
		var body string
		switch shape {
		case "eight":
			body = "a b c d e f g h A H"
		case "nine":
			body = "a b c d e f g h A i I H"
		case "many":
			body = vocabulary
		case "prefix", "reuse":
			body = "ordinary database record"
			if i%100 == 0 {
				body = "cacheable target record"
			}
		case "repeat":
			body = strings.Repeat("a b a ", 16)
		case "mixed":
			body = "Go 世界 Go Ⅲ ⅲ\xffGO"
		case "empty":
			body = "..."
		case "distinct":
			body = "item" + strconv.Itoa(i) + " Common Common"
		case "fold":
			body = "A" + strings.Repeat(" ", 65534) + "a"
		default:
			t.Fatal("unknown posting workload")
		}
		rows[i] = SQLRow{"body": body}
		for _, term := range hatSql.TextTokens(body) {
			want[term] = append(want[term], i)
		}
	}
	return rows, want
}

func postingRefreshBytes(t *testing.T, build any) (allocated, live int64) {
	return postingRefreshProfile(t, build, false)
}

func postingRefreshProfile(t *testing.T, build any, sites bool) (allocated, live int64) {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	profile := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(profile, true)
	if !ok {
		t.Fatal("incomplete refresh profile")
	}
	name := runtime.FuncForPC(reflect.ValueOf(build).Pointer()).Name()
	for _, rec := range profile[:n] {
		frames := runtime.CallersFrames(rec.Stack())
		var leaf runtime.Frame
		for {
			frame, more := frames.Next()
			if leaf.Function == "" {
				leaf = frame
			}
			if frame.Function == name {
				if sites && rec.AllocObjects > 0 {
					if rec.AllocBytes%rec.AllocObjects != 0 {
						t.Fatal("nonuniform allocation record")
					}
					t.Logf("posting-site %s:%d:%d:%d %d %d", leaf.Function, leaf.Line, frame.Line,
						rec.AllocBytes/rec.AllocObjects, rec.AllocBytes, rec.InUseBytes())
				}
				allocated += rec.AllocBytes
				live += rec.InUseBytes()
				break
			}
			if !more {
				break
			}
		}
	}
	return allocated, live
}

func TestSQLTextPostingTailRefresh(t *testing.T) {
	const field = "description"
	rows := make([]SQLRow, 2048)
	for i := range rows {
		word := "term" + strconv.Itoa(i)
		rows[i] = SQLRow{field: word + " Common " + word + " COMMON", "body": "wrong"}
	}
	const singles = "0 1 2 3 4 5 6 7 8 9 a b c d e f g h i j k l m n o p q r s t u v w x y z"
	next := []SQLRow{
		{field: singles + " " + strings.ToUpper(singles)},
		{field: "p 0 q 1 9 y 0 P go GO K k １ 1 ² 2 世界 世界"},
		{field: "世界 0 0 a A Straße STRAẞE " + singles},
		nil, {field: nil}, {field: false}, {field: "Straße STRAẞE ⅓\xff⅓"},
		{field: "İ K k K i 世界 世界"}, {field: strings.Repeat("a b a ", 1024)},
		{field: "a b c a d e f g G"},
		{field: "a b c d e f g h A H"},
		{field: "a b c d e f g h A i I h a j j"},
		{field: strings.Repeat("a b c d e f g h i j k l ", 128)},
	}
	for _, tracked := range []bool{false, true} {
		var index sqlJSONTextIndex
		for i, batch := range [][]SQLRow{rows, next, nil, rows} {
			source := sqlJSONSource{raw: strconv.Itoa(i), generation: uint64(i + 1), tracked: tracked}
			want := make(map[string][]int)
			for id, row := range batch {
				text, _ := row[field].(string)
				for _, term := range hatSql.TextTokens(text) {
					want[term] = append(want[term], id)
				}
			}
			if err := refreshSQLJSONTextIndexSourceRows(&index, field, source, batch); err != nil {
				t.Fatal(err)
			}
			expected := sqlJSONTextIndex{
				sqlJSONIndexState: sqlJSONIndexState{raw: source.raw, generation: source.generation, ready: true},
				rows:              batch,
				tokens:            want,
				tokenKeys:         sortedSQLTextTokenKeys(want),
			}
			if !reflect.DeepEqual(index, expected) {
				t.Fatalf("tracked=%t batch=%d rebuild mismatch", tracked, i)
			}
			index.positionsReady = true
			index.positions = map[string][]sqlJSONTextPosition{"sentinel": nil}
			expected.positionsReady = true
			expected.positions = map[string][]sqlJSONTextPosition{"sentinel": nil}
			if tracked {
				source.raw = "ignored"
			} else {
				source.generation++
			}
			if err := refreshSQLJSONTextIndexSourceRows(&index, field, source, []SQLRow{{field: "unused"}}); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(index, expected) {
				t.Fatalf("tracked=%t batch=%d current source lost cached state", tracked, i)
			}
		}
	}
}

func TestSQLTextPostingTail(t *testing.T) {
	rows := []SQLRow{
		{"body": "Go go CACHE go"},
		{"body": 42}, nil, {"body": "!!!"},
		{"body": "Go Ⅲ ⅲ go 世界\xff世界"},
		{"body": "cache_cache GO"},
	}
	index := &sqlJSONTextIndex{positionsReady: true, positions: map[string][]sqlJSONTextPosition{}}
	source := sqlJSONSource{generation: 7, tracked: true}
	if err := refreshSQLJSONTextIndexSourceRows(index, "body", source, rows); err != nil {
		t.Fatal(err)
	}
	want := map[string][]int{"go": {0, 4, 5}, "cache": {0, 5}, "ⅲ": {4}, "世界": {4}}
	if !reflect.DeepEqual(index.tokens, want) || !reflect.DeepEqual(index.tokenKeys, []string{"cache", "go", "ⅲ", "世界"}) ||
		index.positionsReady || index.positions != nil || !source.current(index.sqlJSONIndexState) {
		t.Fatalf("unexpected rebuilt index %+v", index)
	}
	if got := sqlPostingTailTrial(rows); !reflect.DeepEqual(got, index.tokens) {
		t.Fatalf("posting tail mismatch %v", got)
	}
}

// Only valid for a fresh index populated in increasing row order.
func sqlPostingTailTrial(rows []SQLRow) map[string][]int {
	tokens := make(map[string][]int)
	for i, row := range rows {
		text, ok := row["body"].(string)
		if !ok {
			continue
		}
		for token := range strings.FieldsFuncSeq(strings.ToLower(text), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		}) {
			ids := tokens[token]
			if len(ids) == 0 || ids[len(ids)-1] != i {
				tokens[token] = append(ids, i)
			}
		}
	}
	return tokens
}

func TestSQLTextPostingTailAllocations(t *testing.T) {
	if os.Getenv("HATRIE_SQL_POSTING_TAIL") != "1" {
		t.Skip("run make test-sql-text-posting-tail for the allocation screen")
	}
	for _, tc := range []struct{ name, body string }{
		{"prefix", "ordinary database record"},
		{"repeat", strings.Repeat("a b a ", 16)},
		{"mixed", "Go 世界 Go Ⅲ ⅲ\xffGO"},
		{"empty", "..."},
	} {
		rows := make([]SQLRow, 10000)
		for i := range rows {
			body := tc.body
			if tc.name == "prefix" && i%100 == 0 {
				body = "cacheable target record"
			}
			rows[i] = SQLRow{"body": body}
		}
		var primary, trial sqlJSONTextIndex
		source := sqlJSONSource{raw: "fixture"}
		rebuild := func() {
			primary = sqlJSONTextIndex{}
			if err := refreshSQLJSONTextIndexSourceRows(&primary, "body", source, rows); err != nil {
				t.Fatal(err)
			}
		}
		candidate := func() {
			tokens := sqlPostingTailTrial(rows)
			trial = sqlJSONTextIndex{
				sqlJSONIndexState: sqlJSONIndexState{raw: source.raw, ready: true},
				rows:              rows,
				tokens:            tokens,
				tokenKeys:         sortedSQLTextTokenKeys(tokens),
			}
		}
		rebuild()
		candidate()
		if !reflect.DeepEqual(primary, trial) {
			t.Fatalf("%s index mismatch", tc.name)
		}
		before := testing.AllocsPerRun(5, rebuild)
		after := testing.AllocsPerRun(5, candidate)
		t.Logf("%s allocations per rebuild %.0f -> %.0f", tc.name, before, after)
	}
}
