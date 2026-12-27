package hatCache

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/kpango/fastime"
)

func preparePrefixScan(t testing.TB, measure, paired bool) {
	if (measure || paired) && runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("resource checks require one P")
	}
	// Dedicated process only. These rows have no expiry or clock expressions.
	if paired || measure && os.Getenv("SQL_PREFIX_ISOLATE") == "1" {
		if !fastime.IsDaemonRunning() {
			t.Fatal("expected default timer")
		}
		fastime.Stop()
		t.Cleanup(func() {
			fastime.StartTimerD(context.Background(), 5*time.Millisecond)
			if !fastime.IsDaemonRunning() {
				t.Fatal("prefix timer restart failed")
			}
			t.Log("prefix timer restored")
		})
		if fastime.IsDaemonRunning() {
			t.Fatal("prefix timer stop failed")
		}
		t.Log("prefix timer stopped")
	}
	if paired || measure && os.Getenv("SQL_PREFIX_WARM") == "1" {
		trie := CreateHatTrie()
		t.Cleanup(trie.Destroy)
		trie.UpsertString("articles", `[{"id":1,"body":"one"},{"id":2,"body":"two"}]`)
		const query = "FROM CACHE('articles') AS a WHERE CONTAINS_PREFIX(a.body, 'o') SELECT a.id ORDER BY a.id"
		for range 32768 {
			result, err := ExecuteSQLQuery(query, trie)
			if err != nil || len(result.Rows) != 1 || result.Rows[0]["id"] != float64(1) {
				t.Fatalf("prefix warmup failed: %v", err)
			}
		}
		t.Log("prefix warmup complete")
	}
}

type prefixScanCase struct {
	name, body, prefix string
	hit                bool
}

func prefixScanCases() []prefixScanCase {
	words := make([]string, 128)
	for i := range words {
		words[i] = fmt.Sprintf("word%03d", i)
	}
	long := strings.Join(words, " ")
	return []prefixScanCase{
		{"early", "marker " + long, "mar", true},
		{"late", long + " marker", "mar", true},
		{"miss", long, "ord", false},
		{"repeat", strings.Repeat("word ", 256), "wo", true},
		{"mixed", strings.ToUpper(long) + " École", "éC", true},
		{"duplicate", "Kelp", "K k K", true},
		{"invalid", long, "w x", false},
		{"empty", long, "!!!", false},
		{"short", "one", "one", true},
	}
}

func (tc prefixScanCase) runner(t testing.TB) func() {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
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
	return func() {
		result, err := ExecuteSQLQuery(query, trie)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Rows) != len(want) || len(want) > 0 && !reflect.DeepEqual(result.Rows, want) {
			t.Fatalf("rows = %#v, want %#v", result.Rows, want)
		}
	}
}

func BenchmarkSQLPrefixScan(b *testing.B) {
	if os.Getenv("SQL_PREFIX_PAIRED") != "1" {
		b.Skip("requires dedicated prefix scan process")
	}
	preparePrefixScan(b, false, true)
	for _, tc := range prefixScanCases() {
		b.Run(tc.name, func(b *testing.B) {
			check := tc.runner(b)
			check()
			b.ReportAllocs()
			for b.Loop() {
				check()
			}
		})
	}
}

func TestSQLTextPrefixStreamScan(t *testing.T) {
	measure := os.Getenv("SQL_PREFIX_BYTES") == "1"
	preparePrefixScan(t, measure, os.Getenv("SQL_PREFIX_PAIRED") == "1")
	for _, tc := range prefixScanCases() {
		t.Run(tc.name, func(t *testing.T) {
			check := tc.runner(t)
			check()
			if !measure {
				return
			}
			batches := 1
			if os.Getenv("SQL_PREFIX_PROFILE") == "series" {
				batches = 8
			}
			for range batches {
				prefixScanSample(t, tc.name, check)
			}
		})
	}
}

func prefixScanSample(t *testing.T, name string, check func()) {
	runtime.GC()
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	check()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	prefixScanBatch(check)
	runtime.ReadMemStats(&after)
	if before.NumGC != after.NumGC {
		t.Fatal("GC during scan sample")
	}
	t.Logf("prefix32 %s %d %d", name, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
	mode := os.Getenv("SQL_PREFIX_PROFILE")
	if mode == "series" {
		for i, class := range after.BySize {
			if class.Size == 24 {
				t.Logf("size24 %d", class.Mallocs-before.BySize[i].Mallocs)
			}
		}
	}
	if mode == "1" || mode == "series" {
		prefixScanStacks(t)
	}
}

// Keep the measured calls distinct from warmup in the allocation profile.
//
//go:noinline
func prefixScanBatch(check func()) {
	for range 32 {
		check()
	}
}

func prefixScanStacks(t *testing.T) {
	if runtime.MemProfileRate != 1 {
		t.Fatal("all allocations must be sampled")
	}
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete allocation profile")
	}
	name := runtime.FuncForPC(reflect.ValueOf(prefixScanBatch).Pointer()).Name()
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		var path []string
		for {
			frame, more := frames.Next()
			if frame.Function == name {
				t.Logf("scanstack %d %d %s", record.AllocBytes, record.AllocObjects, strings.Join(path, " > "))
				break
			}
			path = append(path, fmt.Sprintf("%s:%d", frame.Function, frame.Line))
			if !more {
				break
			}
		}
	}
}
