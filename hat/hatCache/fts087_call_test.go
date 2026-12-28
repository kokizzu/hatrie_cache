package hatCache

import (
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
)

var fts087Calls = []struct{ name, field, suggestion string }{
	{"first", "xey", "key"},
	{"short", "ke", "key"},
	{"mixed", "PrIoRitX", "priority"},
	{"tie", "valuex", ""},
	{"transpose", "vlaue", "value"},
	{"deleteReplace", "kyeq", "key"},
	{"threeEdits", "xroirity", ""},
	{"boundary", "unix_secondsxx", "unix_seconds"},
	{"outside", "unix_secondsxxx", ""},
	{"long", strings.Repeat("x", 64), ""},
	{"valid", "key", ""},
}

func TestFTS087Call(t *testing.T) {
	for _, tc := range fts087Calls {
		t.Run(tc.name, func(t *testing.T) {
			const prefix = "CALL GET("
			source := prefix + tc.field + " => 'item')"
			got, err := CompileSQL(source)
			if tc.name == "valid" {
				if err != nil || !reflect.DeepEqual(got, CacheCommandRequest{Command: "GET", Key: "item"}) {
					t.Fatalf("valid call: %+v %v", got, err)
				}
			} else {
				want := &SQLDiagnostic{
					Message: "unknown CALL field " + strconv.Quote(tc.field) +
						"; expected key, value, values, subkey, pairs, priority, ttl_seconds, or unix_seconds",
					Line: 1, Column: len(prefix) + 1, EndColumn: len(prefix) + 1 + len(tc.field),
					Suggestion: tc.suggestion,
				}
				if !reflect.DeepEqual(err, want) || !reflect.DeepEqual(got, CacheCommandRequest{}) ||
					FormatSQLDiagnostic(source, err) != FormatSQLDiagnostic(source, want) {
					t.Fatalf("got %+v %v, want %+v", got, err, want)
				}
			}
			t.Logf("allocs/op=%g", testing.AllocsPerRun(100, func() { _, _ = CompileSQL(source) }))
		})
	}
}

func TestFTS087Concurrent(t *testing.T) {
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for _, field := range sqlCallFields {
				for _, typo := range []string{"x" + field, field + "xx", field + "xxx", field[1:]} {
					want := nearestSQLName(typo, sqlCallFields)
					_, err := CompileSQL("CALL GET(" + typo + " => 'item')")
					if diag, ok := err.(*SQLDiagnostic); !ok || diag.Suggestion != want {
						t.Errorf("%s: got %v, want suggestion %q", typo, err, want)
					}
				}
			}
		}()
	}
	workers.Wait()
}

func TestFTS087Costs(t *testing.T) {
	name := os.Getenv("FTS087_COST")
	if name == "" {
		t.Skip("run make inspect-call-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P with automatic GC disabled")
	}
	for _, tc := range fts087Calls {
		if name != tc.name {
			continue
		}
		source := "CALL GET(" + tc.field + " => 'item')"
		run := func() {
			got, err := CompileSQL(source)
			if tc.name == "valid" {
				if err != nil || got.Command != "GET" || got.Key != "item" {
					t.Fatal(err)
				}
			} else if d, ok := err.(*SQLDiagnostic); !ok || d.Suggestion != tc.suggestion {
				t.Fatalf("unexpected diagnostic %v", err)
			}
		}
		run()
		run()
		var samples [10][2]uint64
		var before, after runtime.MemStats
		for i := range samples {
			runtime.ReadMemStats(&before)
			run()
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during CompileSQL")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("call-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatalf("unknown CALL case %q", name)
}

func BenchmarkFTS087Call(b *testing.B) {
	for _, tc := range fts087Calls {
		b.Run(tc.name, func(b *testing.B) {
			source := "CALL GET(" + tc.field + " => 'item')"
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				got, err := CompileSQL(source)
				if tc.name == "valid" {
					if err != nil || got.Command != "GET" || got.Key != "item" {
						b.Fatal(err)
					}
				} else if d, ok := err.(*SQLDiagnostic); !ok || d.Suggestion != tc.suggestion {
					b.Fatalf("unexpected diagnostic %v", err)
				}
			}
		})
	}
}
