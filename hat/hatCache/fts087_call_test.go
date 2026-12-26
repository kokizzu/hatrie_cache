package hatCache

import (
	"reflect"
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
