package hatSql

import (
	"os"
	"reflect"
	"runtime"
	"testing"
)

// Compiled only by the FTS-081 overlay. Each arm uses the same indirect
// call site in the real parser, and no other tests run concurrently.
var fts081Queries = []struct {
	name, alias string
	valid       bool
}{
	{"long", "customer_display_name", true},
	{"short", "total", true},
	{"transposed", "FRMO", false},
	{"missing", "GROU", false},
	{"explicit", "AS GROU", true},
}

func TestFTS081Parser(t *testing.T) {
	for _, tc := range fts081Queries {
		t.Run(tc.name, func(t *testing.T) {
			defer func() { nearestSQLName = fts081Original }()
			source := "SELECT name " + tc.alias + " FROM CACHE('users')"
			parse := func(fn func(string, []string) string) (*ParsedQuery, error, int) {
				calls := 0
				nearestSQLName = func(value string, names []string) string {
					calls++
					return fn(value, names)
				}
				q, err := ParseSQLQueryWithCache(source, nil, NewSQLPreparedQueryCache(0))
				return q, err, calls
			}
			want, primaryErr, calls := parse(fts081Original)
			got, candidateErr, candidateCalls := parse(fts081Nearest)
			if (calls == 0) != (tc.name == "explicit") || calls != candidateCalls {
				t.Fatalf("unexpected suggestion calls primary=%d bounded=%d", calls, candidateCalls)
			}
			if (primaryErr == nil) != tc.valid || (want != nil) != tc.valid {
				t.Fatalf("unexpected primary outcome: %v", primaryErr)
			}
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(candidateErr, primaryErr) {
				t.Fatalf("parser mismatch primary=%#v bounded=%#v", primaryErr, candidateErr)
			}
			if !tc.valid {
				if _, ok := primaryErr.(*Diagnostic); !ok {
					t.Fatalf("expected diagnostic, got %T", primaryErr)
				}
				t.Logf("diagnostic=%#v", primaryErr)
			}
			cache := NewSQLPreparedQueryCache(0)
			allocs := func(fn func(string, []string) string) float64 {
				nearestSQLName = fn
				return testing.AllocsPerRun(100, func() {
					result, err := ParseSQLQueryWithCache(source, nil, cache)
					if (err == nil) != tc.valid || (result != nil) != tc.valid {
						t.Fatal("parser outcome changed during allocation check")
					}
				})
			}
			before, after := allocs(fts081Original), allocs(fts081Nearest)
			t.Logf("calls=%d allocs/op primary=%g bounded=%g", calls, before, after)
			if after > before || (tc.name == "explicit" && before != after) {
				t.Fatal("allocation regression or changed explicit alias control")
			}
		})
	}
}

func TestFTS081Costs(t *testing.T) {
	name := os.Getenv("FTS081_COST")
	if name == "" {
		t.Skip("run make inspect-fts081-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P with automatic GC disabled")
	}
	defer func() { nearestSQLName = fts081Original }()
	for _, tc := range fts081Queries {
		switch name {
		case tc.name + "/primary":
			nearestSQLName = fts081Original
		case tc.name + "/bounded":
			nearestSQLName = fts081Nearest
		default:
			continue
		}
		source := "SELECT name " + tc.alias + " FROM CACHE('users')"
		cache := NewSQLPreparedQueryCache(0)
		run := func() {
			q, err := ParseSQLQueryWithCache(source, nil, cache)
			if (err == nil) != tc.valid || (q != nil) != tc.valid {
				t.Fatal("unexpected parser outcome")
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
				t.Fatal("collection during parse")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("parser-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatalf("unknown parser case %q", name)
}

func BenchmarkFTS081Parser(b *testing.B) {
	for _, tc := range fts081Queries {
		for _, arm := range []struct {
			name string
			fn   func(string, []string) string
		}{{"primary", fts081Original}, {"bounded", fts081Nearest}} {
			b.Run(tc.name+"/"+arm.name, func(b *testing.B) {
				defer func() { nearestSQLName = fts081Original }()
				nearestSQLName = arm.fn
				source := "SELECT name " + tc.alias + " FROM CACHE('users')"
				cache := NewSQLPreparedQueryCache(0)
				b.ReportAllocs()
				for b.Loop() {
					q, err := ParseSQLQueryWithCache(source, nil, cache)
					if (err == nil) != tc.valid || (q != nil) != tc.valid {
						b.Fatal("unexpected parser outcome")
					}
				}
			})
		}
	}
}
