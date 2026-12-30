package hatSql_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestFTS259Pages(t *testing.T) {
	fts259Pages(t, false, 0)
}

func TestFTS259Concurrent(t *testing.T) {
	parts := benchmarkOrderedPartitions(2, 64)
	type hit struct {
		id      string
		offsets [2]int
	}
	var expected [2][]hit
	var offsets [2]int
	for i := range 64 {
		for p := range parts {
			row := parts[p].Rows[i]
			row["score"] = int64(i)
			offsets[p]++
			h := hit{fmt.Sprintf("%d-%d", p, i), offsets}
			expected[0] = append(expected[0], h)
			row["kind"] = "skip"
			if (i+p)%3 != 0 {
				row["kind"] = "keep"
				expected[1] = append(expected[1], h)
			}
		}
	}

	// Share immutable rows, but keep resolver counters and cursors per reader.
	var tokens [8][]string
	t.Run("readers", func(t *testing.T) {
		for reader := range tokens {
			t.Run(fmt.Sprint(reader), func(t *testing.T) {
				t.Parallel()
				size := [...]int{1, 3, 7, 32}[reader/2]
				query := "SELECT e.id FROM CACHE('events') AS e"
				if reader%2 != 0 {
					query += " WHERE e.kind = 'keep'"
				}
				query += " ORDER BY e.score"
				resolver := &partitionedKeysetResolver{partitions: parts}
				want := expected[reader%2]
				cursor := ""
				for start := 0; start < len(want); start += size {
					end := min(start+size, len(want))
					got, err := hatSql.ExecuteSQLQueryKeysetPage(context.Background(), query, resolver, nil, hatSql.SQLQueryOptions{}, size, cursor)
					if err != nil || len(got.Rows) != end-start || got.HasMore != (end < len(want)) {
						t.Fatalf("start=%d rows=%d more=%t error=%v", start, len(got.Rows), got.HasMore, err)
					}
					for i, row := range got.Rows {
						if row["id"] != want[start+i].id {
							t.Fatalf("row %d: %v, want %s", start+i, row, want[start+i].id)
						}
					}
					cursor = got.NextCursor
					if got.HasMore {
						fts259Cursor(t, cursor, end, want[end-1].offsets[:])
						tokens[reader] = append(tokens[reader], cursor)
					} else if cursor != "" {
						t.Fatal("unexpected final cursor")
					}
				}
			})
		}
	})
	// Compare captures in reader order regardless of goroutine scheduling.
	for reader, cursors := range tokens {
		if len(cursors) == 0 {
			t.Fatalf("reader %d did not resume", reader)
		}
		if os.Getenv("HATRIE_FTS259_CAPTURE") == "1" {
			for page, cursor := range cursors {
				t.Logf("FTS259 wire reader %d %d %s", reader, page, cursor)
			}
		}
	}
}

type fts259Resolver struct {
	partitionedKeysetResolver
	cancel context.CancelFunc
}

func (r *fts259Resolver) ResolveSQLOrderedSourcePartitions(name, key, field string, desc, first, last bool) ([]hatSql.SQLSourcePartition, bool, error) {
	parts, ok, err := r.partitionedKeysetResolver.ResolveSQLOrderedSourcePartitions(name, key, field, desc, first, last)
	if r.cancel != nil {
		r.cancel()
	}
	return parts, ok, err
}

func TestFTS259Errors(t *testing.T) {
	const query = "SELECT e.id, e.score FROM CACHE('events') AS e ORDER BY e.score"
	for _, tc := range []struct {
		name, cursor, message string
		options               hatSql.SQLQueryOptions
	}{
		{"rows", "", "row limit", hatSql.SQLQueryOptions{MaxRows: 3}},
		{"bytes", "", "byte budget", hatSql.SQLQueryOptions{MaxResultBytes: 1}},
		{"cursor", "p:!", "invalid SQL partitioned keyset cursor", hatSql.SQLQueryOptions{}},
		{"cancel", "", "context canceled", hatSql.SQLQueryOptions{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &fts259Resolver{}
			r.partitions = benchmarkOrderedPartitions(2, 16)
			if tc.name == "cancel" {
				r.cancel = cancel
			}
			got, err := hatSql.ExecuteSQLQueryKeysetPage(ctx, query, r, nil, tc.options, 8, tc.cursor)
			if err == nil || !strings.Contains(err.Error(), tc.message) || len(got.Rows) != 0 || got.HasMore || got.NextCursor != "" {
				t.Fatalf("unexpected response %+v, error %v", got, err)
			}
			t.Logf("FTS259 wire error %s %T %q", tc.name, err, err.Error())
		})
	}
}

func TestFTS259Allocations(t *testing.T) {
	if os.Getenv("HATRIE_FTS259_ALLOC") != "1" {
		t.Skip("isolated allocation controls only")
	}
	fts259Pages(t, true, 0)
}

func TestFTS259Sites(t *testing.T) {
	if os.Getenv("HATRIE_FTS259_SITES") != "1" {
		t.Skip("isolated allocation profiles only")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiles on one P")
	}
	fts259Pages(t, false, diagnosticBatches)
}

const diagnosticBatches = 96

//go:noinline
func fts259Warm(t *testing.T) {
	resolver := &partitionedKeysetResolver{partitions: benchmarkOrderedPartitions(2, 2)}
	const query = "SELECT e.id, e.score FROM CACHE('events') AS e ORDER BY e.score"
	for i := range 16384 {
		if i%256 == 0 {
			runtime.GC()
		}
		got, err := hatSql.ExecuteSQLQueryKeysetPage(context.Background(), query, resolver, nil, hatSql.SQLQueryOptions{}, 1, "")
		if err != nil || len(got.Rows) != 1 || got.Rows[0]["id"] != "0-0" || !got.HasMore || got.NextCursor == "" {
			t.Fatalf("warmup %d: %+v %v", i, got, err)
		}
	}
}

func TestFTS259Steady(t *testing.T) {
	var samples int
	switch os.Getenv("HATRIE_FTS259_STEADY") {
	case "primary":
		samples = 6
	case "pair":
		samples = 3
	default:
		t.Skip("requires isolated primary or candidate")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiles on one P")
	}
	fts259Warm(t)
	required := []string{"lockSQLSnapshot:5676", "executeSQLPartitionedKeysetPage:162", "sqlKeysetQueryStreamable:174"}
	seen := make(map[string]bool)
	for path, cost := range fts259Sites(t, fts259Warm) {
		if !strings.Contains(path, "runtime.buildTypeAssertCache:") {
			continue
		}
		t.Logf("cache setup objects=%d bytes=%d site=%s", cost.objects, cost.bytes, path)
		for _, site := range required {
			if strings.Contains(path, "."+site+" ") && cost.objects > 0 && cost.bytes > 0 {
				seen[site] = true
			}
		}
	}
	if len(seen) != len(required) {
		t.Fatalf("incomplete CP4900 cache warmup: %v", seen)
	}
	fts259Pages(t, false, samples)
}

//go:noinline
func fts259Batch(run func() hatSql.SQLQueryResult, pages *[8]hatSql.SQLQueryResult) {
	for i := range pages {
		pages[i] = run()
	}
}

type fts259Cost struct{ objects, bytes int64 }

func fts259Sites(t testing.TB, batch any) map[string]fts259Cost {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete memory profile")
	}
	anchor := runtime.FuncForPC(reflect.ValueOf(batch).Pointer()).Name()
	sites := make(map[string]fts259Cost)
	for _, r := range records[:n] {
		frames := runtime.CallersFrames(r.Stack())
		var path []string
		for {
			f, more := frames.Next()
			path = append(path, fmt.Sprintf("%s:%d", f.Function, f.Line))
			if f.Function == anchor {
				key := strings.Join(path, " ")
				c := sites[key]
				sites[key] = fts259Cost{c.objects + r.AllocObjects, c.bytes + r.AllocBytes}
				break
			}
			if !more {
				break
			}
		}
	}
	return sites
}

func fts259Bytes(t testing.TB, name string, samples int, run func() hatSql.SQLQueryResult, want hatSql.SQLQueryResult) {
	prev := fts259Sites(t, fts259Batch)
	hist := make(map[fts259Cost]int)
	for sample := range samples {
		var before, after runtime.MemStats
		var pages [8]hatSql.SQLQueryResult
		runtime.GC()
		runtime.ReadMemStats(&before)
		run() // Warm pools outside the measured stack.
		fts259Batch(run, &pages)
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC {
			t.Fatalf("%s collection during batch", name)
		}
		for _, page := range pages {
			if page.HasMore != want.HasMore || page.NextCursor != want.NextCursor ||
				!reflect.DeepEqual(page.Columns, want.Columns) || !reflect.DeepEqual(page.Rows, want.Rows) {
				t.Fatalf("%s page mismatch", name)
			}
		}
		next := fts259Sites(t, fts259Batch)
		var total fts259Cost
		for path, cost := range next {
			old := prev[path]
			d := fts259Cost{cost.objects - old.objects, cost.bytes - old.bytes}
			if d.objects < 0 || d.bytes < 0 {
				t.Fatal("nonmonotonic profile")
			}
			if d.objects%8 != 0 {
				t.Logf("batch=%d objects=%d bytes=%d site=%s", sample+1, d.objects, d.bytes, path)
			}
			total.objects += d.objects
			total.bytes += d.bytes
		}
		for path := range prev {
			if _, ok := next[path]; !ok {
				t.Fatal("allocation site disappeared")
			}
		}
		if total.bytes <= 0 || total.objects <= 0 {
			t.Fatal("missing allocations")
		}
		hist[total]++
		if samples != diagnosticBatches && len(hist) != 1 {
			t.Fatalf("%s unstable batch %d: %+v", name, sample+1, hist)
		}
		prev = next
	}
	for cost, n := range hist {
		if samples != diagnosticBatches {
			t.Logf("FTS259 bytes %s %d", name, cost.bytes)
			continue
		}
		t.Logf("FTS259 sites %s batches=%d objects=%d bytes=%d", name, n, cost.objects, cost.bytes)
	}
}

func BenchmarkFTS259Pages(b *testing.B) {
	fts259Pages(b, false, 0)
}

func fts259Pages(t testing.TB, measure bool, samples int) {
	for _, count := range []int{1, 2, 16} {
		for _, tied := range []bool{false, true} {
			parts := benchmarkOrderedPartitions(count, 256)
			query := "SELECT e.id, e.score FROM CACHE('events') AS e"
			if tied {
				query += " WHERE e.kind = 'keep'"
				for p, part := range parts {
					for i, row := range part.Rows {
						row["score"] = int64(i)
						row["kind"] = "keep"
						if (i+p)%3 == 0 {
							row["kind"] = "skip"
						}
					}
				}
			}
			query += " ORDER BY e.score"
			resolver := &partitionedKeysetResolver{partitions: parts}
			offsets := make([]int, count)
			next, cursor := 0, ""
			for page := 1; page <= 2; page++ {
				name := fmt.Sprintf("parts%d/tied%t/page%d", count, tied, page)
				// Enumerate in score, partition order without a heap. Stop
				// at the last returned row, before the lookahead probe.
				var want []hatSql.Row
				for len(want) < 32 {
					i, p := next/count, next%count
					next++
					offsets[p] = i + 1
					score := i*count + p
					if tied {
						if (i+p)%3 == 0 {
							continue
						}
						score = i
					}
					want = append(want, hatSql.Row{"id": fmt.Sprintf("%d-%d", p, i), "score": int64(score)})
				}
				run := func() hatSql.SQLQueryResult {
					got, err := hatSql.ExecuteSQLQueryKeysetPage(context.Background(), query, resolver, nil, hatSql.SQLQueryOptions{}, 32, cursor)
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					return got
				}
				got := run()
				if !got.HasMore || !reflect.DeepEqual(got.Columns, []string{"id", "score"}) || !reflect.DeepEqual(got.Rows, want) {
					t.Fatalf("%s unexpected page: %+v", name, got)
				}
				fts259Cursor(t, got.NextCursor, 32*page, offsets)
				if bench, ok := t.(*testing.B); ok {
					bench.Run(name, func(b *testing.B) {
						var last hatSql.SQLQueryResult
						for b.Loop() {
							last = run()
						}
						if !reflect.DeepEqual(last, got) {
							b.Fatal("page changed during benchmark")
						}
					})
				} else if samples > 0 {
					if samples != diagnosticBatches || name == "parts1/tiedtrue/page2" {
						fts259Bytes(t, name, samples, run, got)
					}
				} else if !measure {
					t.Logf("FTS259 wire cursor %s %s", name, got.NextCursor)
				}
				if measure {
					var baseline float64
					for pair := range 3 {
						call := func() { run() }
						a, b := testing.AllocsPerRun(10, call), testing.AllocsPerRun(10, call)
						if a != b || pair > 0 && a != baseline {
							t.Fatalf("%s unstable pair %d: %v/%v previous %v", name, pair, a, b, baseline)
						}
						baseline = a
					}
					t.Logf("FTS259 allocations %s %.0f", name, baseline)
				}
				cursor = got.NextCursor
			}
		}
	}
}

func fts259Cursor(t testing.TB, token string, returned int, offsets []int) {
	t.Helper()
	text, ok := strings.CutPrefix(token, "p:")
	data, err := base64.RawURLEncoding.DecodeString(text)
	var c struct {
		Fingerprint string `json:"f"`
		Returned    int    `json:"r"`
		Parts       []struct {
			Name   string `json:"n"`
			Offset int    `json:"o"`
		} `json:"p"`
	}
	if !ok || err != nil || json.Unmarshal(data, &c) != nil || c.Fingerprint == "" || c.Returned != returned || len(c.Parts) != len(offsets) {
		t.Fatalf("unexpected cursor for %d returned rows: %s", returned, data)
	}
	for p, part := range c.Parts {
		if part.Name != fmt.Sprintf("partition-%d", p) || part.Offset != offsets[p] {
			t.Fatalf("partition %d: got %+v, want offset %d", p, part, offsets[p])
		}
	}
}
