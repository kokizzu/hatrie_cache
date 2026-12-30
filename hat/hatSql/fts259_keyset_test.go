package hatSql_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestFTS259Pages(t *testing.T) {
	fts259Pages(t, false)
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
	fts259Pages(t, true)
}

func fts259Pages(t *testing.T, measure bool) {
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
				if !measure {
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

func fts259Cursor(t *testing.T, token string, returned int, offsets []int) {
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
