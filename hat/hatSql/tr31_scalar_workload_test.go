package hatSql

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
)

func TestTR31AdaptiveKeyWorkloads(t *testing.T) {
	for _, tc := range []struct {
		name, probes string
	}{
		{"integer", "i"}, {"string", "k"}, {"retry", "ki"},
		{"reversed", "k"}, {"adaptive", "i"}, {"single", "i"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work := newTR31Workload(tc.name)
			for repeat := 0; repeat < 2; repeat++ {
				work.trace = make([]byte, 0, 2)
				result, err := work.execute()
				if err != nil || !reflect.DeepEqual(result.Rows, []Row{{"id": int64(7)}}) ||
					string(work.trace) != tc.probes {
					t.Fatalf("rows=%v error=%v probes=%q, want id 7 and %q", result.Rows, err, work.trace, tc.probes)
				}
			}
		})
	}
}

var tr31Cells = []string{"integer", "string", "retry", "reversed", "adaptive", "single"}

type tr31Workload struct {
	sql     string
	options SQLQueryOptions
	byID    map[int64][]Row
	byKind  map[string][]Row
	retry   bool
	trace   []byte
}

func newTR31Workload(name string) *tr31Workload {
	w := &tr31Workload{byID: make(map[int64][]Row), byKind: make(map[string][]Row)}
	predicate := "o.kind = 'open' AND o.id = 7"
	switch name {
	case "integer":
	case "adaptive":
		w.options.AdaptivePlanner = NewAdaptivePlanner(AdaptivePlannerOptions{MinSamples: 3, UnderestimateFactor: 4})
	case "string":
		predicate = "o.id = 7 AND o.kind = 'open'"
	case "reversed":
		predicate = "7 = o.id AND 'open' = o.kind"
	case "retry":
		w.retry = true
	case "single":
		predicate = "o.id = 7"
	default:
		panic("unknown TR-31 workload")
	}
	w.sql = "FROM CACHE('orders') AS o WHERE " + predicate + " SELECT o.id"
	for i := 0; i < 256; i++ {
		id, kind := int64(i), "open"
		if name == "string" || name == "reversed" || name == "retry" {
			id = 7
			if i != 7 {
				kind = "closed"
			}
		}
		row := Row{"id": id, "kind": kind}
		w.byID[id] = append(w.byID[id], row)
		w.byKind[kind] = append(w.byKind[kind], row)
	}
	return w
}

func (w *tr31Workload) execute() (SQLQueryResult, error) {
	return ExecuteSQLQueryParameters(context.Background(), w.sql, w, nil, w.options)
}

func (*tr31Workload) ResolveSQLSource(_, _ string) ([]Row, error) {
	return nil, errors.New("unexpected TR-31 scan")
}

func (w *tr31Workload) posting(field string, value interface{}) []Row {
	switch field {
	case "kind":
		return w.byKind[value.(string)]
	case "id":
		return w.byID[value.(int64)]
	default:
		panic("unexpected TR-31 field")
	}
}

func (w *tr31Workload) SQLJSONIndexValueEstimate(_, field string, value interface{}) (int, bool, bool, error) {
	return len(w.posting(field, value)), true, true, nil
}

func (w *tr31Workload) ResolveSQLIndexedSource(_, _, field string, value interface{}) ([]Row, bool, error) {
	if w.trace != nil {
		w.trace = append(w.trace, field[0])
	}
	if w.retry && field == "kind" {
		return nil, false, nil
	}
	return w.posting(field, value), true, nil
}

func (w *tr31Workload) check(tb testing.TB) {
	result, err := w.execute()
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["id"] != int64(7) {
		tb.Fatalf("unexpected result %v, %v", result.Rows, err)
	}
}

func TestTR31AdaptiveKeyAllocationControl(t *testing.T) {
	if os.Getenv("HATRIE_TR31_ALLOC_CONTROL") != "1" {
		t.Skip("allocation calibration only")
	}
	for _, name := range tr31Cells {
		a, b := newTR31Workload(name), newTR31Workload(name)
		for pair := 1; pair <= 3; pair++ {
			if pair > 1 {
				a, b = b, a
			}
			left := testing.AllocsPerRun(100, func() { a.check(t) })
			right := testing.AllocsPerRun(100, func() { b.check(t) })
			t.Logf("%s pair=%d allocations=%.0f/%.0f", name, pair, left, right)
			if left != right {
				t.Errorf("%s allocation control mismatch", name)
			}
		}
	}
}

func BenchmarkTR31ScalarKey(b *testing.B) {
	for _, name := range tr31Cells {
		b.Run(name, func(b *testing.B) {
			work := newTR31Workload(name)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				work.check(b)
			}
		})
	}
}
