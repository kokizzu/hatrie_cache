package hatSql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// A bound value can observe %#v formatting before an index probe.
type tr31Literal struct{ events *[]string }

func (v tr31Literal) GoString() string {
	*v.events = append(*v.events, "format")
	return "custom"
}

type tr31Resolver struct {
	events []string
	fail   error
}

func (r *tr31Resolver) ResolveSQLSource(name, key string) ([]Row, error) {
	r.events = append(r.events, "scan")
	return nil, errors.New("fallback scan failed")
}

func (r *tr31Resolver) SQLJSONIndexValueEstimate(key, field string, value interface{}) (int, bool, bool, error) {
	r.events = append(r.events, "estimate:"+field)
	return 1, true, true, nil
}

func (r *tr31Resolver) ResolveSQLIndexedSource(name, key, field string, value interface{}) ([]Row, bool, error) {
	r.events = append(r.events, "probe:"+field)
	if field == "kind" {
		return nil, false, r.fail
	}
	return []Row{{"id": int64(7)}}, true, nil
}

func TestTR31AdaptiveKeyProbeOrder(t *testing.T) {
	for _, name := range []string{"scalar", "custom", "reversed", "no-metrics", "error"} {
		t.Run(name, func(t *testing.T) {
			r := &tr31Resolver{}
			metrics := &sqlExecutionMetrics{}
			if name == "no-metrics" {
				metrics = nil
			}
			if name == "error" {
				r.fail = errors.New("probe failed")
			}
			eq := func(field string, value interface{}) *sqlExpr {
				return &sqlExpr{kind: "binary", op: "=",
					left:  &sqlExpr{kind: "field", qualifier: "o", name: field},
					right: &sqlExpr{kind: "literal", value: value}}
			}
			first := eq("kind", tr31Literal{&r.events})
			expression := "o.kind = custom"
			want := []string{"estimate:kind", "estimate:id", "format", "probe:kind", "format", "probe:id"}
			if name == "scalar" {
				first.right.value = "open"
				expression = `o.kind = "open"`
				want = []string{"estimate:kind", "estimate:id", "probe:kind", "probe:id"}
			}
			if name == "reversed" {
				first.left, first.right = first.right, first.left
				expression = "custom = o.kind"
			}
			source := sqlSource{kind: "CACHE", key: "orders", alias: "o"}
			where := sqlExpr{kind: "binary", op: "AND", left: first, right: eq("id", int64(7))}
			rows, ok, err := resolveSQLMostSelectiveIndexedConjunct(source, where, r, metrics)
			if r.fail != nil {
				if err != r.fail || ok || rows != nil || !reflect.DeepEqual(r.events, want[:4]) {
					t.Fatalf("unexpected error path: %v %v %v %v", rows, ok, err, r.events)
				}
				return
			}
			if err != nil || !ok || !reflect.DeepEqual(rows, []Row{{"id": int64(7)}}) || !reflect.DeepEqual(r.events, want) {
				t.Fatalf("unexpected probe path: %v %v %v %v", rows, ok, err, r.events)
			}
			if metrics == nil {
				return
			}
			if len(metrics.steps) != 1 || metrics.steps[0].Node != "INDEX CANDIDATES" {
				t.Fatalf("steps = %#v", metrics.steps)
			}
			alts := metrics.steps[0].Alternatives
			if len(alts) != 2 || alts[0].Expression != expression || alts[0].RejectedReason != "index unavailable" ||
				alts[1].Expression != "o.id = 7" || !alts[1].Selected {
				t.Fatalf("alternatives = %#v", alts)
			}
		})
	}
}

func TestTR31AdaptiveKeyParameterError(t *testing.T) {
	r := &tr31Resolver{fail: errors.New("probe failed")}
	_, err := ExecuteSQLQueryParameters(context.Background(),
		"FROM CACHE('orders') AS o WHERE o.kind = $1 AND o.id = 7 SELECT o.id",
		r, []interface{}{tr31Literal{&r.events}}, SQLQueryOptions{})
	// An unavailable probe leaves indexed=false. The public query then
	// resolves the source and reports the scan error, unlike the helper.
	want := []string{"estimate:kind", "estimate:id", "format", "probe:kind", "scan"}
	if err == nil || err.Error() != "fallback scan failed" || !reflect.DeepEqual(r.events, want) {
		t.Fatalf("error = %v, events = %v", err, r.events)
	}
}
