package hatCache

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

type compositePairProbe struct{ calls *int }

func (p compositePairProbe) MarshalJSON() ([]byte, error) {
	*p.calls++
	return []byte(strconv.Itoa(*p.calls)), nil
}

func TestSQLCompositePair(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []any
	}{
		{"empty", nil},
		{"one", []any{"a"}},
		{"three", []any{"a", 3, false}},
		{"binary", []any{"x\x00s:y", "\xff世界"}},
		{"numbers", []any{uint64(math.MaxUint64), 1e-9}},
		{"invalid", []any{false, math.NaN()}},
		{"nested", []any{[]int{1, 2}, map[string]int{"k": 3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var parts []string
			for _, v := range tc.values {
				part, ok := sqlIndexValueKey(v)
				if !ok {
					break
				}
				parts = append(parts, part)
			}
			want, valid := "", len(parts) == len(tc.values)
			if valid {
				want = strings.Join(parts, "\x00")
			}
			if got, ok := sqlJSONCompositeIndexValueKey(tc.values); got != want || ok != valid {
				t.Fatalf("got %q/%v, want %q/%v", got, ok, want, valid)
			}
		})
	}
	t.Run("order", func(t *testing.T) {
		calls := 0
		p := compositePairProbe{&calls}
		if got, ok := sqlJSONCompositeIndexValueKey([]any{nil, p}); ok || got != "" || calls != 0 {
			t.Fatal("first invalid component must stop encoding")
		}
		if got, ok := sqlJSONCompositeIndexValueKey([]any{p, p}); !ok || got != "1\x002" || calls != 2 {
			t.Fatal("expected left-to-right encoding exactly once")
		}
	})
}
