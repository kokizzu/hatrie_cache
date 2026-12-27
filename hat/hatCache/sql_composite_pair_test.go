package hatCache

import (
	"math"
	"os"
	"runtime"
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

func TestSQLCompositePairRefresh(t *testing.T) {
	for _, width := range []int{2, 3, 16} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			fields := make([]string, width)
			values := make([]any, width)
			row := SQLRow{"id": 1}
			last := SQLRow{"id": 4}
			for i := range fields {
				fields[i] = "key" + strconv.Itoa(i)
				values[i] = "v" + strconv.Itoa(i)
				row[fields[i]], last[fields[i]] = values[i], values[i]
			}
			index := sqlJSONCompositeIndex{fields: fields}
			key, ok := sqlJSONCompositeIndexValueKey(values)
			if !ok {
				t.Fatal("invalid fixture")
			}
			rows := []SQLRow{row, nil, {fields[0]: values[0]}, last}
			for generation, batch := range [][]SQLRow{rows, nil, rows} {
				source := sqlJSONSource{tracked: true, generation: uint64(generation + 1)}
				if err := refreshSQLJSONCompositeIndexSourceRows(&index, source, batch); err != nil {
					t.Fatal(err)
				}
				if err := refreshSQLJSONCompositeIndexSourceRows(&index, source, nil); err != nil {
					t.Fatal(err)
				}
				if batch == nil {
					if index.rows == nil || len(index.rows) != 0 {
						t.Fatal("empty refresh retained old postings")
					}
					continue
				}
				got := index.rows[key]
				if len(index.rows) != 1 || len(got) != 2 || got[0]["id"] != 1 || got[1]["id"] != 4 {
					t.Fatal("missing fields must not reuse previous values or change posting order")
				}
			}
		})
	}
}

type compositeFieldMutation struct{ row SQLRow }

func (p compositeFieldMutation) MarshalJSON() ([]byte, error) {
	p.row["second"] = "changed"
	return []byte("42"), nil
}

func TestSQLCompositePairSnapshot(t *testing.T) {
	first := SQLRow{"second": "original", "third": true}
	first["first"] = compositeFieldMutation{first}
	calls := 0
	rows := []SQLRow{
		first,
		{"first": 42, "second": nil, "third": compositePairProbe{&calls}},
		{"first": 42, "second": "last", "third": false},
	}
	index := sqlJSONCompositeIndex{fields: []string{"first", "second", "third"}}
	if err := refreshSQLJSONCompositeIndexRows(&index, "snapshot", rows); err != nil {
		t.Fatal(err)
	}
	if first["second"] != "changed" || calls != 0 {
		t.Fatal("unexpected marshaler order or short circuit")
	}
	if len(index.rows) != 2 || len(index.rows["42\x00s:original\x00b:1"]) != 1 ||
		len(index.rows["42\x00s:last\x00b:0"]) != 1 {
		t.Fatal("all fields must be read before encoding and replaced for each row")
	}
}

func TestSQLCompositeScratchMemory(t *testing.T) {
	shape := os.Getenv("SQL_POSTING_MEMORY")
	if shape == "" {
		t.Skip("requires allocation profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("need full profiling and a single P")
	}
	fields, rows := compositeScratchFixture(t, shape)
	index := sqlJSONCompositeIndex{fields: fields}
	if err := refreshSQLJSONCompositeIndexRows(&index, "fixture", rows); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, posting := range index.rows {
		count += len(posting)
	}
	want := len(rows)
	switch shape {
	case "invalid":
		want = 0
	case "mixed":
		want = 8000
	}
	if count != want {
		t.Fatal("unexpected posting count", count)
	}
	allocated, held := postingRefreshBytes(t, refreshSQLJSONCompositeIndexSourceRows)
	runtime.KeepAlive(index)
	index = sqlJSONCompositeIndex{}
	total, released := postingRefreshBytes(t, refreshSQLJSONCompositeIndexSourceRows)
	if total != allocated || held <= 0 || held > allocated || released != 0 {
		t.Fatalf("invalid profile %d %d %d %d", allocated, held, total, released)
	}
	t.Logf("posting-memory %s %d %d %d", shape, allocated, held, released)
}

func compositeScratchFixture(t testing.TB, shape string) ([]string, []SQLRow) {
	if shape == "mixed" {
		rows := make([]SQLRow, 10000)
		for i := range rows {
			row := SQLRow{"tenant": float64(i % 3), "active": i%2 == 0}
			if i%5 != 4 {
				row["region"] = [...]string{"e\x00u", "us"}[i%2]
			}
			rows[i] = row
		}
		return []string{"tenant", "region", "active"}, rows
	}
	width := map[string]int{"pair": 2, "triple": 3, "wide": 16, "invalid": 16, "empty": 16, "reuse": 16}[shape]
	if width == 0 {
		t.Fatal(shape)
	}
	fields := make([]string, width)
	for i := range fields {
		fields[i] = strconv.Itoa(i)
	}
	var rows []SQLRow
	if shape != "empty" {
		rows = make([]SQLRow, 10000)
	}
	for i := range rows {
		row := make(SQLRow, width)
		for _, field := range fields {
			row[field] = i%10 == 0
		}
		if shape == "invalid" {
			delete(row, fields[width-1])
		}
		rows[i] = row
	}
	return fields, rows
}
