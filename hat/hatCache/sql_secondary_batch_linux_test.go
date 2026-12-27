package hatCache

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func row50SwitchIndex(t *testing.T, pattern string) (*HatTrie, []int) {
	trie := newTestTrie(t)
	var data strings.Builder
	var want []int
	data.WriteByte('[')
	for i, digit := range pattern {
		if i != 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `{"id":%d,"a":true,"b":%t,"c":%t,"d":%t}`, i, digit != '1', digit != '2', digit != '3')
		if digit == '0' {
			want = append(want, i)
		}
	}
	// Keep a as the unique smallest posting, as in the direct helper cases.
	for _, field := range []string{"b", "c", "d"} {
		for range 10 {
			fmt.Fprintf(&data, `,{"%s":true}`, field)
		}
	}
	data.WriteByte(']')
	trie.UpsertString("coverage", data.String())
	for _, field := range []string{"a", "b", "c", "d"} {
		if err := trie.CreateSQLJSONBitmapIndex("coverage", field); err != nil {
			t.Fatal(err)
		}
	}
	return trie, want
}

func row50CPU(t *testing.T) int64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return usage.Utime.Nano() + usage.Stime.Nano()
}

func TestSQLSecondaryBatch(t *testing.T) {
	runSecondaryBatch(t, "ROW50", nil)
}

func TestSQLSecondaryUnionBatch(t *testing.T) {
	runSecondaryBatch(t, "ROW51", row51UnionCases)
}

func TestSQLSecondarySingleBatch(t *testing.T) {
	runSecondaryBatch(t, "SINGLE51", row51SingleCases)
}

func runSecondaryBatch(t *testing.T, marker string, orCases []row51Case) {
	mode := os.Getenv("HATRIE_SQL_SECONDARY_BATCH")
	if mode != "" && mode != "verify" && mode != "measure" {
		t.Fatal("unknown batch mode")
	}
	run := func(t *testing.T, trie *HatTrie, name, op, columns string, want []int) {
		fields := strings.Fields(columns)
		values := make([]interface{}, len(fields))
		for i := range values {
			values[i] = true
		}
		resolve := func() []SQLRow {
			rows, ok, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", op, fields, values)
			if err != nil || !ok || len(rows) != len(want) {
				t.Fatalf("unexpected result: %d rows, %v, %v", len(rows), ok, err)
			}
			return rows
		}
		check := func(rows []SQLRow) {
			for i, id := range want {
				if rows[i]["id"] != float64(id) {
					t.Fatalf("row %d: got %v, want %d", i, rows[i], id)
				}
			}
		}
		check(resolve())
		if mode == "" {
			return
		}
		if runtime.GOMAXPROCS(0) != 1 {
			t.Fatal("requires one P")
		}
		const calls = 512
		batch := func() []SQLRow {
			var rows []SQLRow
			for range calls {
				rows = resolve()
			}
			return rows
		}
		check(batch())
		if mode == "verify" {
			return
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		cpu := row50CPU(t)
		start := time.Now()
		rows := batch()
		wall := time.Since(start).Nanoseconds()
		cpu = row50CPU(t) - cpu
		runtime.ReadMemStats(&after)
		check(rows)
		fmt.Printf("%s %s %d %d %d %d %d\n", marker, name, calls, cpu, wall, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
	}
	coverage := func(name, op, fields string, step int) {
		t.Run(name, func(t *testing.T) {
			var want []int
			for i := 0; step > 0 && i < 256; i += step {
				want = append(want, i)
			}
			run(t, row50CoverageIndex(t), name, op, fields, want)
		})
	}
	for _, tc := range orCases {
		coverage(tc.name, "OR", tc.fields, tc.step)
	}
	for _, tc := range row50CoverageCases {
		if orCases == nil || tc.name == "full" || tc.name == "mixed" || tc.name == "partial" {
			coverage(tc.name, tc.op, tc.fields, tc.step)
		}
	}
	if orCases != nil {
		return
	}
	for _, tc := range row50SwitchCases {
		t.Run(tc.name, func(t *testing.T) {
			trie, want := row50SwitchIndex(t, tc.pattern)
			run(t, trie, tc.name, "AND", "a b c d", want)
		})
	}
}
