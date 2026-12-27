package hatCache

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

func TestSQLSecondaryBitmapProbeOrderCandidateParity(t *testing.T) {
	cases := []struct {
		name     string
		postings []hatDataStructure.RoaringBitmap
	}{
		{name: "no postings"},
		{name: "two empty", postings: row50TestPostings([]int{0, 0}, nil)},
		{name: "two disjoint", postings: row50TestPostings([]int{8, 9}, nil)},
		{name: "three adverse probe order", postings: row50TestPostings([]int{5, 80, 20}, []uint32{1, 65536, 131072})},
		{name: "four equal cardinalities", postings: row50TestPostings([]int{128, 128, 128, 128}, []uint32{7, 65543, 131079})},
		{name: "matches across high-word containers", postings: row50TestPostings([]int{16, 19, 23}, []uint32{0, 65535, 65536, 131071, 131072, 0x70000001})},
		{name: "array and bitmap promotion boundary", postings: row50PromotionBoundaryPostings()},
		{name: "sixteen postings", postings: row50SizedPostings(16)},
		{name: "seventeen-posting fallback", postings: row50SizedPostings(17)},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			for orderIndex, postings := range row50TestPostingOrders(test.postings) {
				before := append([]hatDataStructure.RoaringBitmap(nil), postings...)
				want := row50ExpectedIntersection(postings)
				got := sqlSecondaryBitmapOrdinalsProbeOrderCandidateTestOnly(postings)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("order %d candidate = %v, want exact sorted intersection %v", orderIndex, got, want)
				}
				baseline := sqlSecondaryBitmapOrdinals("AND", postings)
				if !reflect.DeepEqual(got, baseline) {
					t.Fatalf("order %d candidate = %v, current helper = %v", orderIndex, got, baseline)
				}
				if !reflect.DeepEqual(postings, before) {
					t.Fatalf("order %d candidate mutated caller posting slice", orderIndex)
				}
			}
		})
	}
}

func TestSQLBitmapSecondaryIndexThreeAndFourPredicateIntersections(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("jobs", `[
  {"id":1,"a":"x","b":"x","c":"x","d":"x"},
  {"id":2,"a":"x","b":"x","c":"y","d":"x"},
  {"id":3,"a":"x","b":"y","c":"x","d":"x"},
  {"id":4,"a":"y","b":"x","c":"x","d":"x"},
  {"id":5,"a":"x","b":"x","c":"x","d":"y"},
  {"id":6,"a":"x","b":"x","c":"x","d":"x"}
]`)
	for _, field := range []string{"a", "b", "c", "d"} {
		if err := trie.CreateSQLJSONBitmapIndex("jobs", field); err != nil {
			t.Fatalf("CreateSQLJSONBitmapIndex(%q) error = %v", field, err)
		}
	}

	threePredicate := "FROM CACHE('jobs') AS job WHERE job.a = 'x' AND job.b = 'x' AND job.c = 'x' SELECT job.id ORDER BY job.id"
	result, err := ExecuteSQLQuery(threePredicate, trie)
	if err != nil {
		t.Fatalf("three-predicate intersection error = %v", err)
	}
	if len(result.Rows) != 3 || result.Rows[0]["id"] != float64(1) || result.Rows[1]["id"] != float64(5) || result.Rows[2]["id"] != float64(6) {
		t.Fatalf("three-predicate rows = %#v, want ids 1, 5, and 6", result.Rows)
	}
	assertSQLSecondaryIndexPlan(t, "INDEX INTERSECTION", threePredicate, trie)

	fourPredicate := "FROM CACHE('jobs') AS job WHERE job.a = 'x' AND job.b = 'x' AND job.c = 'x' AND job.d = 'x' SELECT job.id ORDER BY job.id"
	result, err = ExecuteSQLQuery(fourPredicate, trie)
	if err != nil {
		t.Fatalf("four-predicate intersection error = %v", err)
	}
	if len(result.Rows) != 2 || result.Rows[0]["id"] != float64(1) || result.Rows[1]["id"] != float64(6) {
		t.Fatalf("four-predicate rows = %#v, want ids 1 and 6", result.Rows)
	}
	assertSQLSecondaryIndexPlan(t, "INDEX INTERSECTION", fourPredicate, trie)
}

func sqlSecondaryBitmapOrdinalsProbeOrderCandidateTestOnly(postings []hatDataStructure.RoaringBitmap) []uint32 {
	if len(postings) < 3 || len(postings) > 16 {
		return sqlSecondaryBitmapOrdinals("AND", postings)
	}

	base := 0
	for index := 1; index < len(postings); index++ {
		if postings[index].Count() < postings[base].Count() {
			base = index
		}
	}

	var probes [15]hatDataStructure.RoaringBitmap
	probeCount := 0
	for index, posting := range postings {
		if index != base {
			probes[probeCount] = posting
			probeCount++
		}
	}
	for index := 1; index < probeCount; index++ {
		posting := probes[index]
		insert := index
		for insert > 0 && probes[insert-1].Count() > posting.Count() {
			probes[insert] = probes[insert-1]
			insert--
		}
		probes[insert] = posting
	}

	candidates := postings[base].Values()
	matched := candidates[:0]
	for _, ordinal := range candidates {
		present := true
		for index := 0; index < probeCount; index++ {
			if !probes[index].Contains(ordinal) {
				present = false
				break
			}
		}
		if present {
			matched = append(matched, ordinal)
		}
	}
	return matched
}

// Count membership checks for a specified probe order, independently of
// the two helpers. The base is always first and remaining sizes descend.
func row50ProbeWork(postings []hatDataStructure.RoaringBitmap, reverse bool) int {
	work := 0
	for _, ordinal := range postings[0].Values() {
		for i := 1; i < len(postings); i++ {
			probe := i
			if reverse {
				probe = len(postings) - i
			}
			work++
			if !postings[probe].Contains(ordinal) {
				break
			}
		}
	}
	return work
}

func TestSQLSecondaryBitmapProbeOrderSensitivity(t *testing.T) {
	for _, width := range []int{3, 4, 8, 16} {
		counts := make([]int, width)
		for i := range counts {
			counts[i] = 256 * (width - i + 1)
		}
		counts[0] = 256
		for _, reject := range []int{1, width - 1} {
			t.Run(fmt.Sprintf("width%d/reject%d", width, reject), func(t *testing.T) {
				shared := []uint32{1, 65536, 131072}
				postings := row50TestPostings(counts[:1], shared)
				base := postings[0].Values()
				for i := 1; i < width; i++ {
					rows := base
					if i == reject {
						rows = shared
					}
					var p hatDataStructure.RoaringBitmap
					for _, row := range rows {
						p.Add(row)
					}
					for j := len(rows); j < counts[i]; j++ {
						p.Add(uint32(100+i)<<16 | uint32(j))
					}
					postings = append(postings, p)
				}
				for i, p := range postings {
					if p.Count() != uint64(counts[i]) {
						t.Fatalf("posting %d count %d, want %d", i, p.Count(), counts[i])
					}
				}
				want := []uint32{1, 65536, 131072}
				if !reflect.DeepEqual(sqlSecondaryBitmapOrdinals("AND", postings), want) ||
					!reflect.DeepEqual(sqlSecondaryBitmapOrdinalsProbeOrderCandidateTestOnly(postings), want) {
					t.Fatal("unexpected intersection")
				}
				current, ordered := row50ProbeWork(postings, false), row50ProbeWork(postings, true)
				first, last := 253+3*(width-1), 256*(width-1)
				if reject != 1 {
					first, last = last, first
				}
				if current != first || ordered != last {
					t.Fatalf("modeled probes %d/%d, want %d/%d", current, ordered, first, last)
				}
				t.Logf("modeled probes %d/%d", current, ordered)
			})
		}
	}
}

// Each digit names a rejecting posting. Zero means all match.
var row50SwitchCases = []struct{ name, pattern string }{
	{"alternate", "31313131"},
	{"phase", "33331111"},
	{"resume", "33033303"},
	{"all", "00000000"},
}

func TestSQLSecondaryBitmapProbeSwitch(t *testing.T) {
	for _, tc := range row50SwitchCases {
		t.Run(tc.name, func(t *testing.T) {
			postings := make([]hatDataStructure.RoaringBitmap, 4)
			want := []uint32{}
			for i, digit := range tc.pattern {
				row := uint32(i) * 65537
				reject := int(digit - '0')
				if reject == 0 {
					want = append(want, row)
				}
				postings[0].Add(row)
				for j := 1; j < len(postings); j++ {
					if j != reject {
						postings[j].Add(row)
					}
				}
			}
			for j := 1; j < len(postings); j++ {
				for i := range 10 {
					postings[j].Add(uint32(100+j)<<16 | uint32(i))
				}
			}
			for offset := range postings {
				order := append([]hatDataStructure.RoaringBitmap(nil), postings[offset:]...)
				order = append(order, postings[:offset]...)
				got := sqlSecondaryBitmapOrdinals("AND", order)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("rotation %d got %v, want %v", offset, got, want)
				}
			}
		})
	}
}

func row50CoverageIndex(t *testing.T) *HatTrie {
	trie := newTestTrie(t)
	var data strings.Builder
	data.WriteByte('[')
	for i := range 256 {
		if i > 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `{"id":%d,"a":true,"b":true,"c":%t,"d":%t}`, i, i%2 == 0, i%4 == 0)
	}
	data.WriteByte(']')
	trie.UpsertString("coverage", data.String())
	for _, field := range []string{"a", "b", "c", "d", "e"} {
		if err := trie.CreateSQLJSONBitmapIndex("coverage", field); err != nil {
			t.Fatal(err)
		}
	}
	return trie
}

var row50CoverageCases = []struct {
	name, op, fields string
	step             int
}{
	{"full", "AND", "a b", 1},
	{"early", "AND", "a b c", 2},
	{"late", "AND", "c a b", 2},
	{"mixed", "AND", "a c b d", 4},
	{"partial", "AND", "c d", 4},
	{"repeat", "AND", "a a c c", 2},
	{"empty", "AND", "a e", 0},
	{"union", "OR", "a c", 1},
}

func TestSQLSecondaryBitmapUniversal(t *testing.T) {
	trie := row50CoverageIndex(t)
	for _, tc := range row50CoverageCases {
		t.Run(tc.name, func(t *testing.T) {
			fields := strings.Fields(tc.fields)
			values := make([]interface{}, len(fields))
			for i := range values {
				values[i] = true
			}
			resolve := func() []SQLRow {
				rows, ok, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", tc.op, fields, values)
				if !ok || err != nil {
					t.Fatalf("resolution failed: %v, %v", ok, err)
				}
				return rows
			}
			rows := resolve()
			if tc.step == 0 {
				if len(rows) != 0 {
					t.Fatal("missing value returned rows")
				}
			} else {
				if len(rows) != 256/tc.step {
					t.Fatalf("got %d rows", len(rows))
				}
				for i, row := range rows {
					if row["id"] != float64(i*tc.step) {
						t.Fatalf("unexpected row %d: %v", i, row)
					}
				}
				rows[0]["id"] = -1
				if resolve()[0]["id"] != float64(0) {
					t.Fatal("caller mutated indexed rows")
				}
			}
			t.Logf("coverage %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, func() { resolve() }))
		})
	}
	fields, values := []string{"a", "missing"}, []interface{}{true, true}
	if _, ok, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", "AND", fields, values); ok || err != nil {
		t.Fatalf("missing index lost fallback: %v, %v", ok, err)
	}
	fields[1] = "b"
	for _, raw := range []string{`[{"a":true,"b":true},{"a":null,"b":true},{"b":true}]`, `[]`} {
		trie.UpsertString("coverage", raw)
		rows, ok, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", "AND", fields, values)
		if !ok || err != nil || (raw == "[]" && len(rows) != 0) || (raw != "[]" && (len(rows) != 1 || rows[0]["a"] != true)) {
			t.Fatalf("refresh got %v, %v, %v", rows, ok, err)
		}
	}
}

type row51Case struct {
	name, fields string
	step         int
}

var row51UnionCases = []row51Case{
	{"first", "a c d", 1},
	{"last", "d c b", 1},
	{"repeat", "a a", 1},
	{"sparse", "c d", 2},
	{"missing", "e d", 4},
	{"none", "e e", 0},
}

func checkRow51Cases(t *testing.T, trie *HatTrie, label string, cases []row51Case) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fields := strings.Fields(tc.fields)
			values := make([]interface{}, len(fields))
			for i := range values {
				values[i] = true
			}
			resolve := func() []SQLRow {
				rows, ok, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", "OR", fields, values)
				if !ok || err != nil || rows == nil {
					t.Fatalf("resolution: %v %v %v", rows, ok, err)
				}
				return rows
			}
			want := 0
			if tc.step > 0 {
				want = 256 / tc.step
			}
			for range 2 {
				rows := resolve()
				if len(rows) != want || cap(rows) != want {
					t.Fatalf("len/cap %d/%d, want %d", len(rows), cap(rows), want)
				}
				for i, row := range rows {
					if row["id"] != float64(i*tc.step) {
						t.Fatalf("unexpected row %d: %v", i, row)
					}
					row["id"] = -1
				}
			}
			t.Logf("%s %s allocs=%.0f", label, tc.name, testing.AllocsPerRun(5, func() { resolve() }))
		})
	}
}

func TestSQLSecondaryBitmapUnionCoverage(t *testing.T) {
	trie := row50CoverageIndex(t)
	checkRow51Cases(t, trie, "union", row51UnionCases)
	fields, values := []string{"a", "missing"}, []interface{}{true, true}
	resolve := func() ([]SQLRow, bool, error) {
		return trie.ResolveSQLSecondaryIndexedSource("CACHE", "coverage", "OR", fields, values)
	}
	if rows, ok, err := resolve(); ok || err != nil || rows != nil {
		t.Fatal("full first posting masked missing index")
	}
	fields[1], values[1] = "b", nil
	if rows, ok, err := resolve(); !ok || err != nil || rows == nil || len(rows) != 0 {
		t.Fatal("full first posting masked invalid value")
	}
	values[1] = true
	trie.UpsertString("coverage", `[{"a":true},{"a":null},{"b":true},{}]`)
	if rows, ok, err := resolve(); !ok || err != nil || len(rows) != 2 || rows[0]["a"] != true || rows[1]["b"] != true {
		t.Fatalf("stale coverage after refresh: %v %v %v", rows, ok, err)
	}
	for _, raw := range []string{"[]", "null"} {
		trie.UpsertString("coverage", raw)
		if rows, ok, err := resolve(); !ok || err != nil || rows == nil || len(rows) != 0 {
			t.Fatalf("empty source %s: %v %v %v", raw, rows, ok, err)
		}
	}
}

var row51SingleCases = []row51Case{
	{"left", "d e", 4},
	{"middle", "e c e", 2},
	{"right", "e e a", 1},
	{"lateSecond", "d e c", 2},
	{"equal", "c c", 2},
	{"empty", "e e", 0},
}

func TestSQLSecondarySinglePosting(t *testing.T) {
	checkRow51Cases(t, row50CoverageIndex(t), "single", row51SingleCases)
}

func row50TestPostings(cardinalities []int, shared []uint32) []hatDataStructure.RoaringBitmap {
	postings := make([]hatDataStructure.RoaringBitmap, len(cardinalities))
	for postingIndex, cardinality := range cardinalities {
		for _, ordinal := range shared {
			postings[postingIndex].Add(ordinal)
		}
		localOrdinal := uint32(0)
		for postings[postingIndex].Count() < uint64(cardinality) {
			ordinal := uint32(100+postingIndex)<<16 | localOrdinal
			postings[postingIndex].Add(ordinal)
			localOrdinal++
		}
	}
	return postings
}

func row50PromotionBoundaryPostings() []hatDataStructure.RoaringBitmap {
	postings := make([]hatDataStructure.RoaringBitmap, 3)
	for ordinal := uint32(0); ordinal < 4097; ordinal++ {
		postings[0].Add(ordinal)
	}
	for ordinal := uint32(0); ordinal < 4096; ordinal++ {
		postings[1].Add(ordinal)
	}
	for ordinal := uint32(0); ordinal < 4096; ordinal += 2 {
		postings[2].Add(ordinal)
	}
	return postings
}

func row50SizedPostings(count int) []hatDataStructure.RoaringBitmap {
	cardinalities := make([]int, count)
	for index := range cardinalities {
		cardinalities[index] = 64 + index
	}
	return row50TestPostings(cardinalities, []uint32{7, 65543, 131079})
}

func row50TestPostingOrders(postings []hatDataStructure.RoaringBitmap) [][]hatDataStructure.RoaringBitmap {
	if len(postings) <= 4 {
		orders := make([][]hatDataStructure.RoaringBitmap, 0)
		current := append([]hatDataStructure.RoaringBitmap(nil), postings...)
		var permute func(int)
		permute = func(index int) {
			if index == len(current) {
				orders = append(orders, append([]hatDataStructure.RoaringBitmap(nil), current...))
				return
			}
			for candidate := index; candidate < len(current); candidate++ {
				current[index], current[candidate] = current[candidate], current[index]
				permute(index + 1)
				current[index], current[candidate] = current[candidate], current[index]
			}
		}
		permute(0)
		return orders
	}

	orders := make([][]hatDataStructure.RoaringBitmap, 0, len(postings)+1)
	orders = append(orders, append([]hatDataStructure.RoaringBitmap(nil), postings...))
	reversed := append([]hatDataStructure.RoaringBitmap(nil), postings...)
	for left, right := 0, len(reversed)-1; left < right; left, right = left+1, right-1 {
		reversed[left], reversed[right] = reversed[right], reversed[left]
	}
	orders = append(orders, reversed)
	for shift := 1; shift < len(postings); shift++ {
		rotated := make([]hatDataStructure.RoaringBitmap, len(postings))
		copy(rotated, postings[shift:])
		copy(rotated[len(postings)-shift:], postings[:shift])
		orders = append(orders, rotated)
	}
	return orders
}

func row50ExpectedIntersection(postings []hatDataStructure.RoaringBitmap) []uint32 {
	if len(postings) == 0 {
		return []uint32{}
	}
	occurrences := make(map[uint32]int)
	for _, posting := range postings {
		for _, ordinal := range posting.Values() {
			occurrences[ordinal]++
		}
	}
	want := make([]uint32, 0)
	for ordinal, count := range occurrences {
		if count == len(postings) {
			want = append(want, ordinal)
		}
	}
	sort.Slice(want, func(left, right int) bool { return want[left] < want[right] })
	return want
}
