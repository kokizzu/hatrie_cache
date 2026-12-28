package hatSql

import (
	"math/rand"
	"strings"
	"testing"
)

func TestFTS081Suggestions(t *testing.T) {
	for _, tc := range []struct {
		value string
		names []string
		want  string
	}{
		{"select", nil, ""},
		{"selct", []string{"SELECT", "SETTINGS"}, "SELECT"},
		{"FRMO", []string{"from", "JOIN"}, "from"},
		{"abc", []string{"xyz"}, ""},
		{"cat", []string{"bat", "cut"}, ""},
		{"cat", []string{"bat", "cut", "Cat"}, "Cat"},
		{"cat", []string{"Cat", "CAT"}, ""},
		{"", []string{"", "a"}, ""},
		{"a", []string{"", "b"}, ""},
		{"ſet", []string{"SET", "GET"}, "SET"},
		{"世界", []string{"ab"}, ""},
		{strings.Repeat("z", 4096), []string{"GROUP", "WHERE"}, ""},
	} {
		if got := nearestSQLName(tc.value, tc.names); got != tc.want {
			t.Fatalf("len=%d names=%q got %q want %q", len(tc.value), tc.names, got, tc.want)
		}
		if got := fts081Nearest(tc.value, tc.names); got != tc.want {
			t.Fatalf("bounded len=%d names=%q got %q want %q", len(tc.value), tc.names, got, tc.want)
		}
	}
}

// Keep the production distance routine as an independent full-matrix oracle.
// Only distances up to two can win. Equal distances still matter for ties.
func fts081Nearest(value string, names []string) string {
	if len(names) == 0 {
		return ""
	}
	value = strings.ToUpper(value)
	best, limit, tied := "", 3, false
	for _, name := range names {
		d := fts081Distance(value, strings.ToUpper(name), min(limit, 2))
		if d < limit {
			best, limit, tied = name, d, false
		} else if d == limit {
			tied = true
		}
	}
	if tied {
		return ""
	}
	return best
}

func fts081Distance(a, b string, limit int) int {
	if len(a)-len(b) > limit || len(b)-len(a) > limit {
		return 3
	}
	// k = j-i+3 stores five reachable diagonals and two sentinels.
	unreachable := [7]int{3, 3, 3, 3, 3, 3, 3}
	prev := unreachable
	for j := 0; j <= min(limit, len(b)); j++ {
		prev[j+3] = j
	}
	for i := 1; i <= len(a); i++ {
		row := unreachable
		lowest := 3
		for j := max(0, i-limit); j <= min(len(b), i+limit); j++ {
			k := j - i + 3
			if j == 0 {
				row[k] = i
			} else {
				sub := prev[k]
				if a[i-1] != b[j-1] {
					sub++
				}
				row[k] = min(sub, prev[k+1]+1, row[k-1]+1)
			}
			lowest = min(lowest, row[k])
		}
		if lowest > limit {
			return 3
		}
		prev = row
	}
	return prev[len(b)-len(a)+3]
}

func TestFTS081Long(t *testing.T) {
	for _, n := range []int{254, 255, 256, 257, 512} {
		prefix := strings.Repeat("a", n)
		a := prefix + "xy"
		for _, b := range []string{a, prefix, prefix + "yx", prefix + "xyz", prefix + "xyzab", "z" + prefix + "xz"} {
			want := sqlEditDistance(a, b)
			for limit := 0; limit <= 2; limit++ {
				got := fts081Distance(a, b, limit)
				if min(got, limit+1) != min(want, limit+1) {
					t.Fatalf("lengths %d/%d limit %d got %d want %d", len(a), len(b), limit, got, want)
				}
			}
		}
		if got := fts081Nearest(a, []string{prefix + "xz", prefix + "zy"}); got != "" {
			t.Fatalf("tied suggestions at %d returned %q", n, got)
		}
	}
}

func TestFTS081Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(81))
	word := func() string {
		const alphabet = "abAB\x00\xff"
		b := make([]byte, rng.Intn(12))
		for i := range b {
			b[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(b)
	}
	for range 10000 {
		value := word()
		names := []string{word(), word(), word(), word()}
		for limit := 0; limit <= 2; limit++ {
			a, b := strings.ToUpper(value), strings.ToUpper(names[0])
			got, want := fts081Distance(a, b, limit), sqlEditDistance(a, b)
			if min(got, limit+1) != min(want, limit+1) {
				t.Fatalf("distance(%q,%q,%d)=%d want %d", a, b, limit, got, want)
			}
		}
		if got, want := fts081Nearest(value, names), nearestSQLName(value, names); got != want {
			t.Fatalf("value=%q names=%q got %q want %q", value, names, got, want)
		}
	}
}

var fts081Names = []string{"SELECT", "FROM", "JOIN", "WHERE", "PREWHERE", "GROUP", "HAVING", "WINDOW", "QUALIFY", "ORDER", "LIMIT", "OFFSET", "SETTINGS"}

func TestFTS081Allocations(t *testing.T) {
	for _, value := range []string{"customer_display_name", "total", "FRMO", "GROUP", "GROU", "ſet"} {
		want := nearestSQLName(value, fts081Names)
		measure := func(fn func(string, []string) string) float64 {
			return testing.AllocsPerRun(100, func() {
				if got := fn(value, fts081Names); got != want {
					t.Fatalf("%q got %q want %q", value, got, want)
				}
			})
		}
		before, after := measure(nearestSQLName), measure(fts081Nearest)
		t.Logf("%q allocs/op primary=%g bounded=%g", value, before, after)
		if after > before {
			t.Errorf("allocation regression for %q", value)
		}
	}
}

func TestFTS081Aliases(t *testing.T) {
	for _, tc := range []struct {
		alias string
		valid bool
	}{
		{"customer_display_name", true},
		{"total", true},
		{"FRMO", false},
		{"GROU", false},
		{"AS GROU", true},
	} {
		source := "SELECT name " + tc.alias + " FROM CACHE('users')"
		_, err := ParseSQLQueryWithCache(source, nil, NewSQLPreparedQueryCache(1))
		if (err == nil) != tc.valid {
			t.Fatalf("%s valid=%t err=%v", source, tc.valid, err)
		}
	}
}
