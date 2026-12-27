package hatSql

import (
	"strings"
	"testing"
	"unicode"
)

// A prefix may repeat, but a second distinct normalized term invalidates it.
func streamSQLPrefix(value, prefix string) bool {
	separator := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) }
	var first string
	for term := range strings.FieldsFuncSeq(strings.ToLower(prefix), separator) {
		if first == "" {
			first = term
		} else if term != first {
			return false
		}
	}
	if first == "" {
		return false
	}
	for term := range strings.FieldsFuncSeq(strings.ToLower(value), separator) {
		if strings.HasPrefix(term, first) {
			return true
		}
	}
	return false
}

func TestSQLPrefixStreamParity(t *testing.T) {
	parts := []string{"", "!", "K", "k", "猫", "²", "İ", "i", "\xff", "\u0301", "Ａ"}
	for _, a := range parts {
		for _, b := range parts {
			prefix := a + "-" + b
			for _, c := range parts {
				for _, d := range parts {
					value := c + "tail\xff" + d
					want := tt024CurrentTextContainsPrefix(value, prefix)
					if got := textContainsPrefix(value, prefix); got != want {
						t.Fatalf("primary(%q, %q) = %t want %t", value, prefix, got, want)
					}
					if got := streamSQLPrefix(value, prefix); got != want {
						t.Fatalf("stream(%q, %q) = %t want %t", value, prefix, got, want)
					}
				}
			}
		}
	}
}

func TestSQLPrefixStreamCases(t *testing.T) {
	long := strings.Repeat("word ", 256)
	for _, tc := range []struct {
		name, value, prefix string
		want                bool
	}{
		{"early", "marker " + long, "mar", true},
		{"late", long + "marker", "mar", true},
		{"miss", long, "ord", false},
		{"duplicate", "Kelp", "K k K", true},
		{"invalid", long, "w x", false},
		{"empty", long, "!!!", false},
		{"malformed", "\xff猫", "猫", true},
		{"short", "one", "one", true},
	} {
		if textContainsPrefix(tc.value, tc.prefix) != tc.want || streamSQLPrefix(tc.value, tc.prefix) != tc.want {
			t.Fatal(tc.name)
		}
		measure := func(match func(string, string) bool) float64 {
			return testing.AllocsPerRun(100, func() {
				if match(tc.value, tc.prefix) != tc.want {
					t.Fatal(tc.name)
				}
			})
		}
		before, after := measure(textContainsPrefix), measure(streamSQLPrefix)
		t.Logf("%s allocs/op %.0f -> %.0f", tc.name, before, after)
		if after > before {
			t.Errorf("%s allocation regression", tc.name)
		}
	}
}
