package hatCache

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestFTS260CommandDiagnostic(t *testing.T) {
	for _, tc := range []struct{ command, suggestion string }{
		{"CREATESPARSEBITSEX", "CREATESPARSEBITSET"},
		{"createQuantil", "CREATEQUANTILE"},
		{"CREATEFENWICKXX", "CREATEFENWICK"},
		{"CREATEFENWICKXXX", ""},
		{"XREATEFENWICK", "CREATEFENWICK"},
		{"GETX", ""}, // GET and SETX are equally close.
		{"XET", ""},
		{"ZZZZZZZZ", ""},
		{"GET.missing", "GET"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			const prefix = "CALL "
			source := prefix + tc.command + "('key')"
			request, err := CompileSQL(source)
			// A dotted name uses the first token for suggestions but spans both.
			first, _, _ := strings.Cut(tc.command, ".")
			want := &SQLDiagnostic{
				Message: "unexpected " + strconv.Quote(first) + "; expected a public cache command",
				Line:    1, Column: len(prefix) + 1, EndColumn: len(prefix) + 1 + len(tc.command),
				Suggestion: tc.suggestion,
			}
			if !reflect.DeepEqual(request, CacheCommandRequest{}) || !reflect.DeepEqual(err, want) ||
				FormatSQLDiagnostic(source, err) != FormatSQLDiagnostic(source, want) {
				t.Fatalf("request=%+v diagnostic=%#v want=%#v", request, err, want)
			}
		})
	}
}

func TestFTS260CommandPairs(t *testing.T) {
	// Use a full matrix for the short command vocabulary. This reference
	// neither trims prefixes nor reuses the two production distance rows.
	names := publicSQLCommandNames()
	longest := 0
	for _, name := range names {
		longest = max(longest, len(name))
	}
	stride := longest + 1
	matrix := make([]int, stride*stride)
	for i := range stride {
		matrix[i], matrix[i*stride] = i, i
	}
	for _, left := range names {
		for _, right := range names {
			for i := 0; i < len(left); i++ {
				for j := 0; j < len(right); j++ {
					k := i*stride + j
					sub := matrix[k]
					if left[i] != right[j] {
						sub++
					}
					matrix[k+stride+1] = min(sub, matrix[k+1]+1, matrix[k+stride]+1)
				}
			}
			want := matrix[len(left)*stride+len(right)]
			if got := sqlEditDistance(left, right); got != want {
				t.Fatalf("%q to %q: got %d, want %d", left, right, got, want)
			}
		}
	}
	t.Logf("FTS260 checked %d ordered pairs", len(names)*len(names))
}

func TestFTS260DistanceBytes(t *testing.T) {
	for _, prefix := range []string{"", "CREATE", "a\x00b", "\xff", strings.Repeat("a", 256)} {
		for _, tc := range []struct {
			left, right string
			distance    int
		}{
			{"", "", 0}, {"", "XYZ", 3}, {"XY", "", 2},
			{"ABC", "ACB", 2}, {"ABC", "ABCD", 1},
			{"é", "ê", 1}, {"é", "e", 2}, {"\xffA", "\xffB", 1},
		} {
			got := sqlEditDistance(prefix+tc.left, prefix+tc.right)
			if got != tc.distance {
				t.Fatalf("prefix=%q case=%+v got=%d", prefix, tc, got)
			}
		}
	}
}
