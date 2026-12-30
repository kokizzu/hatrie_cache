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
