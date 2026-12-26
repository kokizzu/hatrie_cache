package hatCache

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestFTS087Call(t *testing.T) {
	for _, tc := range []struct{ name, field, suggestion string }{
		{"first", "xey", "key"},
		{"short", "ke", "key"},
		{"mixed", "PrIoRitX", "priority"},
		{"tie", "valuex", ""},
		{"transpose", "vlaue", "value"},
		{"deleteReplace", "kyeq", "key"},
		{"threeEdits", "xroirity", ""},
		{"boundary", "unix_secondsxx", "unix_seconds"},
		{"outside", "unix_secondsxxx", ""},
		{"long", strings.Repeat("x", 64), ""},
		{"valid", "key", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const prefix = "CALL GET("
			source := prefix + tc.field + " => 'item')"
			got, err := CompileSQL(source)
			if tc.name == "valid" {
				if err != nil || !reflect.DeepEqual(got, CacheCommandRequest{Command: "GET", Key: "item"}) {
					t.Fatalf("valid call: %+v %v", got, err)
				}
			} else {
				want := &SQLDiagnostic{
					Message: "unknown CALL field " + strconv.Quote(tc.field) +
						"; expected key, value, values, subkey, pairs, priority, ttl_seconds, or unix_seconds",
					Line: 1, Column: len(prefix) + 1, EndColumn: len(prefix) + 1 + len(tc.field),
					Suggestion: tc.suggestion,
				}
				if !reflect.DeepEqual(err, want) || !reflect.DeepEqual(got, CacheCommandRequest{}) ||
					FormatSQLDiagnostic(source, err) != FormatSQLDiagnostic(source, want) {
					t.Fatalf("got %+v %v, want %+v", got, err, want)
				}
			}
			t.Logf("allocs/op=%g", testing.AllocsPerRun(100, func() { _, _ = CompileSQL(source) }))
		})
	}
}
