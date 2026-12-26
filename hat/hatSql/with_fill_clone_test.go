package hatSql

import (
	"fmt"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestSQLFillCloneOwnership(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		width, hint int
	}{{1, 1}, {2, 2}, {8, 8}, {9, 9}, {32, 32}, {2, 1024}} {
		t.Run(fmt.Sprintf("width%d-hint%d", tc.width, tc.hint), func(t *testing.T) {
			template := make(Row, tc.hint)
			template["at"] = nil
			for i := 1; i < tc.width; i++ {
				template[fmt.Sprint(i)] = []int{i}
			}
			if os.Getenv("HATRIE_FILL_CLONE_SCREEN") == "1" {
				screenFillClone(t, template, start)
			}
			spec := SQLWithFillSpec{Column: "at", From: start, To: start.Add(3 * time.Hour), Step: time.Hour, Template: template}
			input := Row{"at": start.Add(time.Hour), "value": 42}
			rows, err := FillSQLRows([]Row{input}, spec)
			if err != nil || len(rows) != 3 || !reflect.DeepEqual(rows[1], input) {
				t.Fatalf("rows=%v err=%v", rows, err)
			}
			for _, i := range []int{0, 2} {
				if len(rows[i]) != tc.width || rows[i]["at"] != start.Add(time.Duration(i)*time.Hour) {
					t.Fatalf("bucket %d: %v", i, rows[i])
				}
				for k, v := range template {
					if k != "at" && !reflect.DeepEqual(rows[i][k], v) {
						t.Fatalf("bucket %d key %q", i, k)
					}
				}
			}
			rows[0]["at"], rows[1]["value"] = "changed", 0
			if template["at"] != nil || input["value"] != 42 || rows[2]["at"] != start.Add(2*time.Hour) {
				t.Fatal("output maps alias template, input or each other")
			}
			if tc.width > 1 {
				rows[0]["1"].([]int)[0] = 99
				if template["1"].([]int)[0] != 99 {
					t.Fatal("nested value lost shallow-copy semantics")
				}
			}
		})
	}
}

func screenFillClone(t *testing.T, template Row, at time.Time) {
	t.Helper()
	clone := maps.Clone(template)
	if maps.Clone(Row(nil)) != nil || !reflect.DeepEqual(clone, template) {
		t.Fatal("clone parity")
	}
	clone["at"] = at
	if template["at"] != nil {
		t.Fatal("clone aliases source")
	}
	if values, ok := clone["1"].([]int); ok && &values[0] != &template["1"].([]int)[0] {
		t.Fatal("nested value copied")
	}
	var sink Row
	base := func() { sink = cloneSQLFillRow(template) }
	candidate := func() { sink = maps.Clone(template) }
	for arm, other := range []func(){base, candidate} {
		for i := range 3 {
			left, right := base, other
			if i%2 != 0 {
				left, right = right, left
			}
			a := testing.AllocsPerRun(100, left)
			b := testing.AllocsPerRun(100, right)
			if arm == 0 && a != b {
				t.Fatal("unstable allocation controls")
			}
			t.Logf("pair %d %.0f %.0f", i, a, b)
			if len(sink) != len(template) {
				t.Fatal("lost fields")
			}
		}
	}
}
