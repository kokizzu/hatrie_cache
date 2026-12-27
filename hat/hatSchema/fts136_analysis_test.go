package hatSchema

import (
	"context"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestFTS136Analysis(t *testing.T) {
	bodies := []string{
		"CAFÉ_猫²", "cafe\u0301\t猫²", "Go-Lang", "go\xfflang", "GoLang", "GO go lang", "!!!",
		"/World/North_America/Canada", "elsewhere north america canada", "/",
	}
	for _, tc := range []struct {
		body     string
		distinct []string
		ordered  []string
	}{
		{bodies[0], []string{"café", "猫²"}, []string{"café", "猫²"}},
		{bodies[1], []string{"cafe", "猫²"}, []string{"cafe", "猫²"}},
		{bodies[5], []string{"go", "lang"}, []string{"go", "go", "lang"}},
		{bodies[6], nil, nil},
		{bodies[7], []string{"world", "north", "america", "canada"}, []string{"world", "north", "america", "canada"}},
		{bodies[9], nil, nil},
	} {
		if got := hatSql.TextTokens(tc.body); !reflect.DeepEqual(got, tc.distinct) {
			t.Fatalf("distinct %q = %q, want %q", tc.body, got, tc.distinct)
		}
		var want []hatSql.TextTokenPosition
		for i, token := range tc.ordered {
			want = append(want, hatSql.TextTokenPosition{Token: token, Position: i})
		}
		if got := hatSql.TextTokenPositions(tc.body); !reflect.DeepEqual(got, want) {
			t.Fatalf("positions %q = %v, want %v", tc.body, got, want)
		}
	}
	populate := func() *MaterializedSource {
		s := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
		for i, body := range bodies {
			if _, err := s.Insert(Row{"id": int64(i + 1), "body": body}); err != nil {
				t.Fatal(err)
			}
		}
		return s
	}
	check := func(stage string, s *MaterializedSource, indexed bool) {
		t.Run(stage, func(t *testing.T) {
			if s.HasTextIndex("body") != indexed {
				t.Fatalf("expected indexed=%v", indexed)
			}
			adapter := SQLResolverAdapter{Sources: map[string]*MaterializedSource{"docs": s}}
			for _, tc := range []struct {
				phrase string
				ids    []int64
			}{
				{"café 猫²", []int64{1}},
				{"cafe 猫²", []int64{2}},
				{"go lang", []int64{3, 4, 6}},
				{"golang", []int64{5}},
				{"go go", []int64{6}},
				{"north/america/canada", []int64{8, 9}},
				{"world north", []int64{8}},
				{"world canada", nil},
			} {
				query := "FROM CACHE('docs') AS doc WHERE CONTAINS_PHRASE(doc.body, '" + tc.phrase + "') SELECT doc.id"
				result, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, adapter, hatSql.SQLQueryOptions{})
				if err != nil {
					t.Fatal(err)
				}
				assertTT024IDs(t, result.Rows, tc.ids)
				if indexed {
					assertTT024IDs(t, sqlRows(s.LookupText("body", tc.phrase, 0)), tc.ids)
				}
			}
		})
	}
	source := populate()
	check("scan", source, false)
	if _, err := source.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}
	check("built", source, true)
	wire, err := source.MarshalTextIndex("body")
	if err != nil {
		t.Fatal(err)
	}
	restored := populate()
	if err := restored.RestoreTextIndex("body", wire); err != nil {
		t.Fatal(err)
	}
	check("restored", restored, true)
}
