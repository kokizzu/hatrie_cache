package hatSql_test

import (
	"context"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestParameterizedViewsCacheByArgumentsAndInvalidateDependencies(t *testing.T) {
	resolver := &testParameterizedViewResolver{rows: []hatSql.SQLRow{{"id": int64(1)}, {"id": int64(2)}}}
	views := hatSql.NewParameterizedViews()
	if err := views.Create(hatSql.ParameterizedViewDefinition{Name: "recent_orders", Query: `FROM CACHE($1) AS src WHERE src.id >= $2 SELECT src.id ORDER BY src.id`, Dependencies: []string{"orders"}}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	first, err := views.Query(context.Background(), "recent_orders", []interface{}{"orders", int64(2)}, resolver, hatSql.QueryOptions{})
	if err != nil {
		t.Fatalf("Query() error = %v", err)
	}
	if len(first.Rows) != 1 || first.Rows[0]["id"] != int64(2) {
		t.Fatalf("first result = %#v, want id 2", first.Rows)
	}
	resolver.rows = append(resolver.rows, hatSql.SQLRow{"id": int64(3)})
	cached, err := views.Query(context.Background(), "recent_orders", []interface{}{"orders", int64(2)}, resolver, hatSql.QueryOptions{})
	if err != nil {
		t.Fatalf("cached Query() error = %v", err)
	}
	if len(cached.Rows) != 1 {
		t.Fatalf("cached result = %#v, want unchanged snapshot", cached.Rows)
	}
	invalidated := views.Invalidate([]string{"orders"})
	if len(invalidated) != 1 || invalidated[0] != "recent_orders" {
		t.Fatalf("Invalidate() = %#v, want recent_orders", invalidated)
	}
	refreshed, err := views.Query(context.Background(), "recent_orders", []interface{}{"orders", int64(2)}, resolver, hatSql.QueryOptions{})
	if err != nil {
		t.Fatalf("refreshed Query() error = %v", err)
	}
	if len(refreshed.Rows) != 2 || refreshed.Rows[1]["id"] != int64(3) {
		t.Fatalf("refreshed result = %#v, want ids 2 and 3", refreshed.Rows)
	}
}

func TestParameterizedViewsInvalidateOnlyDependentViewsAcrossArgumentKeys(t *testing.T) {
	resolver := &countingParameterizedViewResolver{
		rows: map[string][]hatSql.SQLRow{
			"orders":    {{"id": int64(1)}, {"id": int64(2)}, {"id": int64(3)}},
			"regions":   {{"id": int64(10)}},
			"inventory": {{"id": int64(100)}},
		},
		calls: make(map[string]int),
	}
	views := hatSql.NewParameterizedViews()
	query := `FROM CACHE($1) AS src WHERE src.id >= $2 SELECT src.id ORDER BY src.id`
	for _, definition := range []hatSql.ParameterizedViewDefinition{
		{Name: "orders_by_region", Query: query, Dependencies: []string{"orders", "regions"}},
		{Name: "orders_summary", Query: query, Dependencies: []string{"orders"}},
		{Name: "regions_summary", Query: query, Dependencies: []string{"regions"}},
		{Name: "inventory_summary", Query: query, Dependencies: []string{"inventory"}},
	} {
		if err := views.Create(definition); err != nil {
			t.Fatalf("Create(%q) error = %v", definition.Name, err)
		}
	}

	check := func(name, source string, minimum int64, want []int64) {
		t.Helper()
		result, err := views.Query(context.Background(), name, []interface{}{source, minimum}, resolver, hatSql.QueryOptions{})
		if err != nil {
			t.Fatalf("Query(%q, %q, %d) error = %v", name, source, minimum, err)
		}
		got := make([]int64, 0, len(result.Rows))
		for _, row := range result.Rows {
			id, ok := row["id"].(int64)
			if !ok {
				t.Fatalf("Query(%q) row id has type %T, want int64", name, row["id"])
			}
			got = append(got, id)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Query(%q, %q, %d) ids = %v, want %v", name, source, minimum, got, want)
		}
	}
	check("orders_by_region", "orders", 1, []int64{1, 2, 3})
	check("orders_by_region", "orders", 3, []int64{3})
	check("orders_summary", "orders", 2, []int64{2, 3})
	check("regions_summary", "regions", 1, []int64{10})
	check("inventory_summary", "inventory", 1, []int64{100})
	if want := map[string]int{"orders": 3, "regions": 1, "inventory": 1}; !reflect.DeepEqual(resolver.calls, want) {
		t.Fatalf("initial resolver calls = %v, want %v", resolver.calls, want)
	}

	resolver.rows["orders"] = []hatSql.SQLRow{{"id": int64(1)}, {"id": int64(2)}, {"id": int64(3)}, {"id": int64(4)}}
	resolver.rows["regions"] = []hatSql.SQLRow{{"id": int64(10)}, {"id": int64(11)}}
	resolver.rows["inventory"] = []hatSql.SQLRow{{"id": int64(100)}, {"id": int64(101)}}
	invalidated := views.Invalidate([]string{" orders ", "", "orders", " orders "})
	if want := []string{"orders_by_region", "orders_summary"}; !reflect.DeepEqual(invalidated, want) {
		t.Fatalf("Invalidate() = %v, want stable sorted result %v", invalidated, want)
	}

	check("orders_by_region", "orders", 1, []int64{1, 2, 3, 4})
	check("orders_by_region", "orders", 3, []int64{3, 4})
	check("orders_summary", "orders", 2, []int64{2, 3, 4})
	check("regions_summary", "regions", 1, []int64{10})
	check("inventory_summary", "inventory", 1, []int64{100})
	if want := map[string]int{"orders": 6, "regions": 1, "inventory": 1}; !reflect.DeepEqual(resolver.calls, want) {
		t.Fatalf("resolver calls after targeted invalidation = %v, want %v", resolver.calls, want)
	}
}

type countingParameterizedViewResolver struct {
	rows  map[string][]hatSql.SQLRow
	calls map[string]int
}

func (resolver *countingParameterizedViewResolver) ResolveSQLSource(name, key string) ([]hatSql.SQLRow, error) {
	if name != "CACHE" {
		return nil, nil
	}
	resolver.calls[key]++
	return hatSql.CloneRows(resolver.rows[key]), nil
}

type testParameterizedViewResolver struct{ rows []hatSql.SQLRow }

func (resolver *testParameterizedViewResolver) ResolveSQLSource(name, key string) ([]hatSql.SQLRow, error) {
	if name != "CACHE" || key != "orders" {
		return nil, nil
	}
	return hatSql.CloneRows(resolver.rows), nil
}
