package hatSql

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestStoredBitmapReaders(t *testing.T) {
	ctx := context.Background()
	resolver := &sqlResultCacheVersionedResolver{version: "v1", rows: []Row{{"v": int64(2)}, {"v": int64(4)}}}
	const query = "FROM CACHE('events') SELECT BITMAP_AGG(v) AS members"
	deps := []string{"events"}
	check := func(t *testing.T, read func() QueryResult) {
		t.Helper()
		first := read().Rows[0]["members"].(SQLBitmap)
		if first.Add(3) != 1 {
			t.Fatal("unexpected original membership")
		}
		next := read().Rows[0]["members"].(SQLBitmap)
		if next.Count() != 2 || !reflect.DeepEqual(next.Values(), []uint32{2, 4}) {
			t.Fatalf("stored members changed to %v with count %d", next.Values(), next.Count())
		}
	}
	t.Run("materialized", func(t *testing.T) {
		views := NewMaterializedViews()
		_, err := views.Create(ctx, MaterializedViewDefinition{Name: "v", Query: query, Dependencies: deps}, resolver, QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		check(t, func() QueryResult {
			view, ok := views.Get("v")
			if !ok {
				t.Fatal("missing view")
			}
			return view.Result
		})
	})
	t.Run("parameterized", func(t *testing.T) {
		views := NewParameterizedViews()
		if err := views.Create(ParameterizedViewDefinition{Name: "v", Query: "FROM CACHE($1) SELECT BITMAP_AGG(v) AS members", Dependencies: deps}); err != nil {
			t.Fatal(err)
		}
		before := resolver.sourceCalls
		check(t, func() QueryResult {
			result, err := views.Query(ctx, "v", []interface{}{"events"}, resolver, QueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return result
		})
		if resolver.sourceCalls != before+1 {
			t.Fatal("expected one source read")
		}
	})
	t.Run("job", func(t *testing.T) {
		jobs, err := NewJobScheduler(resolver, QueryOptions{}, JobSchedulerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := jobs.Create(JobDefinition{Name: "j", Query: query, Destination: JobDestination{Name: "d"}, Schedule: JobSchedule{Every: time.Minute}}); err != nil {
			t.Fatal(err)
		}
		if _, err := jobs.Run(ctx, "j"); err != nil {
			t.Fatal(err)
		}
		check(t, func() QueryResult {
			result, ok := jobs.Destination("d")
			if !ok {
				t.Fatal("missing destination")
			}
			return result
		})
	})
	t.Run("subscription", func(t *testing.T) {
		registry := NewQuerySubscriptions(1)
		sub, err := registry.Subscribe(ctx, QuerySubscriptionDefinition{Query: query, Dependencies: deps}, resolver, QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		check(t, func() QueryResult {
			snapshot, ok := sub.Snapshot()
			if !ok {
				t.Fatal("missing snapshot")
			}
			return snapshot.Result
		})
		resolver.rows = append(resolver.rows, Row{"v": int64(6)})
		if err := registry.NotifyChanged(ctx, deps, resolver, QueryOptions{}); err != nil {
			t.Fatal(err)
		}
		select {
		case update := <-sub.Updates():
			members := update.Result.Rows[0]["members"].(SQLBitmap)
			members.Add(5)
			next, ok := sub.Snapshot()
			if !ok || !reflect.DeepEqual(next.Result.Rows[0]["members"].(SQLBitmap).Values(), []uint32{2, 4, 6}) {
				t.Fatal("update shares stored bitmap")
			}
		default:
			t.Fatal("missing update")
		}
	})
}
