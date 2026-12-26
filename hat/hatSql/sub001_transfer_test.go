package hatSql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type sub001Case struct {
	name string
	rows int
	subs int
}

var sub001Cases = []sub001Case{
	{"large", 512, 1}, {"fanout", 64, 8}, {"one", 1, 1}, {"bitmap", 64, 1},
	{"coalesced", 32, 1}, {"durable", 32, 1}, {"unchanged", 32, 1}, {"unrelated", 32, 1},
}

type sub001Fixture struct {
	registry *QuerySubscriptions
	subs     []*QuerySubscription
	data     []Row
	deps     []string
	resolver SourceResolver
	calls    int
	failAt   int
	durable  []QuerySubscriptionSnapshot
}

func newSub001Fixture(t testing.TB, tc sub001Case) *sub001Fixture {
	t.Helper()
	f := &sub001Fixture{registry: NewQuerySubscriptions(1), deps: []string{"events"}}
	for i := 0; i < tc.rows; i++ {
		f.data = append(f.data, Row{"v": int64(i)})
	}
	f.resolver = SourceResolverFunc(func(_, _ string) ([]Row, error) {
		f.calls++
		if f.calls == f.failAt {
			return nil, errors.New("second refresh failed")
		}
		return f.data, nil
	})
	query := "FROM CACHE('events') SELECT v"
	if tc.name == "bitmap" {
		query = "FROM CACHE('events') SELECT BITMAP_AGG(v) AS members"
	}
	for i := 0; i < tc.subs; i++ {
		sub, err := f.registry.Subscribe(context.Background(), QuerySubscriptionDefinition{
			Query: query, Dependencies: f.deps,
		}, f.resolver, QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sub.Close)
		f.subs = append(f.subs, sub)
		if tc.name == "durable" {
			if !sub.setDurableSink(func(s QuerySubscriptionSnapshot) { f.durable = append(f.durable[:0], s) }) {
				t.Fatal("sink registration failed")
			}
		}
	}
	if tc.name == "unrelated" {
		f.deps = []string{"elsewhere"}
	}
	f.calls = 0
	return f
}

func (f *sub001Fixture) refresh(tc sub001Case, frontier uint64) error {
	if tc.name != "unchanged" {
		f.data[0]["v"] = int64(tc.rows) + int64(frontier&1)
	}
	return f.registry.NotifyChangedAt(context.Background(), frontier, f.deps, f.resolver, QueryOptions{})
}

func (f *sub001Fixture) cycle(tb testing.TB, tc sub001Case, frontier uint64) {
	if err := f.refresh(tc, frontier); err != nil {
		tb.Fatal(err)
	}
	if tc.name == "coalesced" || tc.name == "unchanged" || tc.name == "unrelated" {
		return
	}
	for _, sub := range f.subs {
		select {
		case <-sub.Updates():
		default:
			tb.Fatal("missing update")
		}
	}
}

func TestSUB001Transfer(t *testing.T) {
	for _, tc := range sub001Cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSub001Fixture(t, tc)
			changed := tc.name != "unchanged" && tc.name != "unrelated"
			for frontier := uint64(1); frontier <= 2; frontier++ {
				if err := f.refresh(tc, frontier); err != nil {
					t.Fatal(err)
				}
				for _, sub := range f.subs {
					snap, ok := sub.Snapshot()
					revision := uint64(1)
					if changed {
						revision += frontier
					}
					if !ok || snap.Frontier != frontier || snap.Revision != revision || snap.Complete || snap.Progress {
						t.Fatalf("unexpected snapshot %+v", snap)
					}
					if !changed {
						if len(sub.Updates()) != 0 || snap.Result.Rows[0]["v"] != int64(0) {
							t.Fatal("unchanged subscription emitted data")
						}
						continue
					}
					if tc.name == "coalesced" && frontier == 1 {
						continue
					}
					select {
					case update := <-sub.Updates():
						if !reflect.DeepEqual(snap, update) || tc.name == "durable" && !reflect.DeepEqual(f.durable, []QuerySubscriptionSnapshot{snap}) {
							t.Fatal("published state differs from stored state")
						}
						want := int64(tc.rows) + int64(frontier&1)
						if tc.name == "bitmap" {
							bitmap := update.Result.Rows[0]["members"].(SQLBitmap)
							if !bitmap.Contains(uint32(want)) || bitmap.Count() != uint64(tc.rows) {
								t.Fatal("wrong bitmap")
							}
							bitmap.Add(0)
						} else {
							if !reflect.DeepEqual(update.Result.Rows, f.data) {
								t.Fatal("wrong rows")
							}
							update.Result.Rows[0]["v"] = -1
						}
						if after, _ := sub.Snapshot(); !reflect.DeepEqual(after, snap) {
							t.Fatal("reader changed retained result")
						}
					default:
						t.Fatal("missing update")
					}
				}
			}
			wantCalls := tc.subs * 2
			if tc.name == "unrelated" {
				wantCalls = 0
			}
			if f.calls != wantCalls {
				t.Fatalf("resolver calls %d, want %d", f.calls, wantCalls)
			}
			frontier := uint64(2)
			allocs := testing.AllocsPerRun(5, func() {
				frontier++
				f.cycle(t, tc, frontier)
			})
			t.Logf("SUB001 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestSUB001FailureAtomicity(t *testing.T) {
	tc := sub001Case{"failure", 2, 2}
	f := newSub001Fixture(t, tc)
	f.failAt = 2
	if err := f.refresh(tc, 1); err == nil || f.calls != 2 {
		t.Fatal("expected failure on second resolver call")
	}
	for _, sub := range f.subs {
		snap, ok := sub.Snapshot()
		if !ok || snap.Frontier != 0 || snap.Revision != 1 || snap.Result.Rows[0]["v"] != int64(0) || len(sub.Updates()) != 0 {
			t.Fatal("partial publication after failure")
		}
	}
}

func BenchmarkSUB001Transfer(b *testing.B) {
	for _, tc := range sub001Cases {
		b.Run(tc.name, func(b *testing.B) {
			f := newSub001Fixture(b, tc)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 1; i <= b.N; i++ {
				f.cycle(b, tc, uint64(i))
			}
		})
	}
}
