package hatStorage_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hatrie_cache/hat/hatStorage"
)

func TestRemotePartCacheDeduplicatesLoadsAndTracksStats(t *testing.T) {
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/a", "parts/a.json", "sha256:a", 3)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 6, MaxEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	loader := func(_ context.Context, got hatStorage.RemotePartReference) ([]byte, error) {
		if got.ObjectURI() != reference.ObjectURI() {
			t.Fatalf("loader reference = %q, want %q", got.ObjectURI(), reference.ObjectURI())
		}
		calls.Add(1)
		return []byte("abc"), nil
	}

	first, err := cache.Get(context.Background(), reference, 3, loader)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != "abc" {
		t.Fatalf("first bytes = %q", first)
	}
	second, err := cache.Get(context.Background(), reference, 1, loader)
	if err != nil {
		t.Fatal(err)
	}
	if string(second) != "abc" || calls.Load() != 1 {
		t.Fatalf("second bytes/calls = %q/%d, want abc/1", second, calls.Load())
	}

	stats := cache.Stats()
	if stats.Entries != 1 || stats.Bytes != 3 || stats.Misses != 1 || stats.Hits != 1 || stats.Loads != 1 {
		t.Fatalf("stats = %#v", stats)
	}
}

func TestRemotePartCachePrefetchPromotion(t *testing.T) {
	ref := func(name string) hatStorage.RemotePartReference {
		t.Helper()
		r, err := hatStorage.NewRemotePartReference("s3://bucket/"+name, name+".json", "sha256:"+name, 1)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	a, b, c := ref("a"), ref("b"), ref("c")
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		priority int
		retouchB bool
	}{
		{"refresh recency", 0, false},
		{"raise priority", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 2, MaxEntries: 2})
			if err != nil {
				t.Fatal(err)
			}
			loader := func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
				return []byte("x"), nil
			}
			get := func(r hatStorage.RemotePartReference) {
				t.Helper()
				if _, err := cache.Get(ctx, r, 0, loader); err != nil {
					t.Fatal(err)
				}
			}
			get(a)
			get(b)
			opts := hatStorage.RemotePartPrefetchOptions{Priority: tc.priority, MaxConcurrent: 1}
			if err := cache.Prefetch(ctx, []hatStorage.RemotePartReference{a, a}, opts, loader); err != nil {
				t.Fatal(err)
			}
			wantHits := uint64(1)
			if tc.retouchB {
				get(b)
				wantHits++
			}
			get(c)
			stats := cache.Stats()
			if stats.Hits != wantHits || stats.Loads != 3 || stats.Evictions != 1 || stats.Entries != 2 || stats.Bytes != 2 {
				t.Fatalf("unexpected statistics: %+v", stats)
			}
			if cache.Invalidate(b) || !cache.Invalidate(a) || !cache.Invalidate(c) {
				t.Fatal("expected only the promoted part and the new part to remain")
			}
		})
	}
}

func TestRemotePartCacheReleaseAfterReplacement(t *testing.T) {
	ctx := context.Background()
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 1, MaxEntries: 1})
	if err != nil {
		t.Fatal(err)
	}
	a, err := hatStorage.NewRemotePartReference("s3://bucket/a", "a.json", "sha256:a", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := hatStorage.NewRemotePartReference("s3://bucket/b", "b.json", "sha256:b", 1)
	if err != nil {
		t.Fatal(err)
	}
	buf := []byte("a")
	loader := func(context.Context, hatStorage.RemotePartReference) ([]byte, error) { return buf, nil }
	old, err := cache.Acquire(ctx, a, 0, loader)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Release()
	if !cache.Invalidate(a) || cache.Stats().Bytes != 0 {
		t.Fatal("invalidated entry still accounted")
	}
	current, err := cache.Acquire(ctx, a, 0, loader)
	if err != nil {
		t.Fatal(err)
	}
	defer current.Release()
	buf[0] = 'b'
	if string(old.Bytes()) != "a" || string(current.Bytes()) != "a" {
		t.Fatal("loader storage escaped into a handle")
	}
	old.Release()
	if data, err := cache.Get(ctx, b, 0, loader); err != nil || string(data) != "b" {
		t.Fatalf("uncached read = %q, %v", data, err)
	}
	if stats := cache.Stats(); stats.Uncached != 1 || stats.Evictions != 0 || stats.Loads != 3 || !cache.Invalidate(a) {
		t.Fatalf("old release affected the new pin: %+v", stats)
	}
}

func TestRemotePartCacheReclaimBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		incoming  uint64
		evictions uint64
		bytes     uint64
		admitted  bool
	}{
		{"oneVictim", 1, 1, 7, true},
		{"twoVictims", 3, 2, 7, true},
		{"exactFit", 4, 2, 8, true},
		{"pinnedShortfall", 5, 2, 4, false},
		{"oversize", 9, 0, 8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 8, MaxEntries: 8})
			if err != nil {
				t.Fatal(err)
			}
			ref := func(name string, size uint64) hatStorage.RemotePartReference {
				t.Helper()
				r, err := hatStorage.NewRemotePartReference("s3://bucket/"+name, name+".json", "sha256:"+name, size)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			load := func(_ context.Context, r hatStorage.RemotePartReference) ([]byte, error) {
				return make([]byte, r.SizeBytes()), nil
			}
			ctx := context.Background()
			pin, err := cache.Acquire(ctx, ref("pinned", 4), 0, load)
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Release()
			older, newer := ref("older", 2), ref("newer", 2)
			for _, r := range []hatStorage.RemotePartReference{older, newer} {
				if _, err := cache.Get(ctx, r, 1, load); err != nil {
					t.Fatal(err)
				}
			}
			incoming := ref("new", tc.incoming)
			data, err := cache.Get(ctx, incoming, 2, load)
			if err != nil || uint64(len(data)) != tc.incoming || len(pin.Bytes()) != 4 {
				t.Fatalf("incoming size=%d pinned=%d err=%v", len(data), len(pin.Bytes()), err)
			}
			want := hatStorage.RemotePartCacheStats{
				Entries: 3 - int(tc.evictions), Bytes: tc.bytes, Misses: 4, Loads: 4,
				Admissions: 3, Evictions: tc.evictions, Uncached: 1,
			}
			if tc.admitted {
				want.Entries++
				want.Admissions++
				want.Uncached--
			}
			if got := cache.Stats(); got != want {
				t.Fatalf("stats=%+v want %+v", got, want)
			}
			// Invalidate probes membership without a miss that could evict another key.
			if cache.Invalidate(older) != (tc.evictions == 0) ||
				cache.Invalidate(newer) != (tc.evictions < 2) ||
				cache.Invalidate(incoming) != tc.admitted || cache.Stats().Bytes != 4 {
				t.Fatal("unexpected surviving entries")
			}
		})
	}
}

func TestRemotePartCachePinsAndEvictsLowestPriorityFirst(t *testing.T) {
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 6, MaxEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	makeReference := func(name string) hatStorage.RemotePartReference {
		reference, createErr := hatStorage.NewRemotePartReference("s3://bucket/parts/"+name, "parts/"+name+".json", "sha256:"+name, 3)
		if createErr != nil {
			t.Fatal(createErr)
		}
		return reference
	}
	var calls atomic.Int32
	loader := func(_ context.Context, reference hatStorage.RemotePartReference) ([]byte, error) {
		calls.Add(1)
		return []byte(reference.ObjectURI()[len("s3://bucket/parts/"):]), nil
	}
	a := makeReference("aaa")
	b := makeReference("bbb")
	c := makeReference("ccc")
	if _, err := cache.Get(context.Background(), a, 1, loader); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), b, 9, loader); err != nil {
		t.Fatal(err)
	}
	lease, err := cache.Acquire(context.Background(), b, 9, loader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), c, 5, loader); err != nil {
		t.Fatal(err)
	}
	lease.Release()
	if _, err := cache.Get(context.Background(), a, 1, loader); err != nil {
		t.Fatal(err)
	}
	stats := cache.Stats()
	if stats.Evictions != 2 || stats.Entries != 2 || calls.Load() != 4 {
		t.Fatalf("stats/calls = %#v/%d, want two evictions, two entries, four loads", stats, calls.Load())
	}
}

func TestRemotePartCacheSingleFlightAndValidation(t *testing.T) {
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/shared", "parts/shared.json", "sha256:shared", 5)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	loader := func(_ context.Context, _ hatStorage.RemotePartReference) ([]byte, error) {
		calls.Add(1)
		close(started)
		<-release
		return []byte("hello"), nil
	}
	type result struct {
		value []byte
		err   error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			value, loadErr := cache.Get(context.Background(), reference, 1, loader)
			results <- result{value: value, err: loadErr}
		}()
	}
	<-started
	close(release)
	for range 2 {
		got := <-results
		if got.err != nil || string(got.value) != "hello" {
			t.Fatalf("single-flight result = %q/%v", got.value, got.err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want one", calls.Load())
	}

	badSize, err := hatStorage.NewRemotePartReference("s3://bucket/parts/bad", "parts/bad.json", "sha256:bad", 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), badSize, 1, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		return []byte("wrong"), nil
	}); !errors.Is(err, hatStorage.ErrRemotePartCacheSizeMismatch) {
		t.Fatalf("size mismatch error = %v", err)
	}
}

func TestRemotePartCacheRejectsInvalidOptionsAndLoader(t *testing.T) {
	if _, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{}); !errors.Is(err, hatStorage.ErrRemotePartCacheDisabled) {
		t.Fatalf("disabled cache error = %v", err)
	}
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/p", "parts/p.json", "sha256:p", 1)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), reference, 0, nil); !errors.Is(err, hatStorage.ErrRemotePartCacheLoaderRequired) {
		t.Fatalf("missing loader error = %v", err)
	}
	if _, err := cache.Get(nil, reference, 0, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		return []byte("x"), nil
	}); !errors.Is(err, hatStorage.ErrRemotePartCacheContextRequired) {
		t.Fatalf("missing context error = %v", err)
	}
}

func TestRemotePartCacheLoaderFailureDoesNotPoisonKey(t *testing.T) {
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/retry", "parts/retry.json", "sha256:retry", 1)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	failing := func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		calls++
		return nil, errors.New("temporary")
	}
	if _, err := cache.Get(context.Background(), reference, 0, failing); err == nil {
		t.Fatal("first load error = nil")
	}
	if _, err := cache.Get(context.Background(), reference, 0, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		calls++
		return []byte("x"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("loader calls = %d, want retry", calls)
	}
}

func TestRemotePartCacheConcurrentReleaseIsIdempotent(t *testing.T) {
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/release", "parts/release.json", "sha256:release", 1)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := cache.Acquire(context.Background(), reference, 1, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		return []byte("x"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for range 4 {
		group.Add(1)
		go func() {
			defer group.Done()
			lease.Release()
		}()
	}
	group.Wait()
	if _, err := cache.Get(context.Background(), reference, 1, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		return []byte("x"), nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRemotePartCachePrefetchesWithBoundedConcurrency(t *testing.T) {
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 4, MaxEntries: 4})
	if err != nil {
		t.Fatal(err)
	}
	references := make([]hatStorage.RemotePartReference, 4)
	for index := range references {
		name := string(rune('a' + index))
		references[index], err = hatStorage.NewRemotePartReference(
			"s3://bucket/parts/"+name,
			"parts/"+name+".json",
			"sha256:"+name,
			1,
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	var active atomic.Int32
	var maximum atomic.Int32
	loader := func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		current := active.Add(1)
		for {
			observed := maximum.Load()
			if observed >= current || maximum.CompareAndSwap(observed, current) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		active.Add(-1)
		return []byte("x"), nil
	}
	if err := cache.Prefetch(context.Background(), references, hatStorage.RemotePartPrefetchOptions{
		MaxConcurrent: 2,
		Priority:      3,
	}, loader); err != nil {
		t.Fatal(err)
	}
	if got := maximum.Load(); got != 2 {
		t.Fatalf("maximum concurrent loads = %d, want 2", got)
	}
	stats := cache.Stats()
	if stats.Entries != len(references) || stats.Bytes != uint64(len(references)) || stats.Loads != uint64(len(references)) {
		t.Fatalf("prefetch stats = %#v, want four cached one-byte parts", stats)
	}
}

func TestRemotePartCachePrefetchDeduplicatesAndStopsOnError(t *testing.T) {
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 2, MaxEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	makeReference := func(name string) hatStorage.RemotePartReference {
		reference, createErr := hatStorage.NewRemotePartReference(
			"s3://bucket/parts/"+name,
			"parts/"+name+".json",
			"sha256:"+name,
			1,
		)
		if createErr != nil {
			t.Fatal(createErr)
		}
		return reference
	}
	first := makeReference("first")
	second := makeReference("second")
	var calls atomic.Int32
	loader := func(_ context.Context, reference hatStorage.RemotePartReference) ([]byte, error) {
		calls.Add(1)
		if reference.ObjectURI() == first.ObjectURI() {
			return nil, errors.New("remote read failed")
		}
		return []byte("x"), nil
	}
	if err := cache.Prefetch(context.Background(), []hatStorage.RemotePartReference{first, first}, hatStorage.RemotePartPrefetchOptions{MaxConcurrent: 1}, loader); err == nil {
		t.Fatal("prefetch error = nil, want loader failure")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("duplicate failing loads = %d, want one", got)
	}
	if err := cache.Prefetch(context.Background(), []hatStorage.RemotePartReference{second, second}, hatStorage.RemotePartPrefetchOptions{MaxConcurrent: 1}, loader); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("duplicate successful loads = %d, want two total", got)
	}
}

func TestRemotePartCachePrefetchRejectsInvalidConcurrency(t *testing.T) {
	cache, err := hatStorage.NewRemotePartCache(hatStorage.RemotePartCacheOptions{MaxBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	reference, err := hatStorage.NewRemotePartReference("s3://bucket/parts/invalid", "parts/invalid.json", "sha256:invalid", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Prefetch(context.Background(), []hatStorage.RemotePartReference{reference}, hatStorage.RemotePartPrefetchOptions{MaxConcurrent: -1}, func(context.Context, hatStorage.RemotePartReference) ([]byte, error) {
		return []byte("x"), nil
	}); !errors.Is(err, hatStorage.ErrRemotePartCacheInvalidConfig) {
		t.Fatalf("invalid concurrency error = %v", err)
	}
}
