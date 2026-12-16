package hatStorage

import (
	"context"
	"strconv"
	"testing"
)

const (
	rpd011BasePartSize  = 8 << 10
	rpd011BasePartCount = 128
	rpd011CacheCapacity = rpd011BasePartSize * rpd011BasePartCount
)

type rpd011BenchmarkFixture struct {
	cache         *RemotePartCache
	baseEntries   []*remotePartCacheEntry
	incoming      RemotePartReference
	incomingBytes uint64
	loader        RemotePartCacheLoader
}

func newRPD011BenchmarkFixture(tb testing.TB, expectedVictims int) *rpd011BenchmarkFixture {
	tb.Helper()
	incomingBytes := uint64(expectedVictims * rpd011BasePartSize)
	cache, err := NewRemotePartCache(RemotePartCacheOptions{
		MaxBytes:   rpd011CacheCapacity,
		MaxEntries: rpd011BasePartCount,
	})
	if err != nil {
		tb.Fatalf("NewRemotePartCache() error = %v", err)
	}
	loader := func(_ context.Context, reference RemotePartReference) ([]byte, error) {
		return make([]byte, int(reference.SizeBytes())), nil
	}
	fixture := &rpd011BenchmarkFixture{
		cache:         cache,
		baseEntries:   make([]*remotePartCacheEntry, rpd011BasePartCount),
		incomingBytes: incomingBytes,
		loader:        loader,
	}
	for index := range fixture.baseEntries {
		name := strconv.Itoa(index)
		reference, err := NewRemotePartReference(
			"s3://bucket/rpd011/base/"+name,
			"rpd011/base/"+name+".json",
			"sha256:rpd011-base:"+name,
			rpd011BasePartSize,
		)
		if err != nil {
			tb.Fatalf("NewRemotePartReference(base %d) error = %v", index, err)
		}
		if _, err := cache.Get(context.Background(), reference, 0, loader); err != nil {
			tb.Fatalf("Get(base %d) error = %v", index, err)
		}
		entry := cache.entries[remotePartCacheKeyFrom(reference)]
		if entry == nil {
			tb.Fatalf("base entry %d was not admitted", index)
		}
		fixture.baseEntries[index] = entry
	}

	fixture.incoming, err = NewRemotePartReference(
		"s3://bucket/rpd011/incoming/"+strconv.Itoa(expectedVictims),
		"rpd011/incoming/"+strconv.Itoa(expectedVictims)+".json",
		"sha256:rpd011-incoming:"+strconv.Itoa(expectedVictims),
		incomingBytes,
	)
	if err != nil {
		tb.Fatalf("NewRemotePartReference(incoming) error = %v", err)
	}
	if _, err := fixture.get(); err != nil {
		tb.Fatalf("warm-up Get() error = %v", err)
	}
	if got := cache.stats.Evictions; got != uint64(expectedVictims) {
		tb.Fatalf("warm-up evictions = %d, want %d", got, expectedVictims)
	}
	fixture.restore()
	return fixture
}

func (fixture *rpd011BenchmarkFixture) get() ([]byte, error) {
	return fixture.cache.Get(context.Background(), fixture.incoming, 1, fixture.loader)
}

func (fixture *rpd011BenchmarkFixture) restore() {
	cache := fixture.cache
	cache.mu.Lock()
	clear(cache.entries)
	for index, entry := range fixture.baseEntries {
		entry.priority = 0
		entry.lastUse = uint64(index + 1)
		entry.pins = 0
		cache.entries[entry.key] = entry
	}
	cache.bytes = rpd011CacheCapacity
	cache.clock = rpd011BasePartCount
	cache.stats = RemotePartCacheStats{}
	cache.mu.Unlock()
}

func TestRemotePartCacheRPD011BenchmarkWorkloadEvictsExpectedVictims(t *testing.T) {
	for _, expectedVictims := range []int{1, 16, 64} {
		t.Run(strconv.Itoa(expectedVictims), func(t *testing.T) {
			fixture := newRPD011BenchmarkFixture(t, expectedVictims)
			data, err := fixture.get()
			if err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			if len(data) != int(fixture.incomingBytes) {
				t.Fatalf("Get() returned %d bytes, want %d", len(data), fixture.incomingBytes)
			}
			wantStats := RemotePartCacheStats{
				Entries:    rpd011BasePartCount - expectedVictims + 1,
				Bytes:      rpd011CacheCapacity,
				Misses:     1,
				Loads:      1,
				Admissions: 1,
				Evictions:  uint64(expectedVictims),
			}
			if got := fixture.cache.Stats(); got != wantStats {
				t.Fatalf("Stats() = %#v, want %#v", got, wantStats)
			}
		})
	}
}

func BenchmarkRemotePartCacheRPD011MultiVictimEviction(b *testing.B) {
	for _, expectedVictims := range []int{1, 16, 64} {
		expectedVictims := expectedVictims
		b.Run("victims="+strconv.Itoa(expectedVictims), func(b *testing.B) {
			b.StopTimer()
			fixture := newRPD011BenchmarkFixture(b, expectedVictims)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				fixture.restore()
				b.StartTimer()
				data, err := fixture.get()
				b.StopTimer()
				if err != nil {
					b.Fatalf("Get() error = %v", err)
				}
				if len(data) != int(fixture.incomingBytes) {
					b.Fatalf("Get() returned %d bytes, want %d", len(data), fixture.incomingBytes)
				}
				if got := fixture.cache.stats.Evictions; got != uint64(expectedVictims) {
					b.Fatalf("evictions = %d, want %d", got, expectedVictims)
				}
				if got := len(fixture.cache.entries); got != rpd011BasePartCount-expectedVictims+1 {
					b.Fatalf("entry count = %d, want %d", got, rpd011BasePartCount-expectedVictims+1)
				}
			}
		})
	}
}
