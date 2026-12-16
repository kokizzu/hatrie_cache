package hatStorage

import (
	"context"
	"testing"
)

func TestRemotePartCacheRPD011MultiVictimEvictionParity(t *testing.T) {
	cache, err := NewRemotePartCache(RemotePartCacheOptions{MaxBytes: 80, MaxEntries: 10})
	if err != nil {
		t.Fatalf("NewRemotePartCache() error = %v", err)
	}
	loader := func(_ context.Context, reference RemotePartReference) ([]byte, error) {
		return make([]byte, int(reference.SizeBytes())), nil
	}
	newReference := func(name string, size uint64) RemotePartReference {
		t.Helper()
		reference, createErr := NewRemotePartReference(
			"s3://bucket/rpd011/"+name,
			"rpd011/"+name+".json",
			"sha256:"+name,
			size,
		)
		if createErr != nil {
			t.Fatalf("NewRemotePartReference(%q) error = %v", name, createErr)
		}
		return reference
	}

	references := make(map[string]RemotePartReference, 6)
	for _, part := range []struct {
		name     string
		priority int
	}{
		{name: "a", priority: 1},
		{name: "b", priority: 0},
		{name: "c", priority: 1},
		{name: "d", priority: 1},
		{name: "e", priority: 0},
	} {
		reference := newReference(part.name, 16)
		references[part.name] = reference
		if _, err := cache.Get(context.Background(), reference, part.priority, loader); err != nil {
			t.Fatalf("Get(%q) error = %v", part.name, err)
		}
	}

	pinned, err := cache.Acquire(context.Background(), references["b"], 0, loader)
	if err != nil {
		t.Fatalf("Acquire(%q) error = %v", "b", err)
	}
	defer pinned.Release()

	incoming := newReference("f", 48)
	references["f"] = incoming
	if data, err := cache.Get(context.Background(), incoming, 5, loader); err != nil {
		t.Fatalf("Get(%q) error = %v", "f", err)
	} else if len(data) != 48 {
		t.Fatalf("Get(%q) returned %d bytes, want 48", "f", len(data))
	}

	wantPriorities := map[remotePartCacheKey]int{
		remotePartCacheKeyFrom(references["b"]): 0,
		remotePartCacheKeyFrom(references["d"]): 1,
		remotePartCacheKeyFrom(references["f"]): 5,
	}
	if len(cache.entries) != len(wantPriorities) {
		t.Fatalf("surviving entry count = %d, want %d", len(cache.entries), len(wantPriorities))
	}
	for key, entry := range cache.entries {
		wantPriority, ok := wantPriorities[key]
		if !ok {
			t.Errorf("unexpected surviving key: %#v", key)
			continue
		}
		if entry.priority != wantPriority {
			t.Errorf("priority for %#v = %d, want %d", key, entry.priority, wantPriority)
		}
	}

	entryB := cache.entries[remotePartCacheKeyFrom(references["b"])]
	entryD := cache.entries[remotePartCacheKeyFrom(references["d"])]
	entryF := cache.entries[remotePartCacheKeyFrom(references["f"])]
	if entryB == nil || entryD == nil || entryF == nil {
		t.Fatalf("survivors b/d/f = %t/%t/%t, want all present", entryB != nil, entryD != nil, entryF != nil)
	}
	if pinned.entry != entryB || entryB.pins != 1 {
		t.Errorf("pinned b entry/pins = %t/%d, want retained entry with one pin", pinned.entry == entryB, entryB.pins)
	}
	if entryD.lastUse >= entryB.lastUse || entryB.lastUse >= entryF.lastUse {
		t.Errorf("survivor LRU order = %d/%d/%d, want d < b < f", entryD.lastUse, entryB.lastUse, entryF.lastUse)
	}

	wantStats := RemotePartCacheStats{
		Entries:    3,
		Bytes:      80,
		Hits:       1,
		Misses:     6,
		Loads:      6,
		Admissions: 6,
		Evictions:  3,
	}
	if got := cache.Stats(); got != wantStats {
		t.Errorf("Stats() = %#v, want %#v", got, wantStats)
	}
}
