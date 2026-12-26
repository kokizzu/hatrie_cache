package hatCache

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// Count allocations under the spool constructor only. The writer buffer
// must appear even after release, so include fully freed profile records.
func rpd149Live(t *testing.T) (int64, int64) {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	profile := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(profile, true)
	if !ok {
		t.Fatal("incomplete spool profile")
	}
	var live, buffers, allocated int64
	for _, rec := range profile[:n] {
		frames := runtime.CallersFrames(rec.Stack())
		for {
			frame, more := frames.Next()
			if strings.HasSuffix(frame.Function, "/hatCache.newPebbleRecordSpool") {
				live += rec.InUseBytes()
				if rec.AllocObjects > 0 && rec.AllocBytes == rec.AllocObjects*(64<<10) {
					allocated += rec.AllocBytes
					buffers += rec.InUseBytes()
				}
				break
			}
			if !more {
				break
			}
		}
	}
	if allocated != 4*(64<<10) {
		t.Fatalf("expected four spool buffers, recorded %d bytes", allocated)
	}
	return live, buffers
}

func TestPebbleSpoolHeap(t *testing.T) {
	if os.Getenv("RPD149_HEAP") != "concurrent" {
		t.Skip("use make rpd149-heap")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 4 {
		t.Fatal("expected exhaustive profiling with four CPUs")
	}
	const workers = 4
	ready := make(chan string, workers)
	done := make(chan error, workers)
	captured, ingested := make(chan struct{}), make(chan struct{})
	cancel := make(chan struct{})
	var wg sync.WaitGroup
	defer func() {
		close(cancel)
		wg.Wait()
	}()
	pause := func(stage string, resume chan struct{}) {
		select {
		case ready <- stage:
		case <-cancel:
			return
		}
		select {
		case <-resume:
		case <-cancel:
		}
	}
	stores := make([]*PebbleStore, workers)
	for i := range workers {
		store, err := OpenPebbleStore(filepath.Join(t.TempDir(), "cache"))
		if err != nil {
			t.Fatal(err)
		}
		stores[i] = store
		t.Cleanup(func() { store.Close() })
		trie := newTestTrie(t)
		trie.UpsertString("key", "initial")
		trie.UpsertString("stable", strings.Repeat("s", 1024))
		attempt := 0
		trie.snapshotCapturePageHook = func(page int) {
			if page == 1 {
				attempt++
				trie.UpsertString("key", strings.Repeat("x", attempt))
				if attempt == pebbleGenerationOptimisticAttempts+1 {
					pause("capture", captured)
				}
			}
		}
		store.generationSaveHook = func(stage string) error {
			if stage == pebbleGenerationStageAfterIngest {
				pause("ingest", ingested)
			}
			return nil
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			done <- store.Save(trie)
		}()
	}
	sample := func(stage string) (int64, int64) {
		for range workers {
			select {
			case got := <-ready:
				if got != stage {
					t.Fatalf("unexpected phase %s during %s", got, stage)
				}
			case err := <-done:
				t.Fatalf("early completion before %s: %v", stage, err)
			}
		}
		return rpd149Live(t)
	}
	c, cb := sample("capture")
	close(captured)
	i, ib := sample("ingest")
	close(ingested)
	for range workers {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	r, rb := rpd149Live(t)
	for _, store := range stores {
		restored := newTestTrie(t)
		if _, err := store.Load(restored); err != nil || restored.GetString("key") != strings.Repeat("x", pebbleGenerationOptimisticAttempts+1) ||
			restored.GetString("stable") != strings.Repeat("s", 1024) {
			t.Fatalf("wrong fallback result: %v", err)
		}
	}
	t.Logf("RPD149-heap capture=%d ingest=%d released=%d buffers=%d,%d,%d", c, i, r, cb, ib, rb)
}
