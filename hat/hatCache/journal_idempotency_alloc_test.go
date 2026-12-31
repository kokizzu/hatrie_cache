//go:build !race

package hatCache

import (
	"encoding/json"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func TestCommandIdempotencyBatchMarshalErrorAllocations(t *testing.T) {
	req := CacheCommandRequest{Command: "BATCH", Batch: make([]CacheCommandRequest, 16)}
	req.Batch[15].Values = []any{make(chan int)}
	measure := func(marshal func(CacheCommandRequest) ([]byte, error)) float64 {
		return testing.AllocsPerRun(50, func() {
			if _, err := marshal(req); err == nil {
				t.Fatal("expected marshal error")
			}
		})
	}
	base := measure(func(r CacheCommandRequest) ([]byte, error) {
		return json.Marshal(commandIdempotencyFingerprintRequestFrom(r, true))
	})
	got := measure(func(r CacheCommandRequest) ([]byte, error) {
		_, err := commandFingerprintSum(r)
		return nil, err
	})
	if got > base {
		t.Fatalf("marshal failure allocations %.0f > %.0f", got, base)
	}
}

func TestCommandIdempotencyBatchAllocations(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 9, 16, 32, 64, 65, 256} {
		req := CacheCommandRequest{Command: "BATCH", IdempotencyKey: "id", Batch: make([]CacheCommandRequest, n)}
		for i := range req.Batch {
			req.Batch[i] = CacheCommandRequest{Command: "SET", Key: strconv.Itoa(i), Value: "value"}
		}
		want, err := newCommandIdempotencyCheck(req)
		if err != nil {
			t.Fatal(err)
		}
		run := func() {
			if got, err := newCommandIdempotencyCheck(req); err != nil || got != want {
				t.Fatalf("batch %d: %v", n, err)
			}
		}
		allocs := testing.AllocsPerRun(50, run)
		if n == 64 && allocs > 0 {
			t.Errorf("64-command check used %.0f allocations", allocs)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range 50 {
			run()
		}
		runtime.ReadMemStats(&after)
		t.Logf("density=batch n=%d allocations %.0f bytes %d", n, allocs, (after.TotalAlloc-before.TotalAlloc)/50)
	}
}

func TestCommandIdempotencyNestedBatchAllocations(t *testing.T) {
	for _, test := range []struct {
		fanouts        []int
		candidateAlloc float64
	}{{[]int{8, 8}, 0}, {[]int{8, 64}, 0}, {[]int{8, 8, 8}, 0}, {[]int{65, 8}, 1}} {
		req := nestedFingerprintBatch(test.fanouts...)
		want, err := newCommandIdempotencyCheck(req)
		if err != nil {
			t.Fatalf("fanouts %v warmup: %v", test.fanouts, err)
		}
		candidateRun := func() {
			if got, err := newCommandIdempotencyCheck(req); err != nil || got != want {
				t.Fatalf("fanouts %v check mismatch: %v", test.fanouts, err)
			}
		}
		var baselineWriter fingerprintWriter
		baselineRun := func() {
			if err := encodeLegacyNestedBatchFingerprint(&baselineWriter, req); err != nil || baselineWriter.sum != want.fingerprint {
				t.Fatalf("fanouts %v baseline mismatch: %v", test.fanouts, err)
			}
		}
		baselineAllocs := testing.AllocsPerRun(50, baselineRun)
		candidateAllocs := testing.AllocsPerRun(50, candidateRun)
		t.Logf("fanouts=%v allocations %.0f → %.0f", test.fanouts, baselineAllocs, candidateAllocs)
		if candidateAllocs >= baselineAllocs {
			t.Errorf("fanouts %v candidate did not reduce allocations", test.fanouts)
		}
		if candidateAllocs > test.candidateAlloc {
			t.Errorf("fanouts %v candidate used %.0f allocations, want at most %.0f", test.fanouts, candidateAllocs, test.candidateAlloc)
		}
	}
}

func encodeLegacyNestedBatchFingerprint(w *fingerprintWriter, request CacheCommandRequest) error {
	defer func() {
		w.partial = nil
		w.payload = commandIdempotencyFingerprintRequest{}
	}()
	n := len(request.Batch)
	if n < 8 || n > 64 {
		w.payload = commandIdempotencyFingerprintRequestFrom(request, true)
		return json.NewEncoder(w).Encode(&w.payload)
	}
	scratch, _ := fingerprintBatches.Get().(*[]commandIdempotencyFingerprintRequest)
	var batch []commandIdempotencyFingerprintRequest
	if scratch != nil {
		batch = *scratch
	}
	w.payload = fingerprintRequestWithBatch(request, true, batch, nil)
	err := json.NewEncoder(w).Encode(&w.payload)
	if err == nil {
		clear(w.payload.Batch)
		if scratch == nil {
			scratch = new([]commandIdempotencyFingerprintRequest)
		}
		*scratch = w.payload.Batch[:0]
		fingerprintBatches.Put(scratch)
	}
	return err
}

func BenchmarkCommandJournalIdempotencyNestedFingerprint(b *testing.B) {
	for _, fanouts := range [][]int{{8, 8}, {8, 64}, {8, 8, 8}} {
		name := strconv.Itoa(fanouts[0])
		for _, fanout := range fanouts[1:] {
			name += "x" + strconv.Itoa(fanout)
		}
		req := nestedFingerprintBatch(fanouts...)
		b.Run("baseline/"+name, func(b *testing.B) {
			var writer fingerprintWriter
			if err := encodeLegacyNestedBatchFingerprint(&writer, req); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := encodeLegacyNestedBatchFingerprint(&writer, req); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("scratch/"+name, func(b *testing.B) {
			var writer fingerprintWriter
			if err := writer.encode(req); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := writer.encode(req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAsyncCommandBatchTTLAllocations(t *testing.T) {
	for _, mode := range []string{"dense", "sparse", "none"} {
		for _, n := range []int{1, 7, 8, 9, 16, 64, 257} {
			ttl := int64(60)
			req := CacheCommandRequest{Command: "BATCH", Batch: make([]CacheCommandRequest, n)}
			for i := range req.Batch {
				req.Batch[i] = CacheCommandRequest{Command: "SET", Key: strconv.Itoa(i), Value: "v"}
				if mode == "dense" || (mode == "sparse" && i%8 == 0) {
					req.Batch[i].TTLSeconds = &ttl
				}
			}
			var out CacheCommandRequest
			run := func() { out = cloneAsyncCommandRequest(req) }
			allocs := testing.AllocsPerRun(50, run)
			if mode == "dense" && n == 64 && allocs > 10 {
				t.Errorf("64 TTLs used %.0f allocations", allocs)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 50 {
				run()
			}
			runtime.ReadMemStats(&after)
			for i, child := range out.Batch {
				if (child.TTLSeconds == nil) != (req.Batch[i].TTLSeconds == nil) || child.TTLSeconds != nil && *child.TTLSeconds != ttl {
					t.Fatalf("%s/%d TTL mismatch at %d", mode, n, i)
				}
			}
			t.Logf("density=%s n=%d allocations %.0f bytes %d", mode, n, allocs, (after.TotalAlloc-before.TotalAlloc)/50)
		}
	}
}

func TestMonitoringAsyncCommandReceiptAllocations(t *testing.T) {
	for _, tracked := range []bool{false, true} {
		for _, n := range []int{-1, 0, 1, 16, 64} {
			j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
				Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 64, IdempotencyCapacity: 128,
			})
			if err != nil {
				t.Fatal(err)
			}
			j.syncHook = func() error { return nil }
			opts := MonitoringOptions{Journal: j, AsyncCommands: true, AsyncCommandStatusCapacity: 128}
			if tracked {
				opts.LevelDBDirtyTracker = NewLevelDBDirtyTracker()
				opts.SlowCommandThreshold = time.Nanosecond
			}
			h := NewMonitoringHandler(newTestTrie(t), opts)
			ttl := int64(3600)
			req := CacheCommandRequest{Command: "SET", Key: "key", Value: "value"}
			if n == 0 {
				req.TTLSeconds = &ttl
			} else if n > 0 {
				req = CacheCommandRequest{Command: "BATCH", Key: "outer"}
				for i := 0; i < n; i++ {
					req.Batch = append(req.Batch, CacheCommandRequest{Command: "SET", Key: strconv.Itoa(i), Value: "v", TTLSeconds: &ttl})
				}
			}
			var keys [128]string
			for i := range keys {
				keys[i] = strconv.Itoa(i)
			}
			calls := 0
			run := func() {
				req.IdempotencyKey = keys[calls]
				calls++
				_, sub, err := h.admitAsyncCommand(req)
				if err != nil || sub == nil {
					t.Fatalf("admission: %v", err)
				}
				if resp, err := sub.Wait(nil); err != nil || !resp.OK {
					t.Fatalf("completion: %+v %v", resp, err)
				}
			}
			allocs := testing.AllocsPerRun(50, run)
			if n == -1 && allocs > 10 {
				t.Errorf("tracked=%t: plain async receipt used %.0f allocations", tracked, allocs)
			}
			if n == 64 && allocs > 100 {
				t.Errorf("tracked=%t: async batch receipt used %.0f allocations", tracked, allocs)
			}
			if n == 64 && allocs > 21 {
				t.Errorf("tracked=%t: 64-write async admission used %.0f allocations", tracked, allocs)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 50 {
				run()
			}
			runtime.ReadMemStats(&after)
			if err := j.Close(); err != nil || len(h.asyncCommands) != calls || j.Sequence() != uint64(calls) {
				t.Fatalf("close %v receipts %d sequence %d", err, len(h.asyncCommands), j.Sequence())
			}
			t.Logf("tracked=%t n=%d allocations %.0f bytes %d", tracked, n, allocs, (after.TotalAlloc-before.TotalAlloc)/50)
		}
	}
}

func TestCommandJournalSubmissionAllocations(t *testing.T) {
	for _, mode := range []string{"sync", "keyed", "duplicate", "rejected", "prepared", "async", "asynckeyed", "asyncduplicate"} {
		for _, n := range []int{64, 4096} {
			j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
				Format: CommandJournalFormatBinary, GroupCommitMaxBatch: n, IdempotencyCapacity: 256,
			})
			if err != nil {
				t.Fatal(err)
			}
			j.syncHook = func() error { return nil }
			trie := newTestTrie(t)
			req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
			var keys [128]string
			for i := range keys {
				keys[i] = strconv.Itoa(i)
			}
			calls := 0
			run := func() {
				switch mode {
				case "keyed", "asynckeyed":
					req.IdempotencyKey = keys[calls]
				case "duplicate", "asyncduplicate":
					req.IdempotencyKey = "same"
				case "rejected":
					req.Command = "SETINT"
				case "prepared":
					req.Command = "INTERNALDEL"
				}
				calls++
				var resp CacheCommandResponse
				switch mode {
				case "async", "asynckeyed", "asyncduplicate":
					s, err := j.SubmitAsyncCommand(trie, req)
					if err != nil {
						t.Fatal(err)
					}
					resp, err = s.Wait(nil)
					if err != nil {
						t.Fatal(err)
					}
				case "prepared":
					resp = j.executePreparedInternalReplicationCommand(trie, req, nil)
				default:
					resp = j.ExecuteCommand(trie, req)
				}
				if resp.OK != (mode != "rejected") {
					t.Fatalf("%s: unexpected response %+v", mode, resp)
				}
			}
			allocs := testing.AllocsPerRun(50, run)
			if mode == "sync" && n == 64 && allocs > 4 {
				t.Errorf("synchronous group submission used %.0f allocations", allocs)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 50 {
				run()
			}
			runtime.ReadMemStats(&after)
			want := uint64(calls)
			switch mode {
			case "duplicate", "asyncduplicate":
				want = 1
			case "rejected":
				want = 0
			}
			if err := j.Close(); err != nil || j.Sequence() != want {
				t.Fatalf("%s: close %v sequence %d want %d", mode, err, j.Sequence(), want)
			}
			t.Logf("mode=%s n=%d allocations %.0f bytes %d", mode, n, allocs, (after.TotalAlloc-before.TotalAlloc)/50)
		}
	}
}

func TestCommandJournalWorkerAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 0, []string{"immediate", "timed"}, []int{2, 16, 64, 65, 256, 257, 1024, 1025})
}

func TestCommandJournalWorkerQueuedAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"pairs", "partial", "timedpartial"}, []int{256, 257, 1024, 4096})
}

func TestCommandJournalWorkerRollbackAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"immediate", "timed", "pairs", "switchpairs", "partial", "timedpartial"},
		[]int{1024, 1025, 2049, 4096})
}

func TestCommandJournalWorkerLoneAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"lone", "timedlone", "lonekey", "twojobs", "full",
		"partial", "timedpartial", "pairs"}, []int{256, 257, 1024, 4096})
}

func TestCommandJournalWorkerShortAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"short3", "short4", "short5", "short6", "short7", "short8",
		"short9", "timed8", "aliases8", "aliases9"}, []int{256, 257, 1024, 4096})
}

func TestCommandJournalWorkerTwoAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"twokeys", "twosame", "timedtwo"}, []int{256, 257, 1024, 4096})
}

func TestCommandJournalWorkerKeyedAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{
		"keyed", "pairs", "first", "middle", "last", "dense", "plain", "alternating",
		"ends", "eight", "nine", "suffix", "aliases", "repeat", "tail", "switch",
		"trailing", "split", "plainstart", "bookends",
		"shorthead", "nearmiss", "interleaved",
		"three", "early", "four",
		"five", "six", "seven", "cycleeight", "latechange", "mixedcycle",
	}, []int{8, 9, 16, 64, 256, 257})
}

func TestCommandJournalPairPrefixAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"pairs", "halfpairs", "switchpairs", "keyed"},
		[]int{256, 257, 511, 512, 513, 1024, 1025})
}

func TestCommandJournalPairPrefixLargeAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"pairs", "halfpairs", "switchpairs", "keyed"},
		[]int{2048, 2049, 4096, 4097})
}

func TestCommandJournalPairTailAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"pairtail8", "pairtail9", "pairtail256", "pairtail257",
		"pairtail512", "pairtail513", "pairtail1024", "pairtail1025", "pairtail2048", "pairtail2049",
		"pairs", "keyed"}, []int{4352})
}

func TestCommandJournalShortRunAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"run3", "run4", "run5", "run6", "run7", "run8",
		"runmixed", "pairs", "keyed"}, []int{769, 4097})
}

func TestCommandJournalLongRunAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"run9", "run16", "run64", "runshift", "repeat", "tail", "run8"},
		[]int{576, 4096, 4097})
}

func TestCommandJournalQueuedTransitions(t *testing.T) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	j.syncHook = func() error { return nil }
	trie := newTestTrie(t)
	// Keep one job queued until the last group. Call the worker's group
	// handler directly to control batch boundaries without timer noise.
	queue := make(chan *commandJournalJob, 1)
	for _, mode := range []string{"unique", "pairs", "cycle", "grow", "finalpairs", "finalcycle", "finalunique", "tiny"} {
		for _, n := range []int{64, 128, 256, 257} {
			var groups [][]*commandJournalJob
			results := make(chan CacheCommandResponse, 4*n)
			want := 0
			sizes := []int{n, n / 4, n / 2, n}
			switch mode {
			case "finalpairs", "finalcycle", "finalunique":
				sizes = sizes[:2]
			case "tiny":
				sizes = []int{n, 2}
			}
			for round, size := range sizes {
				jobs := make([]*commandJournalJob, size)
				distinct := size
				if round == 1 || round == 2 || (round == 3 && mode == "grow") {
					switch mode {
					case "pairs", "grow", "finalpairs", "tiny":
						distinct = (size + 1) / 2
					case "cycle", "finalcycle":
						distinct = 4
					}
				}
				want += distinct
				for i := range jobs {
					pos := i % distinct
					if distinct < size && mode != "cycle" && mode != "finalcycle" {
						pos = i / 2
					}
					req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value", IdempotencyKey: strconv.Itoa(round*n + pos)}
					check, err := newCommandIdempotencyCheck(req)
					if err != nil {
						t.Fatal(err)
					}
					jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: results}
				}
				groups = append(groups, jobs)
			}
			run := func() {
				clear(j.idempotency.entries)
				j.idempotency.order = j.idempotency.order[:0]
				j.idempotency.orderIndex = 0
				j.groupCommitJobs = queue
				queue <- groups[len(groups)-1][0]
				seq := j.Sequence()
				for i, jobs := range groups {
					if i == len(groups)-1 {
						<-queue
					}
					j.processGroupCommit(jobs)
					if i == 0 && n <= 256 && (int(j.groupCommitEntryHint) != n || j.groupCommitEntries != nil) {
						t.Fatal("expected a capacity hint without entry storage")
					}
					if i == 1 && len(groups) > 2 && mode != "unique" && n <= 256 && cap(j.groupCommitEntries) != n {
						t.Fatal("lost the previous queued capacity")
					}
					for range jobs {
						if len(results) == 0 || !(<-results).OK {
							t.Fatal("missing or failed response")
						}
					}
					if len(results) != 0 || cap(j.groupCommitEntries) > 256 {
						t.Fatal("unexpected response count or entry capacity")
					}
				}
				j.groupCommitJobs = nil
				if j.Sequence() != seq+uint64(want) || j.groupCommitEntries != nil || j.groupCommitEntryHint != 0 {
					t.Fatal("unexpected sequence or retained entries after drain")
				}
			}
			allocs := testing.AllocsPerRun(10, run)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 10 {
				run()
			}
			runtime.ReadMemStats(&after)
			t.Logf("mode=%s n=%d allocations %.0f bytes %d", mode, n, allocs, (after.TotalAlloc-before.TotalAlloc)/10)
		}
	}
}

func TestCommandJournalDenseSparseAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"sparse128", "sparse129", "sparse256", "sparse257"},
		[]int{257, 512, 1024, 1025})
}

func TestCommandJournalLargeSparseAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"eight", "nine", "sparse256", "sparse257", "sparse2048", "sparse2049", "keyed"},
		[]int{2049, 4096})
}

func TestCommandJournalBoundAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"tail", "trailing", "bookends", "endeight", "cycleeight", "keyed"},
		[]int{257, 512, 1024, 2048})
}

func TestCommandJournalPlainPrefixAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"front8", "front129", "front256", "front257", "front512", "front513"},
		[]int{1024, 2048, 2049})
}

func TestCommandJournalGapTailAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"mixed8", "mixed129", "mixed256", "mixed257", "mixed512", "mixed513"},
		[]int{1024, 2048, 2049})
}

func TestCommandJournalDenseGapAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"sparse256", "sparse257", "sparse512", "sparse513"},
		[]int{1024, 1536, 2048, 2049})
	testJournalWorkerAllocations(t, 4096, []string{"sparse1024", "sparse1025"},
		[]int{1536, 2048, 2049})
}

func TestCommandJournalDenseExtendedAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"keyed", "pairs", "dense", "alternating", "nine", "sparse129", "sparse256", "sparse257"},
		[]int{1025, 2047, 2048, 2049})
}

func TestCommandJournalDenseLargeAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"keyed", "pairs", "dense", "alternating", "nine", "eight", "suffix", "aliases"},
		[]int{511, 512, 513, 1023, 1024, 1025})
}

func TestCommandJournalDenseAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"keyed", "pairs", "dense", "alternating"},
		[]int{10, 15, 17, 31, 63, 65, 127, 128, 129, 255, 258, 320})
}

func TestCommandJournalPlainTailAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"plainone", "plainhalf", "plainextra", "plaingap"},
		[]int{9, 10, 17, 18, 33, 64, 255, 256, 257})
}

func TestCommandJournalFinalKeyAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{"endtwo", "endseven", "endeight"},
		[]int{9, 15, 17, 25, 31, 64, 255, 256, 257})
}

func TestCommandJournalPeriodicAllocations(t *testing.T) {
	testJournalWorkerAllocations(t, 4096, []string{
		"interleaved", "three", "four", "five", "six", "seven", "cycleeight", "mixedcycle", "cachedcycle",
	}, []int{15, 17, 31, 32, 33, 63, 65, 66, 127, 128, 129, 130, 255, 258})
}

func testJournalWorkerAllocations(t *testing.T, capacity int, modes []string, sizes []int) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	j.syncHook = func() error { return nil }
	j.nextSequence = 100000
	trie := newTestTrie(t)
	req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
	for _, mode := range modes {
		width := map[string]int{
			"three": 3, "early": 3, "four": 4, "five": 5, "six": 6,
			"seven": 7, "cycleeight": 8, "latechange": 4, "mixedcycle": 4,
			"endtwo": 2, "endseven": 7, "endeight": 8,
		}[mode]
		j.groupCommitWindow = 0
		if mode == "timed" || mode == "timedpartial" || mode == "timedlone" || mode == "timed8" || mode == "timedtwo" {
			j.groupCommitWindow = time.Hour
		}
		for _, n := range sizes {
			j.groupCommitMaxBatch = n
			const batches = 8
			count := batches*n + 1
			switch mode {
			case "lone", "timedlone", "lonekey":
				count = 1
			case "twojobs", "twokeys", "twosame", "timedtwo":
				count = 2
			case "short3", "short4", "short5", "short6", "short7", "short8", "short9", "timed8", "aliases8", "aliases9":
				count = int(mode[len(mode)-1] - '0')
			case "full":
				count = n
			case "partial", "timedpartial":
				count = 2*n - 1
			}
			results := make(chan CacheCommandResponse, count)
			jobs := make([]*commandJournalJob, count)
			want := count
			for i := range jobs {
				r := req
				switch mode {
				case "front8", "front129", "front256", "front257", "front512", "front513":
					keys, err := strconv.Atoi(mode[5:])
					if err != nil {
						t.Fatal(err)
					}
					plain := n - keys
					start, end := plain/2, n-plain/4
					if pos := i % n; (pos >= start && pos < start+8) || (pos >= end-keys+8 && pos < end) {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "mixed8", "mixed129", "mixed256", "mixed257", "mixed512", "mixed513":
					keys, err := strconv.Atoi(mode[5:])
					if err != nil {
						t.Fatal(err)
					}
					end := n - (n-keys)/2
					if pos := i % n; pos < 8 || (pos >= end-keys+8 && pos < end) {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "sparse128", "sparse129", "sparse256", "sparse257", "sparse512", "sparse513", "sparse1024", "sparse1025", "sparse2048", "sparse2049":
					// Eight leading keys and a keyed suffix after a plain gap.
					keys, err := strconv.Atoi(mode[6:])
					if err != nil {
						t.Fatal(err)
					}
					if i%n < 8 || i%n >= n-keys+8 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "plainone", "plainhalf", "plainextra", "plaingap":
					pos, end := i%n, n/2
					if mode == "plainone" {
						end = n - 1
					}
					if pos >= end && !(mode == "plaingap" && pos == n-1) {
						break
					}
					r.IdempotencyKey = strconv.Itoa(i)
					if pos >= 4 && pos < end && !(mode == "plainextra" && pos == end-1) {
						r.IdempotencyKey = strconv.Itoa(i - pos + pos%4)
						want--
					}
				case "cachedcycle":
					// Three positions recur across groups. Only the first key is fresh.
					pos := i % n
					if pos%4 == 0 {
						r.IdempotencyKey = strconv.Itoa(i / n)
					} else {
						r.IdempotencyKey = "shared" + strconv.Itoa(pos%4)
					}
					if pos >= 4 || (i >= n && pos > 0) {
						want--
					}
				case "three", "early", "four", "five", "six", "seven", "cycleeight", "latechange", "mixedcycle", "endtwo", "endseven", "endeight":
					pos := i % n
					r.IdempotencyKey = strconv.Itoa(i)
					newFinal := mode == "latechange" || mode == "endtwo" || mode == "endseven" || mode == "endeight"
					if (newFinal && pos == n-1) || (mode == "mixedcycle" && i/n%2 == 1) {
						break
					}
					if pos >= width && (mode != "early" || pos < 12) {
						r.IdempotencyKey = strconv.Itoa(i - pos + pos%width)
						want--
					}
				case "shorthead", "nearmiss", "interleaved":
					pos := i % n
					second := pos == 2 || (mode == "nearmiss" && pos == n-1)
					if mode == "interleaved" {
						second = pos%2 == 1
					}
					r.IdempotencyKey = strconv.Itoa(i / n * n)
					if second {
						r.IdempotencyKey += "b"
					}
					if pos > 0 && !(second && (pos == 1 || pos == 2)) {
						want--
					}
				case "trailing", "split", "plainstart", "bookends":
					pos := i % n
					if mode == "plainstart" && pos < n/2 {
						break
					}
					origin := pos
					if pos >= n/2 {
						origin = n / 2
					}
					if (mode == "split" && pos < n/2) || (mode == "bookends" && (pos < n/4 || pos >= n/2)) {
						origin = 0
					}
					r.IdempotencyKey = strconv.Itoa(i - pos + origin)
					if origin != pos {
						want--
					}
				case "repeat", "tail", "switch":
					r.IdempotencyKey = strconv.Itoa(i)
					if i%n != 0 && (mode == "repeat" || (mode == "tail" && i%n < n/2) || (mode == "switch" && i/n%2 == 0)) {
						r.IdempotencyKey = strconv.Itoa(i / n * n)
						want--
					}
				case "suffix", "aliases":
					if i%n < 8 || i%n >= n/2 {
						r.IdempotencyKey = strconv.Itoa(i)
						if mode == "aliases" && i%n >= 8 {
							r.IdempotencyKey = strconv.Itoa(i / n * n)
							want--
						}
					}
				case "ends", "eight", "nine":
					// Leave a gap before the last key whenever space permits.
					prefix := 1
					if mode == "eight" {
						prefix = 7
					} else if mode == "nine" {
						prefix = 8
					}
					if i%n < prefix || i%n == n-1 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "first":
					if i%n == 0 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "middle":
					if i%n == n/2 || i == count-1 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "dense":
					if i%n < n*7/8 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "alternating":
					if i/n%2 == 0 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				case "aliases8", "aliases9":
					r.IdempotencyKey = strconv.Itoa(i % 2)
					if i >= 2 {
						want--
					}
				case "twosame":
					r.IdempotencyKey = "same"
					if i != 0 {
						want--
					}
				case "keyed", "lonekey", "twokeys":
					r.IdempotencyKey = strconv.Itoa(i)
				case "pairtail8", "pairtail9", "pairtail256", "pairtail257", "pairtail512", "pairtail513",
					"pairtail1024", "pairtail1025", "pairtail2048", "pairtail2049":
					pairs, err := strconv.Atoi(mode[len("pairtail"):])
					if err != nil {
						t.Fatal(err)
					}
					if pos := i % n; pos < 2*pairs {
						r.IdempotencyKey = strconv.Itoa(i - pos%2)
						want -= pos % 2
					}
				case "run3", "run4", "run5", "run6", "run7", "run8", "runmixed",
					"run9", "run16", "run64", "runshift":
					pos := i % n
					offset := 0
					switch mode {
					case "runshift":
						// A single-key group leaves a reusable slice for the next group.
						offset = pos
						if i/n%2 != 0 {
							offset %= 16
						}
					case "runmixed":
						// Repeat runs of three, five and eight jobs.
						offset = pos % 16
						if offset >= 8 {
							offset -= 8
						} else if offset >= 3 {
							offset -= 3
						}
					default:
						runWidth, err := strconv.Atoi(mode[3:])
						if err != nil {
							t.Fatal(err)
						}
						offset = pos % runWidth
					}
					r.IdempotencyKey = strconv.Itoa(i - offset)
					if offset != 0 {
						want--
					}
				case "pairs", "halfpairs", "switchpairs":
					if (mode == "halfpairs" && i%n >= n/2) || (mode == "switchpairs" && i/n%2 != 0) {
						r.IdempotencyKey = strconv.Itoa(i)
						break
					}
					r.IdempotencyKey = strconv.Itoa(i/n*n + i%n/2)
					if i%n%2 == 1 {
						want--
					}
				case "last":
					if i%n == n-1 || i == count-1 {
						r.IdempotencyKey = strconv.Itoa(i)
					}
				}
				check, err := newCommandIdempotencyCheck(r)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: r, journalRequest: r, idempotency: check, result: results}
			}
			run := func() {
				if capacity > 0 {
					clear(j.idempotency.entries)
					j.idempotency.order = j.idempotency.order[:0]
					j.idempotency.orderIndex = 0
				}
				// Close the prefilled queue so the final group drains without waiting.
				j.groupCommitDone = make(chan struct{})
				j.groupCommitJobs = make(chan *commandJournalJob, count)
				for _, job := range jobs {
					j.groupCommitJobs <- job
				}
				close(j.groupCommitJobs)
				seq := j.Sequence()
				j.runGroupCommit()
				j.groupCommitJobs = nil
				if len(results) != count || j.Sequence() != seq+uint64(want) {
					t.Fatal("worker did not drain the queue")
				}
				for range count {
					if resp := <-results; !resp.OK {
						t.Fatal(resp.Message)
					}
				}
			}
			allocs := testing.AllocsPerRun(10, run)
			switch mode {
			case "interleaved", "three", "four", "five", "six", "seven", "cycleeight":
				if n == 256 && allocs > float64(8*max(width, 2)+24) {
					t.Errorf("unexpected allocations for %s keys at size %d: %.0f", mode, n, allocs)
				}
			case "first", "middle", "ends", "eight", "repeat", "plainstart":
				if n <= 256 && allocs > 20 {
					t.Errorf("unexpected allocations for %s keys at size %d: %.0f", mode, n, allocs)
				}
			case "split":
				if n >= 64 && n <= 256 && allocs > 20 {
					t.Errorf("unexpected allocations for split runs at size %d: %.0f", n, allocs)
				}
			}
			if capacity == 0 && (n == 64 || n == 65 || n == 256) && allocs > 20 {
				t.Errorf("unexpected allocation growth across %s worker batches", mode)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 10 {
				run()
			}
			runtime.ReadMemStats(&after)
			bytesPerDrain := (after.TotalAlloc - before.TotalAlloc) / 10
			if (mode == "lone" || mode == "twokeys") && n == 4096 && bytesPerDrain >= 4096 {
				t.Errorf("%s allocated %d bytes per drain with a 4096-job limit", mode, bytesPerDrain)
			}
			t.Logf("mode=%s n=%d allocations %.0f bytes %d", mode, n, allocs, bytesPerDrain)
		}
	}
}

func TestCommandJournalLargeAliasGaps(t *testing.T) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	j.syncHook = func() error { return nil }
	j.nextSequence = 100000
	trie := newTestTrie(t)
	for _, n := range []int{16, 64, 128, 256, 512, 1024, 2048} {
		for _, gap := range []int{1, 2, 3, 4, 7, 8, 9, 15, 16, 31, 32, 63, 64, 127, 128, 144, 255, 256, 257, 287, 288, 320, 384, 512, 576, 768, 1024} {
			if gap+2 >= n {
				continue
			}
			jobs := make([]*commandJournalJob, n)
			for i := range jobs {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: "shared"}
				if i == gap+1 {
					req.IdempotencyKey = "gap"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
			}
			run := func() {
				clear(j.idempotency.entries)
				j.idempotency.order = j.idempotency.order[:0]
				j.idempotency.orderIndex = 0
				seq, value := j.Sequence(), trie.GetCounter("counter")
				j.processGroupCommit(jobs)
				for _, job := range jobs {
					if resp := <-job.result; !resp.OK {
						t.Fatal(resp.Message)
					}
				}
				if j.Sequence() != seq+2 || trie.GetCounter("counter") != value+2 {
					t.Fatal("expected two committed increments")
				}
			}
			allocs := testing.AllocsPerRun(10, run)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 10 {
				run()
			}
			runtime.ReadMemStats(&after)
			t.Logf("jobs=%d gap=%d allocations=%.0f bytes=%d", n, gap, allocs, (after.TotalAlloc-before.TotalAlloc)/10)
			if n == 64 && gap == 8 && strconv.IntSize == 64 && allocs > 7 {
				t.Error("unexpected allocation growth after eight interrupted aliases")
			}
			if n == 2048 && gap == 1 && strconv.IntSize == 64 && allocs > 8 {
				t.Error("unexpected allocation growth after a single interrupted alias")
			}
			if n == 2048 && gap == 512 && strconv.IntSize == 64 && allocs > 17 {
				t.Error("unexpected allocation growth after a long duplicate run")
			}
		}
	}
}

func TestCommandJournalSizeBufferAllocations(t *testing.T) {
	for _, mode := range []string{
		"group", "keyed", "direct", "compact", "retry", "keyed-retry", "first", "last",
		"tail", "committed", "prefix", "pairs", "triples", "shared", "alternating", "runs",
	} {
		retry := mode == "retry" || mode == "keyed-retry"
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: 512})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.syncHook = func() error { return nil }
		j.nextSequence = 100000
		trie := newTestTrie(t)
		for _, n := range []int{1, 16, 64, 65, 66, 130, 131, 256} {
			jobs := make([]*commandJournalJob, n)
			records := make([]CommandJournalRecord, n)
			compact := make([]compactCommandJournalRecord, n)
			for i := range records {
				req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
				if retry && (i == 0 || i == n/2) {
					req.Command = "SETINT" // Reject the non-numeric value.
				}
				if mode == "keyed" || mode == "keyed-retry" || mode == "committed" ||
					(mode == "prefix" && i < n-1) ||
					(mode == "first" && i == 0) || (mode == "last" && i == n-1) || (mode == "tail" && i >= n/2) {
					req.IdempotencyKey = strconv.Itoa(i)
				} else if mode == "pairs" {
					req.IdempotencyKey = strconv.Itoa(i / 2)
				} else if mode == "triples" {
					req.IdempotencyKey = strconv.Itoa(i / 3)
				} else if mode == "shared" {
					req.IdempotencyKey = "shared"
				} else if mode == "alternating" {
					req.IdempotencyKey = strconv.Itoa(i % 2)
				} else if mode == "runs" {
					req.IdempotencyKey = strconv.Itoa((i / 4) % 2)
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
				records[i].Request = req
				compact[i] = compactCommandJournalRecord{Key: "counter", Value: "42", Command: compactCommandJournalSetCounter}
			}
			run := func() {
				switch mode {
				case "direct":
					if applied, resp := j.executeJournalRecordsBatch(trie, records); !resp.OK || applied != n {
						t.Fatal(resp.Message)
					}
				case "compact":
					if applied, resp := j.executeCompactJournalRecordsBatch(trie, compact); !resp.OK || applied != n {
						t.Fatal(resp.Message)
					}
				default:
					if mode != "committed" && mode != "prefix" {
						clear(j.idempotency.entries)
						j.idempotency.order = j.idempotency.order[:0]
						j.idempotency.orderIndex = 0
					}
					j.processGroupCommit(jobs)
					for i, job := range jobs {
						rejected := retry && (i == 0 || i == n/2)
						if resp := <-job.result; resp.OK == rejected {
							t.Fatal(resp.Message)
						}
					}
				}
			}
			allocs := testing.AllocsPerRun(25, run)
			if n == 16 || n == 64 || n == 256 {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				for range 20 {
					run()
				}
				runtime.ReadMemStats(&after)
				t.Logf("mode=%s n=%d bytes %d", mode, n, (after.TotalAlloc-before.TotalAlloc)/20)
			}
			t.Logf("mode=%s n=%d allocations %.0f", mode, n, allocs)
			if (mode == "pairs" || mode == "triples" || mode == "shared") && n == 256 && allocs > 10 {
				t.Errorf("unexpected allocation growth for %s journal requests", mode)
			}
			if mode == "direct" && n == 16 && allocs > 2 {
				t.Error("unexpected small batch allocation")
			}
		}
	}
}

func TestCommandJournalBatchCheckStorageAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, capacity := range []int{0, 64} {
			j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: capacity})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			j.syncHook = func() error { return nil }
			j.nextSequence = 100000
			trie := newTestTrie(t)
			for _, n := range []int{1, 16, 256} {
				layouts := []string{"none", "last"}
				if capacity > 0 && n > 1 {
					layouts = []string{"none", "first", "middle", "last", "dense"}
				}
				var firstBytes uint64
				for _, layout := range layouts {
					records := make([]CommandJournalRecord, n)
					for i := range records {
						records[i].Request = CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
						if layout == "dense" || (layout == "first" && i == 0) ||
							(layout == "middle" && i == n/2) || (layout == "last" && i == n-1) {
							records[i].Request.IdempotencyKey = strconv.Itoa(1000 + i)
						}
					}
					run := func() {
						if applied, resp := j.executeJournalRecordsBatch(trie, records); !resp.OK || applied != n {
							t.Fatalf("applied %d: %v", applied, resp.Message)
						}
					}
					allocs := testing.AllocsPerRun(20, run)
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					for range 20 {
						run()
					}
					runtime.ReadMemStats(&after)
					heap := (after.TotalAlloc - before.TotalAlloc) / 20
					t.Logf("%s capacity=%d n=%d layout=%s allocations %.0f bytes %d", format, capacity, n, layout, allocs, heap)
					if layout == "first" {
						firstBytes = heap
					}
					if format == CommandJournalFormatBinary && n == 256 && capacity > 0 && layout == "last" && heap >= firstBytes*3/4 {
						t.Error("late key retained too much check storage")
					}
					if format == CommandJournalFormatBinary && n == 16 && (capacity == 0 || layout == "none") && allocs > 3 {
						t.Error("unexpected unkeyed batch allocation")
					}
				}
			}
		}
	}
}

func TestCommandJournalGroupedFingerprintAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 64})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.syncHook = func() error { return nil }
		trie := newTestTrie(t)
		j.nextSequence = 10000
		for _, n := range []int{1, 16} {
			var unkeyed [2]float64
			for keyed := 0; keyed <= n; keyed += max(1, n/2) {
				jobs := make([]*commandJournalJob, n)
				records := make([]CommandJournalRecord, n)
				for i := range jobs {
					req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
					if i < keyed {
						req.IdempotencyKey = string(rune('a' + i))
					}
					check, err := newCommandIdempotencyCheck(req)
					if err != nil {
						t.Fatal(err)
					}
					jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
					records[i].Request = req
				}
				for arm, group := range []bool{true, false} {
					allocs := testing.AllocsPerRun(25, func() {
						clear(j.idempotency.entries)
						j.idempotency.order = j.idempotency.order[:0]
						j.idempotency.orderIndex = 0
						if group {
							j.mu.Lock()
							j.processIdempotentGroupCommitLocked(jobs, len(jobs), nil, nil)
							j.mu.Unlock()
							for _, job := range jobs {
								if resp := <-job.result; !resp.OK {
									t.Fatal(resp.Message)
								}
							}
						} else if applied, resp := j.executeJournalRecordsBatch(trie, records); !resp.OK || applied != n {
							t.Fatal(resp.Message)
						}
					})
					t.Logf("%s group=%t n=%d keyed=%d allocations %.0f", format, group, n, keyed, allocs)
					if keyed == 0 {
						unkeyed[arm] = allocs
					} else if n == 16 && keyed == n {
						// Record batches also construct checks (two allocations per
						// key). Allow noise below the cost of copying all 16 keys.
						limit := [...]float64{8, 40}[arm]
						if allocs-unkeyed[arm] > limit {
							t.Errorf("keyed batch added %.0f allocations, limit %.0f", allocs-unkeyed[arm], limit)
						}
					}
				}
			}
		}
	}
}

func TestCommandJournalFingerprintAppendAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.mu.Lock()
		defer j.mu.Unlock()
		// Keep sequence widths fixed across both arms and all inputs.
		j.nextSequence = 1000
		for _, fp := range [][]byte{nil, {}, make([]byte, commandIdempotencyFingerprintSize)} {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
			if len(fp) != 0 {
				req.IdempotencyKey = "retry"
			}
			before := testing.AllocsPerRun(100, func() {
				seq, err := j.nextAppendSequenceLocked()
				if err != nil {
					t.Fatal(err)
				}
				entry := commandJournalEntry{Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: append([]byte(nil), fp...)}
				data, err := marshalCommandJournalEntry(entry, format)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := j.encryptor.WriteRecord(j.file, data); err != nil || n != len(data) {
					t.Fatalf("control write: %d bytes, %v", n, err)
				}
				j.markAppendedLocked(seq)
			})
			after := testing.AllocsPerRun(100, func() {
				if _, err := j.writeWithoutSyncLockedWithIdempotency(req, fp); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("%s nil=%t size=%d allocations %.0f to %.0f", format, fp == nil, len(fp), before, after)
			if after > before || (len(fp) != 0 && after >= before) {
				t.Errorf("%s unexpected allocation count", format)
			}
		}
	}
}
