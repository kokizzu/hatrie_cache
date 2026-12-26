package hatCache

import (
	"path/filepath"
	"strconv"
	"testing"
)

var journalScanCases = []struct {
	name     string
	archives int
}{
	{"active", 0}, {"one", 1}, {"many", 32}, {"late", 32},
	{"zstd", 4}, {"replay", 8}, {"progress", 8}, {"recovery", 8},
}

// Create real rotations outside measurement. Recovery includes opening,
// replaying into a fresh trie and closing the journal on every invocation.
func journalScanWorkload(tb testing.TB, name string, archives int) func() {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "commands.journal")
	opts := CommandJournalOptions{
		Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1,
		SegmentMaxBytes: 1, RetainedSegments: 64,
	}
	if name == "zstd" {
		opts.SegmentCompression = CommandJournalSegmentCompressionZstd
	}
	open := func() *CommandJournal {
		j, err := OpenCommandJournalWithOptions(path, opts)
		if err != nil {
			tb.Fatal(err)
		}
		return j
	}
	closeJournal := func(j *CommandJournal) {
		if err := j.Close(); err != nil {
			tb.Fatal(err)
		}
	}
	keys := make([]string, archives+1)
	func() {
		writer := open()
		defer closeJournal(writer)
		src := CreateHatTrie()
		defer src.Destroy()
		for i := range keys {
			keys[i] = "row" + strconv.Itoa(i)
			if r := writer.ExecuteCommand(src, CacheCommandRequest{Command: "SETSTR", Key: keys[i], Value: keys[i]}); !r.OK {
				tb.Fatalf("write %d: %#v", i, r)
			}
		}
	}()
	if segments, err := listCommandJournalSegments(path); err != nil || len(segments) != archives {
		tb.Fatalf("archives = %d, %v, want %d", len(segments), err, archives)
	}
	last := uint64(len(keys))
	var journal *CommandJournal
	if name != "recovery" {
		journal = open()
		tb.Cleanup(func() { closeJournal(journal) })
	}
	if name == "replay" || name == "progress" || name == "recovery" {
		return func() {
			j := journal
			if j == nil {
				j = open()
				defer closeJournal(j)
			}
			dst := CreateHatTrie()
			defer dst.Destroy()
			replay := j.ReplayThrough
			if name == "progress" {
				replay = j.ReplayWithProgress
			}
			if seq, err := replay(dst, 0, 0); err != nil || seq != last {
				tb.Fatalf("replay = %d, %v", seq, err)
			}
			for _, key := range keys {
				if dst.GetString(key) != key {
					tb.Fatalf("missing replay value for %q", key)
				}
			}
		}
	}
	after, limit := 0, 0
	if name == "late" {
		after, limit = archives-1, 1
	}
	count := len(keys) - after
	if limit > 0 {
		count = limit
	}
	return func() {
		page, err := journal.Tail(uint64(after), limit)
		if err != nil || page.LastSequence != last || page.CompactedThrough != 0 || page.Limit != limit ||
			page.HasMore != (after+count < len(keys)) || len(page.Entries) != count {
			tb.Fatalf("tail = %#v, %v", page, err)
		}
		for i, entry := range page.Entries {
			key := keys[after+i]
			if entry.Sequence != uint64(after+i+1) || entry.Request.Command != "SETSTR" || entry.Request.Key != key || entry.Request.Value != key {
				tb.Fatalf("record %d = %#v", i, entry)
			}
		}
	}
}

func TestJRN001Scan(t *testing.T) {
	for _, tc := range journalScanCases {
		t.Run(tc.name, func(t *testing.T) {
			run := journalScanWorkload(t, tc.name, tc.archives)
			t.Logf("JRN001 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkJRN001Scan(b *testing.B) {
	for _, tc := range journalScanCases {
		b.Run(tc.name, func(b *testing.B) {
			run := journalScanWorkload(b, tc.name, tc.archives)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
		})
	}
}
