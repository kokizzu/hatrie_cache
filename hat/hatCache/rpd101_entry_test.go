package hatCache

import (
	"bytes"
	"encoding/binary"
	"os"
	"runtime"
	"strings"
	"testing"
)

var rpd101EntryCases = []string{
	"scalarRecord", "scalarPayload", "scalarReuse",
	"structuredRecord", "structuredPayload", "structuredReuse",
}

// Keep fixture creation and the independent buffered oracle outside the encoder.
func rpd101EntryPlan(t testing.TB, name string) (func() ([]byte, error), func([]byte, error)) {
	t.Helper()
	entry := benchmarkCommandJournalEntry()
	if strings.HasPrefix(name, "structured") {
		entry = benchmarkCommandJournalStructuredEntry()
	}
	want, err := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
	if err != nil {
		t.Fatal(err)
	}
	var dst []byte
	var encode func() ([]byte, error)
	switch {
	case strings.HasSuffix(name, "Record"):
		encode = func() ([]byte, error) { return marshalCommandJournalEntryBinary(entry) }
	case strings.HasSuffix(name, "Payload"):
		body := want[len(commandJournalBinaryMagic):]
		size, n := binary.Uvarint(body)
		if n <= 0 || size != uint64(len(body)-n) {
			t.Fatal("invalid buffered record length")
		}
		want = body[n:]
		encode = func() ([]byte, error) { return marshalCommandJournalEntryBinaryPayload(entry) }
	case strings.HasSuffix(name, "Reuse"):
		const prefix = "journal-segment-prefix"
		dst = make([]byte, len(prefix), len(prefix)+len(want))
		copy(dst, prefix)
		want = append([]byte(prefix), want...)
		encode = func() ([]byte, error) { return appendCommandJournalEntryBinary(dst, entry) }
	default:
		t.Fatal("unknown journal entry workload")
	}
	check := func(got []byte, err error) {
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("entry differs from buffered encoder, err=%v", err)
		}
		if dst != nil && &got[0] != &dst[0] {
			t.Fatal("exact capacity append replaced destination")
		}
	}
	return encode, check
}

func BenchmarkRPD101Entry(b *testing.B) {
	for _, name := range rpd101EntryCases {
		b.Run(name, func(b *testing.B) {
			encode, check := rpd101EntryPlan(b, name)
			check(encode())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				rpd101Response, err = encode()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			check(rpd101Response, nil)
			rpd101Response = nil
		})
	}
}

func TestRPD101Entry(t *testing.T) {
	for _, name := range rpd101EntryCases {
		t.Run(name, func(t *testing.T) {
			encode, check := rpd101EntryPlan(t, name)
			check(encode())
			check(encode())
			if os.Getenv("RPD101_ENTRY_COST") != "1" {
				return
			}
			if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" {
				t.Fatal("need one P with automatic GC disabled")
			}
			var before, after runtime.MemStats
			var allocated, count uint64
			for i := range 8 {
				runtime.ReadMemStats(&before)
				got, err := encode()
				runtime.ReadMemStats(&after)
				check(got, err)
				size, objects := after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs
				if after.NumGC != before.NumGC || i > 0 && (size != allocated || objects != count) {
					t.Fatalf("unstable sample %d: %d/%d vs %d/%d", i, size, objects, allocated, count)
				}
				allocated, count = size, objects
			}
			t.Logf("entry-cost %s %d %d", name, allocated, count)
		})
	}
}
