package hatCache

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Freeze the original read size. Streaming corruption offsets are chunk-relative.
func snapshotBase64Reference(encoded string) error {
	decoder := base64.NewDecoder(base64.StdEncoding, strings.NewReader(encoded))
	var buf [32 * 1024]byte
	for {
		if _, err := decoder.Read(buf[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// A larger internal refill in a future Go decoder could change which
// quartet follows padding in the same read, even on a valid first chunk.
func TestSnapshotBase64ChunkBoundary(t *testing.T) {
	for _, suffix := range []string{"YQ==Yg==", "YQ==\r\nYg==", "AAAAAA!A", "A\r\nAAAAAA!", "AAAAAA"} {
		s := strings.Repeat("A", 1020) + suffix
		old := base64.NewDecoder(base64.StdEncoding, strings.NewReader(s))
		trial := base64.NewDecoder(base64.StdEncoding, strings.NewReader(s))
		var large [32 * 1024]byte
		var small [768]byte
		for {
			n, err := old.Read(large[:])
			m, got := trial.Read(small[:])
			if n != m || err != got || string(large[:n]) != string(small[:m]) {
				t.Fatalf("suffix=%q read %d, %v instead of %d, %v", suffix, m, got, n, err)
			}
			if err != nil {
				break
			}
			if n == 0 {
				t.Fatal("decoder made no progress")
			}
		}
	}
}

func TestSnapshotBase64Validation(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 4, 1020, 1021, 1022, 1023, 1024, 1025, 2047, 2048, 32768, 65536} {
		for _, suffix := range []string{"", "A", "AA", "AAA", "AA==", "AAA=", "AB==", "!", "A!AA", "AA==AAAA", "\r\nAA==", "\nA\rA==", "\r\n!AAA"} {
			s := strings.Repeat("A", n) + suffix
			want := snapshotBase64Reference(s)
			entry := snapshotEntry{Key: "v", Type: "bytes", Bytes: s}
			if got := validateSnapshotEntryFields(entry, true); got != want {
				t.Fatalf("n=%d suffix=%q got %T %v, want %T %v", n, suffix, got, got, want, want)
			}
		}
	}
}

func TestSnapshotBase64Allocations(t *testing.T) {
	for _, n := range []int{0, 4, 1024, 1028, 65536} {
		s := strings.Repeat("A", n)
		measure := func(validate func(string) error) float64 {
			return testing.AllocsPerRun(50, func() {
				if err := validate(s); err != nil {
					t.Fatal(err)
				}
			})
		}
		want, got := measure(snapshotBase64Reference), measure(validateBase64String)
		if got > want {
			t.Fatalf("bytes=%d allocation growth from %v to %v", n, want, got)
		}
		t.Logf("bytes=%d allocs=%.0f", n, got)
	}
}

func TestSnapshotBase64Metadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")
	for _, s := range []string{"", "YQ==", "Y\r\nQ==", "A", "!!!!", strings.Repeat("A", 1024) + "AA!A"} {
		for _, duplicate := range []bool{false, true} {
			first := ""
			want := snapshotBase64Reference(s)
			if duplicate {
				first = `{"key":"v","type":"counter"},`
				if want == nil {
					want = errSnapshotDuplicateActiveKey
				}
			}
			data := fmt.Sprintf(`{"version":1,"journal_sequence":42,"entries":[%s{"key":"v","type":"bytes","bytes":%q}]}`, first, s)
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			meta, err := ReadSnapshotMetadata(path)
			var seq uint64
			if want == nil {
				seq = 42
			}
			if err != want || meta.JournalSequence != seq {
				t.Fatalf("len=%d duplicate=%v got %v %T %v, want %d %T %v", len(s), duplicate, meta, err, err, seq, want, want)
			}
		}
	}
}
