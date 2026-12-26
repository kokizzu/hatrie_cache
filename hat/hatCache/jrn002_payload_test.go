package hatCache

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Retain whole callback results so that later files can expose accidental
// reuse of the preceding file's fingerprint or dynamic request storage.
func TestJRN002RetainedEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	if err := os.MkdirAll(commandJournalSegmentDir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	var want []commandJournalEntry
	write := func(format CommandJournalFormat, request CacheCommandRequest, mark byte, active bool) {
		t.Helper()
		seq := uint64(len(want) + 1)
		entry := commandJournalEntry{Version: commandJournalVersion, Sequence: seq, Request: request}
		if mark != 0 {
			entry.IdempotencyFingerprint = bytes.Repeat([]byte{mark}, commandIdempotencyFingerprintSize)
		}
		data, err := marshalCommandJournalEntry(entry, format)
		if err != nil {
			t.Fatal(err)
		}
		if seq > 1 {
			checkpoint, err := marshalCommandJournalEntry(commandJournalEntry{
				Version: commandJournalVersion, Sequence: seq - 1, Checkpoint: true,
			}, format)
			if err != nil {
				t.Fatal(err)
			}
			data = append(checkpoint, data...)
		}
		file := path
		if !active {
			file = commandJournalSegmentPath(path, seq, seq)
		}
		if err := os.WriteFile(file, data, 0o600); err != nil {
			t.Fatal(err)
		}
		want = append(want, entry)
	}
	for _, mark := range []byte{'a', 'b'} {
		write(CommandJournalFormatBinary, CacheCommandRequest{
			Command: "SETSTR", Key: string(mark), Value: strings.Repeat(string(mark), 256),
			IdempotencyKey: "write-" + string(mark),
		}, mark, false)
	}
	write(CommandJournalFormatBinary, CacheCommandRequest{
		Command: "PUTMAP", Key: "nested", Pairs: Map{"items": Slice{"red", "blue"}},
	}, 0, false)
	write(CommandJournalFormatJSON, CacheCommandRequest{Command: "SETSTR", Key: "legacy", Value: "json"}, 0, false)
	write(CommandJournalFormatBinary, CacheCommandRequest{
		Command: "SETSTR", Key: "large", Value: strings.Repeat("x", maxCommandJournalReusablePayloadBufferBytes+1),
	}, 0, false)
	write(CommandJournalFormatBinary, CacheCommandRequest{Command: "SETSTR", Key: "last", Value: "active"}, 0, true)
	var got []commandJournalEntry
	if _, err := scanCommandJournalSet(path, true, func(entry commandJournalEntry) error {
		got = append(got, entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("retained %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].IdempotencyFingerprint, want[i].IdempotencyFingerprint) {
			t.Fatalf("record %d fingerprint overwritten by later file", i+1)
		}
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("retained record %d differs", i+1)
		}
	}
}

// Use the unchanged CP4302 workload so the only experimental variable
// is the lifetime of the payload buffer.
func BenchmarkJRN002Payload(b *testing.B) {
	BenchmarkJRN001Scan(b)
}
