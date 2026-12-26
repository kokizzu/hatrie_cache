package hatCache

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func rpd151Entry(sequence uint64) commandJournalEntry {
	return commandJournalEntry{Version: commandJournalVersion, Sequence: sequence,
		Request: CacheCommandRequest{Command: "SETSTR", Key: "k", Value: "v"}}
}

func rpd151Encode(t *testing.T, entry commandJournalEntry, format CommandJournalFormat) []byte {
	t.Helper()
	data, err := marshalCommandJournalEntry(entry, format)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRPD151CompactionRewritesRetainedFrames(t *testing.T) {
	first := rpd151Encode(t, rpd151Entry(1), CommandJournalFormatJSON)
	second := rpd151Encode(t, rpd151Entry(2), CommandJournalFormatBinary)
	n := len(commandJournalBinaryMagic)
	if second[n] >= 128 {
		t.Fatal("fixture requires a one-byte payload length")
	}
	// Valid nonminimal size, followed by a complete JSON record and a torn frame.
	source := append(first, second[:n]...)
	source = append(source, second[n]|128, 0)
	source = append(source, second[n+1:]...)
	source = append(source, rpd151Encode(t, rpd151Entry(3), CommandJournalFormatJSON)...)
	source = append(source, second[:len(second)-1]...)
	checkpoint := commandJournalEntry{Version: commandJournalVersion, Sequence: 1, Checkpoint: true}
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "journal")
		if err := os.WriteFile(path, source, 0600); err != nil {
			t.Fatal(err)
		}
		if err := writeCommandJournalCompactedWithFormat(path, 1, format); err != nil {
			t.Fatal(err)
		}
		var want []byte
		for _, entry := range []commandJournalEntry{checkpoint, rpd151Entry(2), rpd151Entry(3)} {
			want = append(want, rpd151Encode(t, entry, format)...)
		}
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("format %v: got %x, want %x, err %v", format, got, want, err)
		}
	}
}

func TestRPD152JournalScanBoundaries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	first := rpd151Encode(t, rpd151Entry(1), CommandJournalFormatBinary)
	second := rpd151Encode(t, rpd151Entry(2), CommandJournalFormatBinary)
	prefix := append(first, second...)
	write := func(data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for cut := 0; cut < len(second); cut++ {
		write(prefix[:len(first)+cut])
		calls := 0
		valid, err := scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
			calls++
			return nil
		})
		if err != nil || calls != 1 || valid != int64(len(first)) {
			t.Fatalf("cut %d: valid=%d calls=%d err=%v", cut, valid, calls, err)
		}
	}
	write(prefix)
	stop := errors.New("stop at second record")
	valid, err := scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
		if entry.Sequence == 2 {
			return stop
		}
		return nil
	})
	if err != stop || valid != int64(len(first)) {
		t.Fatalf("visitor rejection: valid=%d err=%v", valid, err)
	}
	// A hard failure after output has begun must leave the old journal intact.
	for _, suffix := range [][]byte{first, []byte("bad json\n"), append(make([]byte, 32), '\n')} {
		input := append(prefix, suffix...)
		write(input)
		calls := 0
		valid, err = scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
			calls++
			return nil
		})
		if err == nil || calls != 2 || valid != 0 {
			t.Fatalf("invalid suffix %x: valid=%d calls=%d err=%v", suffix, valid, calls, err)
		}
		if err := writeCommandJournalCompactedWithFormat(path, 1, CommandJournalFormatBinary); err == nil {
			t.Fatal("compaction accepted invalid suffix")
		}
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, input) {
			t.Fatalf("journal changed after failure: %v", err)
		}
	}
}
