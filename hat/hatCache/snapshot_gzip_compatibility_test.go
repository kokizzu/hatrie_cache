package hatCache

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type snapshotGzipCompatibilityErrorWriter struct {
	err error
}

func (writer snapshotGzipCompatibilityErrorWriter) Write([]byte) (int, error) {
	return 0, writer.err
}

// TestSnapshotGzipBestBinaryCompatibility pins the decoded payload, restore,
// manifest, and output-error behavior needed by a future gzip writer change.
func TestSnapshotGzipBestBinaryCompatibility(t *testing.T) {
	trie := newTestTrie(t)
	defer trie.Destroy()

	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()

	largeValue := strings.Repeat("snapshot-parallel-gzip-payload/", 257)
	for _, request := range []CacheCommandRequest{
		{Command: "SETSTR", Key: "alpha", Value: "first"},
		{Command: "SETSTR", Key: "large", Value: largeValue},
	} {
		if response := journal.ExecuteCommand(trie, request); !response.OK {
			t.Fatalf("ExecuteCommand(%q) response = %#v, want ok", request.Key, response)
		}
	}

	var binarySnapshot bytes.Buffer
	binaryMetadata, err := journal.WriteSnapshotWithFormat(trie, &binarySnapshot, SnapshotFormatBinary)
	if err != nil {
		t.Fatalf("WriteSnapshotWithFormat(binary) error = %v", err)
	}
	var gzipSnapshot bytes.Buffer
	gzipMetadata, err := journal.WriteSnapshotWithFormat(trie, &gzipSnapshot, SnapshotFormatGzipBestBinary)
	if err != nil {
		t.Fatalf("WriteSnapshotWithFormat(gzip-best-binary) error = %v", err)
	}
	if binaryMetadata.JournalSequence != journal.Sequence() || gzipMetadata.JournalSequence != binaryMetadata.JournalSequence {
		t.Fatalf("snapshot sequences = binary %d, gzip %d, journal %d; want one matching checkpoint", binaryMetadata.JournalSequence, gzipMetadata.JournalSequence, journal.Sequence())
	}

	gzipReader, err := gzip.NewReader(bytes.NewReader(gzipSnapshot.Bytes()))
	if err != nil {
		t.Fatalf("gzip.NewReader() error = %v", err)
	}
	decodedPayload, readErr := io.ReadAll(gzipReader)
	closeErr := gzipReader.Close()
	if readErr != nil {
		t.Fatalf("reading standard gzip stream error = %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("closing standard gzip reader error = %v", closeErr)
	}
	if !bytes.Equal(decodedPayload, binarySnapshot.Bytes()) {
		t.Fatalf("decoded gzip payload differs from binary snapshot: got %d bytes, want %d", len(decodedPayload), binarySnapshot.Len())
	}

	var manifestSnapshot bytes.Buffer
	manifest, err := journal.WriteSnapshotWithManifest(trie, &manifestSnapshot, SnapshotFormatGzipBestBinary)
	if err != nil {
		t.Fatalf("WriteSnapshotWithManifest(gzip-best-binary) error = %v", err)
	}
	wantDigest := sha256.Sum256(manifestSnapshot.Bytes())
	if manifest.JournalSequence != journal.Sequence() || manifest.Format != SnapshotFormatGzipBestBinary {
		t.Fatalf("manifest checkpoint/format = %d/%q, want %d/%q", manifest.JournalSequence, manifest.Format, journal.Sequence(), SnapshotFormatGzipBestBinary)
	}
	if manifest.SizeBytes != int64(manifestSnapshot.Len()) || manifest.SHA256 != hex.EncodeToString(wantDigest[:]) {
		t.Fatalf("manifest size/digest = %d/%q, want %d/%q", manifest.SizeBytes, manifest.SHA256, manifestSnapshot.Len(), hex.EncodeToString(wantDigest[:]))
	}

	manifestPath := filepath.Join(t.TempDir(), "snapshot.gz")
	if err := os.WriteFile(manifestPath, manifestSnapshot.Bytes(), 0o600); err != nil {
		t.Fatalf("WriteFile(snapshot) error = %v", err)
	}
	if err := VerifySnapshotManifest(manifestPath, manifest); err != nil {
		t.Fatalf("VerifySnapshotManifest() error = %v", err)
	}
	restored := newTestTrie(t)
	defer restored.Destroy()
	restoredMetadata, err := restored.LoadSnapshotWithMetadata(manifestPath)
	if err != nil {
		t.Fatalf("LoadSnapshotWithMetadata() error = %v", err)
	}
	if restoredMetadata.JournalSequence != journal.Sequence() || restored.GetString("alpha") != "first" || restored.GetString("large") != largeValue {
		t.Fatalf("restored checkpoint/values = %d/%q/%d bytes, want %d/first/%d bytes", restoredMetadata.JournalSequence, restored.GetString("alpha"), len(restored.GetString("large")), journal.Sequence(), len(largeValue))
	}

	writeErr := errors.New("snapshot gzip output sentinel")
	if _, err := journal.WriteSnapshotWithFormat(trie, snapshotGzipCompatibilityErrorWriter{err: writeErr}, SnapshotFormatGzipBestBinary); !errors.Is(err, writeErr) {
		t.Fatalf("WriteSnapshotWithFormat(error writer) error = %v, want %v", err, writeErr)
	}
}
