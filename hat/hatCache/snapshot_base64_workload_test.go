package hatCache

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type snapshotBase64Workload struct {
	name    string
	encoded string
	want    error
}

func snapshotBase64Workloads() []snapshotBase64Workload {
	data := make([]byte, 48*1024)
	for i := range data {
		data[i] = byte(i*37 + i/251)
	}
	encode := base64.StdEncoding.EncodeToString
	large := encode(data)
	return []snapshotBase64Workload{
		{"empty", "", nil},
		{"small", encode(data[:31]), nil},
		{"padded", encode(data[:767]), nil},
		{"boundary", encode(data[:768]), nil},
		{"cross", encode(data[:769]), nil},
		{"newline", large[:1023] + "\r\n" + large[1023:], nil},
		{"large", large, nil},
		{"corrupt", large[:len(large)-2] + "!A", base64.CorruptInputError(1022)},
		{"truncated", large[:len(large)-1], io.ErrUnexpectedEOF},
	}
}

func (w snapshotBase64Workload) metadataJSON() []byte {
	return []byte(fmt.Sprintf(`{"version":1,"journal_sequence":42,"entries":[{"key":"a","type":"counter","counter":7},{"key":"v","type":"bytes","bytes":%q}]}`, w.encoded))
}

func (w snapshotBase64Workload) metadataFile(t testing.TB) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snapshot.json")
	if err := os.WriteFile(path, w.metadataJSON(), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (w snapshotBase64Workload) sequence() uint64 {
	if w.want != nil {
		return 0
	}
	return 42
}

func TestSnapshotBase64Inputs(t *testing.T) {
	var manifest strings.Builder
	for _, w := range snapshotBase64Workloads() {
		data := w.metadataJSON()
		fmt.Fprintf(&manifest, "validate/%s %d %x %T %v\n", w.name, len(w.encoded), sha256.Sum256([]byte(w.encoded)), w.want, w.want)
		fmt.Fprintf(&manifest, "metadata/%s %d %x %d %T %v\n", w.name, len(data), sha256.Sum256(data), w.sequence(), w.want, w.want)
		t.Run(w.name, func(t *testing.T) {
			if err := snapshotBase64Reference(w.encoded); err != w.want {
				t.Fatalf("reference returned %T %v, want %T %v", err, err, w.want, w.want)
			}
			if err := validateBase64String(w.encoded); err != w.want {
				t.Fatalf("validator returned %T %v, want %T %v", err, err, w.want, w.want)
			}
			path := w.metadataFile(t)
			meta, err := ReadSnapshotMetadata(path)
			if err != w.want || meta.JournalSequence != w.sequence() {
				t.Fatalf("metadata returned %+v, %T %v, want sequence %d, %T %v", meta, err, err, w.sequence(), w.want, w.want)
			}
		})
	}
	if t.Failed() {
		return
	}
	const expected = "d34fcd12279cb1418e24e202ba4b49c20a9135ceb304688d92cedf2fad4d4b17"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(manifest.String()))); got != expected {
		t.Fatalf("unexpected Base64 workload digest %s", got)
	}
	for _, line := range strings.Split(strings.TrimSuffix(manifest.String(), "\n"), "\n") {
		t.Logf("base64-input %s", line)
	}
}

func BenchmarkSnapshotBase64(b *testing.B) {
	for _, w := range snapshotBase64Workloads() {
		b.Run("validate/"+w.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := validateBase64String(w.encoded); err != w.want {
					b.Fatalf("unexpected validation error %v", err)
				}
			}
		})
		b.Run("metadata/"+w.name, func(b *testing.B) {
			path := w.metadataFile(b)
			want := w.sequence()
			b.ReportAllocs()
			for b.Loop() {
				meta, err := ReadSnapshotMetadata(path)
				if err != w.want || meta.JournalSequence != want {
					b.Fatalf("unexpected metadata %+v, error %v", meta, err)
				}
			}
		})
	}
}
