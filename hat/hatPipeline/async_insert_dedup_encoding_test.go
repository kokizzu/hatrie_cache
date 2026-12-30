package hatPipeline

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func dedupEncodingFixture(n int) AsyncInsertDedupRecord {
	r := AsyncInsertDedupRecord{Source: strings.Repeat("s", min(n, 256)), ID: strings.Repeat("i", n), ExpiresAt: time.Unix(-123, 456).In(time.FixedZone("offset", 3600))}
	for i := range r.Digest {
		r.Digest[i] = byte(i)
	}
	return r
}

func TestAsyncInsertDedupCompactFrames(t *testing.T) {
	ctx := context.Background()
	var records, want []AsyncInsertDedupRecord
	var wire []byte
	for i := 0; i < 64; i++ {
		n := []int{1, 127, 128, 256, 512}[i%5]
		r := dedupEncodingFixture(n)
		r.ID = string(rune('A'+i%26)) + r.ID[1:]
		r.Digest[0] = byte(i)
		frame, err := encodeAsyncInsertDedupFrame(r)
		if err != nil {
			t.Fatal(err)
		}
		wire = append(wire, frame...)
		r.ExpiresAt = r.ExpiresAt.UTC()
		want = append(want, r)
		r.Source = " " + r.Source + "\t"
		records = append(records, r)
	}
	path := filepath.Join(t.TempDir(), "ledger")
	store, err := NewAsyncInsertDedupFileStore(AsyncInsertDedupFileStoreOptions{Path: path, MaxBytes: len(wire)})
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(5, func() {
		if err := store.Compact(ctx, records); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("64 records, %d bytes: %g allocations", len(wire), allocs)
	if allocs >= 64 {
		t.Errorf("expected fewer allocations than records, got %g", allocs)
	}
	check := func() {
		t.Helper()
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, wire) {
			t.Fatalf("compacted bytes changed: %v", err)
		}
		if got, err := store.Load(ctx); err != nil || !slices.Equal(got, want) {
			t.Fatalf("replay mismatch: %v", err)
		}
	}
	check()
	invalid := append(slices.Clone(records), AsyncInsertDedupRecord{})
	if err := store.Compact(ctx, invalid); err != ErrAsyncInsertDedupInvalid {
		t.Fatalf("invalid next record at exact limit: %v", err)
	}
	check()
	small, err := NewAsyncInsertDedupFileStore(AsyncInsertDedupFileStoreOptions{Path: path, MaxBytes: len(wire) - 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := small.Compact(ctx, invalid); err != ErrAsyncInsertDedupFileTooLarge {
		t.Fatalf("overflow before invalid record: %v", err)
	}
	check()
	if err := store.Compact(ctx, nil); err != nil {
		t.Fatal(err)
	}
	wire, want = nil, nil
	check()
}

func TestAsyncInsertDedupFrameExactEncoding(t *testing.T) {
	for _, n := range []int{1, 127, 128, 256, 512} {
		r := dedupEncodingFixture(n)
		var body bytes.Buffer
		var length [10]byte
		k := binary.PutUvarint(length[:], uint64(len(r.Source)))
		body.Write(length[:k])
		body.WriteString(r.Source)
		k = binary.PutUvarint(length[:], uint64(len(r.ID)))
		body.Write(length[:k])
		body.WriteString(r.ID)
		if err := binary.Write(&body, binary.LittleEndian, r.ExpiresAt.UnixNano()); err != nil {
			t.Fatal(err)
		}
		body.Write(r.Digest[:])
		var expected bytes.Buffer
		expected.WriteString("HAD1")
		if err := binary.Write(&expected, binary.LittleEndian, uint32(body.Len())); err != nil {
			t.Fatal(err)
		}
		expected.Write(body.Bytes())
		if err := binary.Write(&expected, binary.LittleEndian, crc32.Checksum(body.Bytes(), crc32.MakeTable(crc32.Castagnoli))); err != nil {
			t.Fatal(err)
		}
		got, err := encodeAsyncInsertDedupFrame(r)
		if err != nil || !bytes.Equal(got, expected.Bytes()) {
			t.Fatalf("length %d mismatch: %v", n, err)
		}
		padded := r
		padded.Source = " " + r.Source + "\t"
		padded.ID = "\n" + r.ID + " "
		other, err := encodeAsyncInsertDedupFrame(padded)
		if err != nil || !bytes.Equal(other, got) {
			t.Fatalf("normalization length %d: %v", n, err)
		}
		replayed, err := decodeAsyncInsertDedupFrames(got)
		r.ExpiresAt = r.ExpiresAt.UTC()
		if err != nil || len(replayed) != 1 || replayed[0] != r {
			t.Fatalf("replay length %d: %v", n, err)
		}
		got[0] = 0
		if other[0] != 'H' {
			t.Fatal("output buffers alias")
		}
	}
	for _, r := range []AsyncInsertDedupRecord{{}, {Source: "s", ID: "i"}, {Source: "\xff", ID: "i", ExpiresAt: time.Now()}, dedupEncodingFixture(513)} {
		if got, err := encodeAsyncInsertDedupFrame(r); got != nil || err != ErrAsyncInsertDedupInvalid {
			t.Fatalf("invalid record: %x/%v", got, err)
		}
	}
}

func TestAsyncInsertDedupFrameSingleAllocation(t *testing.T) {
	for _, n := range []int{1, 127, 128, 256, 512} {
		r := dedupEncodingFixture(n)
		got := testing.AllocsPerRun(100, func() {
			if _, err := encodeAsyncInsertDedupFrame(r); err != nil {
				t.Fatal(err)
			}
		})
		if got > 1 {
			t.Errorf("length=%d allocations=%g want <=1", n, got)
		}
	}
}

func BenchmarkDedupFrameEncoding(b *testing.B) {
	for _, n := range []int{1, 128, 512} {
		r := dedupEncodingFixture(n)
		b.Run(r.ID[:1]+strings.Repeat("x", n/128), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := encodeAsyncInsertDedupFrame(r); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
