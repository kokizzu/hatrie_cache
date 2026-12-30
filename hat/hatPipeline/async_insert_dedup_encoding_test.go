package hatPipeline

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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

func TestAsyncInsertDedupReplaySources(t *testing.T) {
	for _, sources := range []int{1, 2, 3, 64} {
		var wire []byte
		var want []AsyncInsertDedupRecord
		for i := 0; i < 64; i++ {
			r := dedupEncodingFixture(16)
			r.Source = fmt.Sprintf("source-%02d", i%sources)
			r.ID = fmt.Sprintf("insert-%02d", i)
			r.ExpiresAt = r.ExpiresAt.UTC()
			frame, err := encodeAsyncInsertDedupFrame(r)
			if err != nil {
				t.Fatal(err)
			}
			wire = append(wire, frame...)
			want = append(want, r)
		}
		var got []AsyncInsertDedupRecord
		n := testing.AllocsPerRun(100, func() {
			var err error
			got, err = decodeAsyncInsertDedupFrames(wire)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("sources=%d replay mismatch: %v", sources, err)
			}
		})
		clear(wire)
		if !slices.Equal(got, want) {
			t.Fatal("decoded identities alias the ledger")
		}
		limit := 1 + len(want)*2
		if sources <= 2 {
			limit = 1 + len(want) + sources
		}
		t.Logf("sources=%d allocations=%g", sources, n)
		if n > float64(limit) {
			t.Errorf("sources=%d allocations=%g limit=%d", sources, n, limit)
		}
	}
}

func TestAsyncInsertDedupReplaySourceValidation(t *testing.T) {
	r := dedupEncodingFixture(8)
	frame, err := encodeAsyncInsertDedupFrame(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"sssssss\xff", "        ", " ssssss "} {
		next := bytes.Clone(frame)
		copy(next[9:17], source)
		end := len(next) - 4
		binary.LittleEndian.PutUint32(next[end:], crc32.Checksum(next[8:end], asyncInsertDedupCRCTable))
		rows, err := decodeAsyncInsertDedupFrames(append(bytes.Clone(frame), next...))
		if source == " ssssss " {
			if err != nil || len(rows) != 2 || rows[0].Source != r.Source || rows[1].Source != "ssssss" {
				t.Fatalf("normalization: %v %v", rows, err)
			}
		} else if !errors.Is(err, ErrAsyncInsertDedupCorrupt) || rows != nil {
			t.Fatalf("invalid source %q: %v %v", source, rows, err)
		}
	}
}

func TestAsyncInsertDedupReplayCapacity(t *testing.T) {
	for _, tc := range []struct {
		count int
		sizes []int
	}{
		{0, nil}, {1, []int{512}}, {64, []int{1}}, {64, []int{512}},
		{1024, []int{1, 127, 128, 256, 512}}, {1025, []int{1}}, {4097, []int{1}},
	} {
		var wire []byte
		var want []AsyncInsertDedupRecord
		stringAllocs := 0
		for i := 0; i < tc.count; i++ {
			n := tc.sizes[i%len(tc.sizes)]
			r := dedupEncodingFixture(n)
			r.ExpiresAt = time.Unix(int64(i), 0).UTC()
			frame, err := encodeAsyncInsertDedupFrame(r)
			if err != nil {
				t.Fatal(err)
			}
			wire = append(wire, frame...)
			want = append(want, r)
			if n > 1 {
				stringAllocs += 2
			}
		}
		var got []AsyncInsertDedupRecord
		allocs := testing.AllocsPerRun(10, func() {
			var err error
			got, err = decodeAsyncInsertDedupFrames(wire)
			if err != nil || got == nil || !slices.Equal(got, want) {
				t.Fatalf("count=%d replay mismatch: %v", tc.count, err)
			}
		})
		clear(wire)
		if !slices.Equal(got, want) {
			t.Fatal("replay retained input storage")
		}
		t.Logf("count=%d sizes=%v capacity=%d allocations=%g", tc.count, tc.sizes, cap(got), allocs)
		if tc.count <= 1024 && (cap(got) != tc.count || allocs > float64(stringAllocs+min(tc.count, 1))) {
			t.Errorf("count=%d excess replay storage", tc.count)
		}
		if tc.count > 1024 {
			var previous []AsyncInsertDedupRecord
			for _, r := range want {
				previous = append(previous, r)
			}
			if cap(got) > cap(previous) {
				t.Errorf("count=%d increased capacity from %d to %d", tc.count, cap(previous), cap(got))
			}
		}
	}
}

func TestAsyncInsertDedupReplayTailErrors(t *testing.T) {
	frame, err := encodeAsyncInsertDedupFrame(dedupEncodingFixture(128))
	if err != nil {
		t.Fatal(err)
	}
	prefix := bytes.Repeat(frame, 32)
	bad := bytes.Clone(frame)
	bad[len(bad)-1] ^= 1
	invalid := bytes.Clone(frame)
	invalid[8] = 0
	binary.LittleEndian.PutUint32(invalid[len(invalid)-4:], crc32.Checksum(invalid[8:len(invalid)-4], asyncInsertDedupCRCTable))
	for _, tail := range [][]byte{frame[:7], frame[:len(frame)-1], bad, []byte("bad!12345678")} {
		if rows, err := decodeAsyncInsertDedupFrames(append(prefix, tail...)); rows != nil || err != ErrAsyncInsertDedupCorrupt {
			t.Fatalf("tail length %d: rows=%d err=%v", len(tail), len(rows), err)
		}
	}
	// A later truncated header must not mask an earlier invalid record.
	want := ErrAsyncInsertDedupCorrupt.Error() + ": " + ErrAsyncInsertDedupInvalid.Error()
	if rows, err := decodeAsyncInsertDedupFrames(append(append(prefix, invalid...), 0)); rows != nil || err == nil || err.Error() != want {
		t.Fatalf("error precedence: rows=%d err=%v", len(rows), err)
	}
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
