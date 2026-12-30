package hatDataStructure

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"os"
	"slices"
	"strings"
	"testing"
)

type bloomWireCase struct {
	name string
	bits uint64
}

func bloomWireCases() []bloomWireCase {
	return []bloomWireCase{
		{"lazy-max", MaxBloomFilterBits}, {"allocated-zero", 129},
		{"one-word", 64}, {"partial", 65}, {"two-words", 128}, {"three-words", 192},
		{"four-words", 256}, {"five-words", 320},
		{"before-block", 95 * 64}, {"block", 96 * 64}, {"after-block", 97 * 64},
		{"large", 1 << 18}, {"large-tail", 1<<20 + 1},
	}
}

func (tc bloomWireCase) fixture(t testing.TB) (BloomFilter, BloomFilterSnapshot) {
	t.Helper()
	filter, err := NewBloomFilterWithShape(tc.bits, MaxBloomFilterHashes)
	if err != nil {
		t.Fatal(err)
	}
	if tc.name != "lazy-max" {
		filter.words = make([]uint64, (tc.bits+63)/64)
		if tc.name != "allocated-zero" {
			for i := range filter.words {
				filter.words[i] = 0x0123456789abcdef ^ uint64(i)
			}
			if tail := tc.bits % 64; tail != 0 {
				filter.words[len(filter.words)-1] = (uint64(1) << tail) - 1
			}
			filter.insertions = ^uint64(0)
		}
	}
	// Emit each little-endian byte independently of the writer's packing loop.
	var encoded strings.Builder
	stream := base64.NewEncoder(base64.StdEncoding, &encoded)
	var chunk [8]byte
	for _, word := range filter.words {
		for i := range chunk {
			chunk[i] = byte(word >> (8 * i))
		}
		if _, err := stream.Write(chunk[:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	return filter, BloomFilterSnapshot{
		BitCount: tc.bits, HashCount: MaxBloomFilterHashes, Insertions: filter.insertions, Bits: encoded.String(),
	}
}

func TestBloomFilterSnapshotBenchmarkInputs(t *testing.T) {
	names := strings.Fields("lazy-max allocated-zero one-word partial two-words three-words four-words five-words before-block block after-block large large-tail")
	cases := bloomWireCases()
	if len(cases) != len(names) {
		t.Fatalf("got %d cases, want %d", len(cases), len(names))
	}
	for i, tc := range cases {
		if tc.name != names[i] {
			t.Fatalf("case %d got %s, want %s", i, tc.name, names[i])
		}
		filter, want := tc.fixture(t)
		words := slices.Clone(filter.words)
		raw := make([]byte, 0, 8*len(words))
		for _, word := range words {
			raw = binary.LittleEndian.AppendUint64(raw, word)
		}
		var got BloomFilterSnapshot
		for j := range 7 {
			got = filter.Snapshot()
			if got != want || !slices.Equal(words, filter.words) {
				t.Fatalf("%s snapshot %d changed input or output", tc.name, j)
			}
		}
		t.Logf("bloom-input %s 7 %d %d/%d %x %x", tc.name, got.BitCount, got.HashCount, got.Insertions,
			sha256.Sum256(raw), sha256.Sum256([]byte(got.Bits)))
	}
}

func BenchmarkBloomFilterSnapshot(b *testing.B) {
	for _, tc := range bloomWireCases() {
		b.Run(tc.name, func(b *testing.B) {
			filter, want := tc.fixture(b)
			if filter.Snapshot() != want {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			var got BloomFilterSnapshot
			for b.Loop() {
				got = filter.Snapshot()
			}
			if got != want {
				b.Fatal("snapshot mismatch")
			}
		})
	}
}

func TestBloomFilterSnapshotWire(t *testing.T) {
	if (BloomFilter{}).Snapshot() != (BloomFilterSnapshot{}) {
		t.Fatal("zero value changed")
	}
	for _, tc := range bloomWireCases() {
		t.Run(tc.name, func(t *testing.T) {
			filter, want := tc.fixture(t)
			words := slices.Clone(filter.words)
			got := filter.Snapshot()
			token := (TokenBloomFilter{bloom: filter}).Snapshot()
			if got != want || token != want || !slices.Equal(words, filter.words) {
				t.Fatal("metadata, padded bytes or source words differ")
			}
			if os.Getenv("HATRIE_BLOOM_SNAPSHOT_HEAP") == "1" {
				var results [10]BloomFilterSnapshot
				checkSnapshotHeapBatch(t, "bloom", tc.name, filter.Snapshot, want, results[:])
				if !slices.Equal(words, filter.words) {
					t.Fatal("heap samples changed source words")
				}
			}
			if len(words) != 0 {
				filter.words[0] ^= 1
			}
			if got != want || token != want {
				t.Fatal("snapshot changed after source mutation")
			}
			restored, err := NewBloomFilterFromSnapshot(got)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "allocated-zero" {
				words = nil
			}
			if restored.BitCount() != tc.bits || restored.HashCount() != want.HashCount ||
				restored.Insertions() != want.Insertions || !slices.Equal(restored.words, words) {
				t.Fatal("restore changed filter state")
			}
		})
	}
}
