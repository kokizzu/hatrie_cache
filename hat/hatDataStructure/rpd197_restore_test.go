package hatDataStructure

import (
	"encoding/base64"
	"reflect"
	"testing"
)

var rpd197Cases = []struct {
	name string
	bits uint64
}{
	{"small", 64}, {"partial", 65}, {"medium", 8192}, {"large", 262144},
	{"empty", 64}, {"zero", 8192}, {"invalid", 64}, {"validate", 8192},
}

func rpd197Input(name string, bits uint64) BloomFilterSnapshot {
	s := BloomFilterSnapshot{BitCount: bits, HashCount: 3}
	if name == "empty" {
		return s
	}
	raw := make([]byte, BloomFilterWordCount(bits)*8)
	if name != "zero" {
		raw[0] = 1
		raw[(bits-1)/8] |= 1 << ((bits - 1) % 8)
		s.Insertions = 1
	}
	s.Bits = base64.StdEncoding.EncodeToString(raw)
	if name == "invalid" {
		s.Bits = "!" + s.Bits[1:]
	}
	return s
}

func TestRPD197Restore(t *testing.T) {
	for _, tc := range rpd197Cases {
		t.Run(tc.name, func(t *testing.T) {
			s := rpd197Input(tc.name, tc.bits)
			got, err := NewBloomFilterFromSnapshot(s)
			if !reflect.DeepEqual(err, ValidateBloomFilterSnapshot(s)) {
				t.Fatalf("restore and validation differ: %v", err)
			}
			if tc.name == "invalid" {
				if err != base64.CorruptInputError(0) {
					t.Fatal(err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				want := s
				if s.Insertions == 0 {
					want.Bits = ""
					if got.RawWords() != nil {
						t.Fatal("empty snapshot retained words")
					}
				}
				if got.Snapshot() != want {
					t.Fatal("snapshot changed")
				}
				other, err := NewBloomFilterFromSnapshot(s)
				if err != nil {
					t.Fatal(err)
				}
				if words := got.RawWords(); len(words) > 0 {
					words[0] ^= 1
				}
				if other.Snapshot() != want {
					t.Fatal("restored words alias")
				}
			}
			allocs := testing.AllocsPerRun(5, func() {
				if tc.name == "validate" {
					_ = ValidateBloomFilterSnapshot(s)
				} else {
					_, _ = NewBloomFilterFromSnapshot(s)
				}
			})
			t.Logf("RPD197 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestRPD197Errors(t *testing.T) {
	for _, tc := range []struct {
		s    BloomFilterSnapshot
		want string
	}{
		{BloomFilterSnapshot{Bits: "!"}, "invalid bloom filter bit count"},
		{BloomFilterSnapshot{BitCount: 64, Bits: "!"}, "invalid bloom filter hash count"},
		{BloomFilterSnapshot{64, 1, 0, "!"}, "invalid base64 encoding"},
		{BloomFilterSnapshot{64, 1, 1, ""}, "empty bloom filter bitset has insertions"},
		{BloomFilterSnapshot{64, 1, 1, "!!!!"}, "invalid bloom filter bitset length"},
		{BloomFilterSnapshot{65, 1, 0, "AAAAAAAAAAACAAAAAAAAAA=="}, "bloom filter bitset has unused bits set"},
		{BloomFilterSnapshot{64, 1, 0, "AQAAAAAAAAA="}, "empty bloom filter snapshot has set bits"},
		{BloomFilterSnapshot{64, 1, 1, "AAAAAAAAAAA="}, "populated bloom filter snapshot has no set bits"},
	} {
		got, err := NewBloomFilterFromSnapshot(tc.s)
		if err == nil || err.Error() != "hatriecache: "+tc.want || !reflect.DeepEqual(got, BloomFilter{}) ||
			!reflect.DeepEqual(err, ValidateBloomFilterSnapshot(tc.s)) {
			t.Fatalf("%+v: got %+v, %v, want %s", tc.s, got, err, tc.want)
		}
	}
}

func BenchmarkRPD197Restore(b *testing.B) {
	for _, tc := range rpd197Cases {
		b.Run(tc.name, func(b *testing.B) {
			s := rpd197Input(tc.name, tc.bits)
			b.ReportAllocs()
			for b.Loop() {
				if tc.name == "validate" {
					_ = ValidateBloomFilterSnapshot(s)
				} else {
					_, _ = NewBloomFilterFromSnapshot(s)
				}
			}
		})
	}
}
