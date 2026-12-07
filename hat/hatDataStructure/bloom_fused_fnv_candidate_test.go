package hatDataStructure

import (
	"math/rand"
	"testing"

	"hatrie_cache/hat/hatHash"
)

func bloomFusedFNVPairCandidate(value []byte) (uint64, uint64) {
	first := hatHash.FNVOffset64
	second := hatHash.FNVOffset64
	for _, current := range value {
		first ^= uint64(current)
		first *= hatHash.FNVPrime64
		second *= hatHash.FNVPrime64
		second ^= uint64(current)
	}
	return first, second
}

func bloomFusedFNVAddBytesCandidate(filter *BloomFilter, value []byte) bool {
	if filter == nil || filter.bitCount == 0 || filter.hashCount == 0 {
		return false
	}
	first, second := bloomFusedFNVPairCandidate(value)
	return filter.addHashed(first, second)
}

func bloomFusedFNVContainsBytesCandidate(filter *BloomFilter, value []byte) bool {
	if filter == nil || len(filter.words) == 0 {
		return false
	}
	first, second := bloomFusedFNVPairCandidate(value)
	return filter.containsHashed(first, second)
}

func bloomFusedFNVPairCandidateInputs() [][]byte {
	inputs := [][]byte{nil, []byte{}, []byte{0}, []byte{0xff}, []byte("hatrie-cache")}
	for value := 0; value < 256; value++ {
		inputs = append(inputs, []byte{byte(value)})
	}

	allBytes := make([]byte, 256)
	for index := range allBytes {
		allBytes[index] = byte(index)
	}
	inputs = append(inputs, allBytes)

	for _, size := range []int{1, 7, 8, 15, 16, 63, 64, 65, 255, 256, 4096} {
		repeated := make([]byte, size)
		alternating := make([]byte, size)
		for index := range repeated {
			repeated[index] = byte(index % 5)
			alternating[index] = byte((index & 1) * 0xff)
		}
		inputs = append(inputs, repeated, alternating)
	}

	random := rand.New(rand.NewSource(0x42524f4f4d))
	for index := 0; index < 12; index++ {
		value := make([]byte, 1+index*37)
		_, _ = random.Read(value)
		inputs = append(inputs, value)
	}
	return inputs
}

func TestBloomFusedFNVPairCandidateMatchesReferenceHashes(t *testing.T) {
	for index, input := range bloomFusedFNVPairCandidateInputs() {
		first, second := bloomFusedFNVPairCandidate(input)
		if want := hatHash.FNV1a64(input); first != want {
			t.Fatalf("case %d FNV-1a = %#x, want %#x", index, first, want)
		}
		if want := hatHash.FNV1_64(input); second != want {
			t.Fatalf("case %d FNV-1 = %#x, want %#x", index, second, want)
		}
	}
}

func TestBloomFusedFNVPairCandidatePreservesByteBloomBehavior(t *testing.T) {
	defaultBits, defaultHashes, err := BloomFilterShape(10000, 0.01)
	if err != nil {
		t.Fatalf("BloomFilterShape() error = %v", err)
	}
	shapes := []struct {
		name      string
		bitCount  uint64
		hashCount uint8
	}{
		{name: "small", bitCount: 65, hashCount: 3},
		{name: "medium", bitCount: 4096, hashCount: 7},
		{name: "default", bitCount: defaultBits, hashCount: defaultHashes},
	}

	var nilFilter *BloomFilter
	if bloomFusedFNVAddBytesCandidate(nilFilter, nil) != nilFilter.AddBytes(nil) {
		t.Fatal("nil-filter add changed behavior")
	}
	if bloomFusedFNVContainsBytesCandidate(nilFilter, nil) != nilFilter.ContainsBytes(nil) {
		t.Fatal("nil-filter contains changed behavior")
	}
	var emptyFilter BloomFilter
	if bloomFusedFNVAddBytesCandidate(&emptyFilter, nil) != emptyFilter.AddBytes(nil) {
		t.Fatal("unconfigured-filter add changed behavior")
	}
	if bloomFusedFNVContainsBytesCandidate(&emptyFilter, nil) != emptyFilter.ContainsBytes(nil) {
		t.Fatal("unconfigured-filter contains changed behavior")
	}

	inputs := bloomFusedFNVPairCandidateInputs()
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			current, err := NewBloomFilterWithShape(shape.bitCount, shape.hashCount)
			if err != nil {
				t.Fatalf("NewBloomFilterWithShape(current) error = %v", err)
			}
			candidate, err := NewBloomFilterWithShape(shape.bitCount, shape.hashCount)
			if err != nil {
				t.Fatalf("NewBloomFilterWithShape(candidate) error = %v", err)
			}

			for index, input := range inputs {
				currentChanged := current.AddBytes(input)
				candidateChanged := bloomFusedFNVAddBytesCandidate(&candidate, input)
				if candidateChanged != currentChanged {
					t.Fatalf("case %d add changed = %v, want %v", index, candidateChanged, currentChanged)
				}
				if !bloomFusedFNVWordsEqual(candidate.words, current.words) {
					t.Fatalf("case %d add produced different bit words", index)
				}
				if candidate.insertions != current.insertions {
					t.Fatalf("case %d insertions = %d, want %d", index, candidate.insertions, current.insertions)
				}
			}

			if candidate.Snapshot() != current.Snapshot() {
				t.Fatal("candidate snapshot differs from the current filter")
			}
			for index, input := range inputs {
				currentContains := current.ContainsBytes(input)
				candidateContains := bloomFusedFNVContainsBytesCandidate(&candidate, input)
				if candidateContains != currentContains {
					t.Fatalf("case %d contains = %v, want %v", index, candidateContains, currentContains)
				}
			}
		})
	}
}

func bloomFusedFNVWordsEqual(left, right []uint64) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
