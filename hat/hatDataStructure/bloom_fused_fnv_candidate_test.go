package hatDataStructure

import (
	"fmt"
	"math"
	"math/rand"
	"os"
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

const bloomFusedFNVCurrentAAItems = 1 << 14

var bloomFusedFNVCurrentAASink bool

func TestBloomFusedFNVCurrentSourceAA(t *testing.T) {
	if os.Getenv("HATRIE_BLOOM_FNV_AA") != "1" {
		t.Skip("run only through the host-gated Bloom A/A target")
	}

	bitCount, hashCount, err := BloomFilterShape(10000, 0.01)
	if err != nil {
		t.Fatalf("BloomFilterShape() error = %v", err)
	}

	for _, workload := range []struct {
		operation string
		bytes     int
	}{
		{operation: "add", bytes: 16},
		{operation: "contains", bytes: 16},
		{operation: "add", bytes: 64},
		{operation: "contains", bytes: 64},
		{operation: "add", bytes: 256},
		{operation: "contains", bytes: 256},
	} {
		payloads := bloomFusedFNVCurrentAAPayloads(workload.bytes)
		outputA, snapshotA := bloomFusedFNVCurrentSourceOutput(workload.operation, payloads, bitCount, hashCount)
		outputB, snapshotB := bloomFusedFNVCurrentSourceOutput(workload.operation, payloads, bitCount, hashCount)
		if snapshotA != snapshotB || !bloomFusedFNVBoolSlicesEqual(outputA, outputB) {
			t.Fatalf("%s %d-byte A/A setup produced different outputs", workload.operation, workload.bytes)
		}

		var armNs [2][]float64
		pairedRatios := make([]float64, 0, 12)
		resourceMismatch := false
		for pair := 0; pair < 12; pair++ {
			order := [2]int{0, 1}
			if pair%2 == 1 {
				order = [2]int{1, 0}
			}
			var results [2]testing.BenchmarkResult
			for _, arm := range order {
				results[arm] = bloomFusedFNVCurrentSourceSample(workload.operation, payloads, bitCount, hashCount)
				result := results[arm]
				armNs[arm] = append(armNs[arm], float64(result.NsPerOp()))
				fmt.Printf("bloom_fused_fnv_aa operation=%s bytes=%d pair=%02d order=%s arm=%c ns/op=%d B/op=%d allocs/op=%d N=%d\n",
					workload.operation, workload.bytes, pair+1, map[bool]string{true: "BA", false: "AB"}[pair%2 == 1], 'A'+rune(arm), result.NsPerOp(), result.AllocedBytesPerOp(), result.AllocsPerOp(), result.N)
			}
			if results[0].AllocedBytesPerOp() != results[1].AllocedBytesPerOp() || results[0].AllocsPerOp() != results[1].AllocsPerOp() {
				resourceMismatch = true
			}
			pairedRatios = append(pairedRatios, float64(results[0].NsPerOp())/float64(results[1].NsPerOp()))
		}

		armASpread := bloomFusedFNVMaxMinSpread(armNs[0])
		armBSpread := bloomFusedFNVMaxMinSpread(armNs[1])
		pairedSpread := bloomFusedFNVMaxMinSpread(pairedRatios)
		fmt.Printf("bloom_fused_fnv_aa_summary operation=%s bytes=%d arm_a_spread=%.4f arm_b_spread=%.4f ratio_spread=%.4f exact_resources=%t\n",
			workload.operation, workload.bytes, armASpread, armBSpread, pairedSpread, !resourceMismatch)
		if resourceMismatch {
			t.Errorf("%s %d-byte A/A arms reported different allocation resources", workload.operation, workload.bytes)
		}
		if armASpread > 0.05 || armBSpread > 0.05 || pairedSpread > 0.05 {
			t.Errorf("%s %d-byte A/A exceeded the 5%% stability gate: arm A %.4f, arm B %.4f, ratio %.4f",
				workload.operation, workload.bytes, armASpread, armBSpread, pairedSpread)
		}
	}
}

func bloomFusedFNVCurrentAAPayloads(size int) [][]byte {
	payloads := make([][]byte, bloomFusedFNVCurrentAAItems)
	random := rand.New(rand.NewSource(0x424c4f4f4d + int64(size)))
	for index := range payloads {
		payloads[index] = make([]byte, size)
		_, _ = random.Read(payloads[index])
	}
	return payloads
}

func bloomFusedFNVCurrentSourceOutput(operation string, payloads [][]byte, bitCount uint64, hashCount uint8) ([]bool, BloomFilterSnapshot) {
	filter, err := NewBloomFilterWithShape(bitCount, hashCount)
	if err != nil {
		panic(err)
	}
	output := make([]bool, 0, len(payloads))
	if operation == "add" {
		for _, payload := range payloads {
			output = append(output, filter.AddBytes(payload))
		}
	} else {
		for _, payload := range payloads {
			filter.AddBytes(payload)
		}
		for _, payload := range payloads {
			output = append(output, filter.ContainsBytes(payload))
		}
	}
	return output, filter.Snapshot()
}

func bloomFusedFNVBoolSlicesEqual(left, right []bool) bool {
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

func bloomFusedFNVCurrentSourceSample(operation string, payloads [][]byte, bitCount uint64, hashCount uint8) testing.BenchmarkResult {
	return testing.Benchmark(func(b *testing.B) {
		newFilter := func() BloomFilter {
			filter, err := NewBloomFilterWithShape(bitCount, hashCount)
			if err != nil {
				panic(err)
			}
			return filter
		}
		filter := newFilter()
		if operation == "contains" {
			for _, payload := range payloads {
				filter.AddBytes(payload)
			}
		}

		mask := len(payloads) - 1
		b.ReportAllocs()
		b.ResetTimer()
		for index := 0; index < b.N; index++ {
			if operation == "add" {
				if index > 0 && index&mask == 0 {
					filter = newFilter()
				}
				bloomFusedFNVCurrentAASink = filter.AddBytes(payloads[index&mask])
			} else {
				bloomFusedFNVCurrentAASink = filter.ContainsBytes(payloads[index&mask])
			}
		}
	})
}

func bloomFusedFNVMaxMinSpread(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 {
			return math.Inf(1)
		}
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	return maximum/minimum - 1
}
