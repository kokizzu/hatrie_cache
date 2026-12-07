package hatSql

import (
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// tt024CurrentTextContainsPrefix freezes the current scan matcher for parity
// checks and later same-source measurements.
func tt024CurrentTextContainsPrefix(value, prefix string) bool {
	prefixTokens := TextTokens(prefix)
	if len(prefixTokens) != 1 {
		return false
	}
	for _, token := range TextTokens(value) {
		if strings.HasPrefix(token, prefixTokens[0]) {
			return true
		}
	}
	return false
}

// tt024StreamingTextContainsPrefix is a test-only prototype that scans the
// value without allocating its lower-cased string and distinct-token set.
func tt024StreamingTextContainsPrefix(value, prefix string) bool {
	prefixTokens := TextTokens(prefix)
	if len(prefixTokens) != 1 {
		return false
	}
	prefixToken := prefixTokens[0]
	for index := 0; index < len(value); {
		runeValue, size := utf8.DecodeRuneInString(value[index:])
		if !tt024IsTextTokenRune(runeValue) {
			index += size
			continue
		}

		tokenStart := index
		for index < len(value) {
			runeValue, size = utf8.DecodeRuneInString(value[index:])
			if !tt024IsTextTokenRune(runeValue) {
				break
			}
			index += size
		}
		if tt024StreamingTokenHasPrefix(value[tokenStart:index], prefixToken) {
			return true
		}
	}
	return false
}

func tt024IsTextTokenRune(runeValue rune) bool {
	return unicode.IsLetter(runeValue) || unicode.IsNumber(runeValue)
}

func tt024StreamingTokenHasPrefix(token, prefix string) bool {
	tokenIndex, prefixIndex := 0, 0
	for prefixIndex < len(prefix) {
		if tokenIndex >= len(token) {
			return false
		}
		tokenRune, tokenSize := utf8.DecodeRuneInString(token[tokenIndex:])
		prefixRune, prefixSize := utf8.DecodeRuneInString(prefix[prefixIndex:])
		if unicode.ToLower(tokenRune) != unicode.ToLower(prefixRune) {
			return false
		}
		tokenIndex += tokenSize
		prefixIndex += prefixSize
	}
	return true
}

func TestTT024StreamingTextPrefixCandidateParity(t *testing.T) {
	malformed := string([]byte{0xff})
	tests := []struct {
		name   string
		value  string
		prefix string
		want   bool
	}{
		{name: "ASCII case-insensitive prefix", value: "Cacheable record", prefix: "CAC", want: true},
		{name: "token after punctuation", value: "pre-cacheable", prefix: "cache", want: true},
		{name: "must begin at token boundary", value: "precacheable", prefix: "cache", want: false},
		{name: "multiple value tokens", value: "ordinary database cache", prefix: "cache", want: true},
		{name: "repeated identical query token", value: "CACHE index", prefix: "cache cache", want: true},
		{name: "multiple distinct query tokens", value: "cache index", prefix: "cache index", want: false},
		{name: "Unicode case folding", value: "Résumé café", prefix: "RÉSU", want: true},
		{name: "Unicode number token", value: "رقم ١٢٣", prefix: "١٢", want: true},
		{name: "Unicode mixed token scan", value: "Ωmega 東京 café", prefix: "東京", want: true},
		{name: "prefix longer than token", value: "cache", prefix: "cacheable", want: false},
		{name: "empty query", value: "cache", prefix: "", want: false},
		{name: "punctuation-only query", value: "cache", prefix: "!!!", want: false},
		{name: "malformed UTF-8 in value", value: malformed + "Cache", prefix: "cac", want: true},
		{name: "malformed UTF-8 query has no token", value: "cache", prefix: malformed, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := tt024CurrentTextContainsPrefix(test.value, test.prefix)
			if want != test.want {
				t.Fatalf("frozen matcher = %t, want %t", want, test.want)
			}
			got := textContainsPrefix(test.value, test.prefix)
			if got != want {
				t.Errorf("production matcher = %t, frozen matcher = %t", got, want)
			}
			candidate := tt024StreamingTextContainsPrefix(test.value, test.prefix)
			if candidate != want {
				t.Errorf("streaming candidate = %t, frozen matcher = %t", candidate, want)
			}
		})
	}
}

const (
	tt024StreamingPrefixAAItems = 10_000
	tt024StreamingPrefixAAPairs = 8
)

var tt024StreamingPrefixAASink uint64

type tt024StreamingPrefixAAWorkload struct {
	name   string
	prefix string
	values []string
}

func TestTT024StreamingTextPrefixCalibration(t *testing.T) {
	if os.Getenv("HATRIE_TT024_STREAMING_PREFIX_CALIBRATION") != "1" {
		t.Skip("run only through the host-gated TT-024 calibration target")
	}

	workloads := tt024StreamingPrefixAAWorkloads()
	for _, workload := range workloads {
		for row, value := range workload.values {
			frozen := tt024CurrentTextContainsPrefix(value, workload.prefix)
			if got := textContainsPrefix(value, workload.prefix); got != frozen {
				t.Fatalf("%s row %d production result = %t, frozen result = %t", workload.name, row, got, frozen)
			}
			if got := tt024StreamingTextContainsPrefix(value, workload.prefix); got != frozen {
				t.Fatalf("%s row %d candidate result = %t, frozen result = %t", workload.name, row, got, frozen)
			}
		}
	}
	if !tt024StreamingPrefixAAHostEligible(t) {
		return
	}
	t.Logf("schedule pairs=%d arm_duration=300ms gomaxprocs=1 cpu=1 workloads=%d rows_per_scan=%d",
		tt024StreamingPrefixAAPairs, len(workloads), tt024StreamingPrefixAAItems)

	allAASamplesStable := true
	for _, workload := range workloads {
		samples := make([][2]testing.BenchmarkResult, tt024StreamingPrefixAAPairs)
		aNs := make([]float64, 0, tt024StreamingPrefixAAPairs)
		bNs := make([]float64, 0, tt024StreamingPrefixAAPairs)
		pairedRatios := make([]float64, 0, tt024StreamingPrefixAAPairs)
		resourcesStable := true
		expectedMatches := tt024StreamingPrefixExpectedMatches(workload)
		for pair := 0; pair < tt024StreamingPrefixAAPairs; pair++ {
			order := [2]int{0, 1}
			if pair%2 == 1 {
				order = [2]int{1, 0}
			}
			for _, arm := range order {
				matcher := textContainsPrefix
				if arm == 1 {
					matcher = tt024CurrentTextContainsPrefix
				}
				result, matches := tt024StreamingPrefixAASample(matcher, workload)
				samples[pair][arm] = result
				if matches != expectedMatches {
					t.Fatalf("%s pair %d arm %c matched %d rows, want %d", workload.name, pair+1, 'A'+rune(arm), matches, expectedMatches)
				}
				t.Logf("aa workload=%s pair=%02d order=%s arm=%c ns/scan=%d B/scan=%d allocs/scan=%d N=%d",
					workload.name, pair+1, map[bool]string{true: "BA", false: "AB"}[pair%2 == 1], 'A'+rune(arm),
					result.NsPerOp(), result.AllocedBytesPerOp(), result.AllocsPerOp(), result.N)
			}
			aNs = append(aNs, float64(samples[pair][0].NsPerOp()))
			bNs = append(bNs, float64(samples[pair][1].NsPerOp()))
			pairedRatios = append(pairedRatios, float64(samples[pair][0].NsPerOp())/float64(samples[pair][1].NsPerOp()))
			if pair == 0 {
				resourcesStable = samples[pair][0].AllocedBytesPerOp() == samples[pair][1].AllocedBytesPerOp() &&
					samples[pair][0].AllocsPerOp() == samples[pair][1].AllocsPerOp()
			} else {
				for arm := range 2 {
					resourcesStable = resourcesStable &&
						samples[pair][arm].AllocedBytesPerOp() == samples[0][arm].AllocedBytesPerOp() &&
						samples[pair][arm].AllocsPerOp() == samples[0][arm].AllocsPerOp()
				}
			}
		}
		aSpread, bSpread, ratioSpread := tt024StreamingPrefixSpread(aNs), tt024StreamingPrefixSpread(bNs), tt024StreamingPrefixSpread(pairedRatios)
		stable := resourcesStable && aSpread <= 0.05 && bSpread <= 0.05 && ratioSpread <= 0.05
		t.Logf("aa_summary workload=%s arm_a_spread=%.4f arm_b_spread=%.4f ratio_spread=%.4f exact_resources=%t stable=%t",
			workload.name, aSpread, bSpread, ratioSpread, resourcesStable, stable)
		allAASamplesStable = allAASamplesStable && stable
	}
	if !allAASamplesStable {
		t.Fatalf("unchanged-source A/A stability gate failed; candidate comparison skipped")
	}

	for _, workload := range workloads {
		baseline := make([]testing.BenchmarkResult, tt024StreamingPrefixAAPairs)
		candidate := make([]testing.BenchmarkResult, tt024StreamingPrefixAAPairs)
		expectedMatches := tt024StreamingPrefixExpectedMatches(workload)
		for pair := 0; pair < tt024StreamingPrefixAAPairs; pair++ {
			order := [2]int{0, 1}
			if pair%2 == 1 {
				order = [2]int{1, 0}
			}
			for _, arm := range order {
				matcher := tt024CurrentTextContainsPrefix
				if arm == 1 {
					matcher = tt024StreamingTextContainsPrefix
				}
				result, matches := tt024StreamingPrefixAASample(matcher, workload)
				if matches != expectedMatches {
					t.Fatalf("candidate phase %s pair %d arm %c matched %d rows, want %d", workload.name, pair+1, 'A'+rune(arm), matches, expectedMatches)
				}
				if arm == 0 {
					baseline[pair] = result
				} else {
					candidate[pair] = result
				}
				t.Logf("candidate workload=%s pair=%02d order=%s arm=%c ns/scan=%d B/scan=%d allocs/scan=%d N=%d",
					workload.name, pair+1, map[bool]string{true: "BA", false: "AB"}[pair%2 == 1], 'A'+rune(arm),
					result.NsPerOp(), result.AllocedBytesPerOp(), result.AllocsPerOp(), result.N)
			}
		}

		baselineNs, candidateNs := make([]float64, tt024StreamingPrefixAAPairs), make([]float64, tt024StreamingPrefixAAPairs)
		baselineBytes, candidateBytes := make([]float64, tt024StreamingPrefixAAPairs), make([]float64, tt024StreamingPrefixAAPairs)
		baselineAllocs, candidateAllocs := make([]float64, tt024StreamingPrefixAAPairs), make([]float64, tt024StreamingPrefixAAPairs)
		for pair := range tt024StreamingPrefixAAPairs {
			baselineNs[pair], candidateNs[pair] = float64(baseline[pair].NsPerOp()), float64(candidate[pair].NsPerOp())
			baselineBytes[pair], candidateBytes[pair] = float64(baseline[pair].AllocedBytesPerOp()), float64(candidate[pair].AllocedBytesPerOp())
			baselineAllocs[pair], candidateAllocs[pair] = float64(baseline[pair].AllocsPerOp()), float64(candidate[pair].AllocsPerOp())
		}
		baselineMedianNs, candidateMedianNs := tt024StreamingPrefixMedian(baselineNs), tt024StreamingPrefixMedian(candidateNs)
		baselineMedianAllocs, candidateMedianAllocs := tt024StreamingPrefixMedian(baselineAllocs), tt024StreamingPrefixMedian(candidateAllocs)
		slowdown := candidateMedianNs/baselineMedianNs - 1
		improvement := 1 - candidateMedianNs/baselineMedianNs
		allocationReduction := 1 - candidateMedianAllocs/baselineMedianAllocs
		t.Logf("candidate_summary workload=%s baseline_ns=%v candidate_ns=%v medians=%.0f/%.0f improvement=%.4f baseline_B=%v candidate_B=%v baseline_allocs=%v candidate_allocs=%v allocation_reduction=%.4f slowdown=%.4f",
			workload.name, baselineNs, candidateNs, baselineMedianNs, candidateMedianNs,
			improvement, baselineBytes, candidateBytes, baselineAllocs, candidateAllocs, allocationReduction, slowdown)
		if slowdown > 0.05 {
			t.Errorf("candidate %s median slowdown %.4f exceeds 5%%", workload.name, slowdown)
		}
		if workload.name == "mixed_1pct_early_match" {
			if improvement < 0.15 {
				t.Errorf("mixed scan time improvement %.4f is below 15%%", improvement)
			}
			if allocationReduction < 0.30 {
				t.Errorf("mixed scan allocation reduction %.4f is below 30%%", allocationReduction)
			}
		}
	}
}

func tt024StreamingPrefixAAWorkloads() []tt024StreamingPrefixAAWorkload {
	mixed, noMatch, unicodeMixed := make([]string, tt024StreamingPrefixAAItems), make([]string, tt024StreamingPrefixAAItems), make([]string, tt024StreamingPrefixAAItems)
	for row := range tt024StreamingPrefixAAItems {
		id := strconv.Itoa(row)
		ordinary := "ordinary catalog record with searchable data and index fields " + id
		mixed[row] = ordinary
		if row%100 == 0 {
			mixed[row] = "cacheable " + ordinary
		}
		noMatch[row] = "routine " + ordinary
		unicodeMixed[row] = "Ωmega catalog 東京 café record number " + id
	}
	return []tt024StreamingPrefixAAWorkload{
		{name: "mixed_1pct_early_match", prefix: "cache", values: mixed},
		{name: "no_match", prefix: "cache", values: noMatch},
		{name: "unicode_mixed_tokens", prefix: "東京", values: unicodeMixed},
	}
}

func tt024StreamingPrefixExpectedMatches(workload tt024StreamingPrefixAAWorkload) int {
	switch workload.name {
	case "mixed_1pct_early_match":
		return tt024StreamingPrefixAAItems / 100
	case "no_match":
		return 0
	case "unicode_mixed_tokens":
		return tt024StreamingPrefixAAItems
	default:
		panic("unknown TT-024 streaming prefix workload: " + workload.name)
	}
}

func tt024StreamingPrefixAASample(matcher func(string, string) bool, workload tt024StreamingPrefixAAWorkload) (testing.BenchmarkResult, int) {
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			matches := 0
			for _, value := range workload.values {
				if matcher(value, workload.prefix) {
					matches++
				}
			}
			tt024StreamingPrefixAASink = uint64(matches)
		}
	})
	return result, int(tt024StreamingPrefixAASink)
}

func tt024StreamingPrefixAAHostEligible(t *testing.T) bool {
	t.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read /proc/loadavg: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Fatalf("unexpected /proc/loadavg format: %q", string(data))
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse one-minute load average: %v", err)
	}
	runnableParts := strings.Split(fields[3], "/")
	if len(runnableParts) != 2 {
		t.Fatalf("unexpected runnable count in /proc/loadavg: %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableParts[0])
	if err != nil {
		t.Fatalf("parse runnable count: %v", err)
	}
	logicalCPUs := runtime.NumCPU()
	eligible := logicalCPUs == 32 && load1 <= 32 && runnable <= 32
	t.Logf("host_gate load1=%.2f runnable=%d logical_cpus=%d eligible=%t", load1, runnable, logicalCPUs, eligible)
	if !eligible {
		t.Skipf("host gate ineligible: load1 %.2f, runnable %d, logical CPUs %d; expected load and runnable count at most 32 CPUs; no timing started",
			load1, runnable, logicalCPUs)
	}
	return eligible
}

func tt024StreamingPrefixSpread(values []float64) float64 {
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

func tt024StreamingPrefixMedian(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if len(sorted)%2 == 1 {
		return sorted[len(sorted)/2]
	}
	return (sorted[len(sorted)/2-1] + sorted[len(sorted)/2]) / 2
}
