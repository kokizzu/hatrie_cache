package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestCHU13MatchAllPinnedHostGateCPULimit(t *testing.T) {
	chu13VerifySingleCPU(t)

	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		t.Fatal("pinned runner did not pass the pre-pin host CPU limit")
	}
	want, err := strconv.Atoi(configured)
	if err != nil || want < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	if got := chu13MatchAllHostCPULimit(t); got != want {
		t.Fatalf("host gate CPU limit = %d, want pre-pin limit %d (runtime.NumCPU=%d)", got, want, runtime.NumCPU())
	}
	t.Logf("CHU13_MATCHALL_HOST_CPU_LIMIT pre_pin=%d runtime_num_cpu=%d", want, runtime.NumCPU())
}

func TestCHU13MatchAllStackScratchCandidateParity(t *testing.T) {
	index := NewTokenPostingsIndex()
	for row, document := range chu13MatchAllStackScratchDocuments(2048) {
		index.Upsert(uint32(row), document)
	}

	assertParity := func(stage string) {
		t.Helper()
		for _, query := range []string{
			"!!!",
			"missing",
			"common",
			"common needle",
			"common words needle",
			"common words needle rare",
			"document common words needle rare",
			"COMMON common needle",
		} {
			seed := []uint32{^uint32(0), 17}
			want := chu13MatchAllReference(index, append([]uint32(nil), seed...), query)
			if got := index.MatchAllInto(append([]uint32(nil), seed...), query); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s production query %q = %v, want %v", stage, query, got, want)
			}
			if got := chu13MatchAllStackScratchCandidate(index, append([]uint32(nil), seed...), query); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s candidate query %q = %v, want %v", stage, query, got, want)
			}
		}
	}

	assertParity("initial")
	index.Upsert(17, "common replacement needle")
	index.Upsert(31, "common words needle rare hot")
	if !index.Delete(7) {
		t.Fatal("Delete(7) = false, want true")
	}
	assertParity("after update and delete")
	index.Clear()
	assertParity("after clear")
}

func chu13MatchAllReference(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) != len(tokens) {
		return dst
	}
	candidateIndex := 0
	for termIndex := 1; termIndex < len(termIDs); termIndex++ {
		if index.postings[termIDs[termIndex]].Count() < index.postings[termIDs[candidateIndex]].Count() {
			candidateIndex = termIndex
		}
	}
	candidate := index.postings[termIDs[candidateIndex]]
	others := make([]RoaringBitmap, 0, len(termIDs)-1)
	for termIndex, termID := range termIDs {
		if termIndex != candidateIndex {
			others = append(others, index.postings[termID])
		}
	}
	dst = growTokenPostingRows(dst, candidate.Count())
	visitTokenPostingRows(candidate, func(row uint32) bool {
		for _, posting := range others {
			if !posting.Contains(row) {
				return true
			}
		}
		dst = append(dst, row)
		return true
	})
	return dst
}

func chu13MatchAllStackScratchCandidate(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) != len(tokens) {
		return dst
	}
	candidateIndex := 0
	for termIndex := 1; termIndex < len(termIDs); termIndex++ {
		if index.postings[termIDs[termIndex]].Count() < index.postings[termIDs[candidateIndex]].Count() {
			candidateIndex = termIndex
		}
	}
	candidate := index.postings[termIDs[candidateIndex]]
	var scratch [3]RoaringBitmap
	var others []RoaringBitmap
	if len(termIDs)-1 <= len(scratch) {
		others = scratch[:0]
	} else {
		others = make([]RoaringBitmap, 0, len(termIDs)-1)
	}
	for termIndex, termID := range termIDs {
		if termIndex != candidateIndex {
			others = append(others, index.postings[termID])
		}
	}
	dst = growTokenPostingRows(dst, candidate.Count())
	visitTokenPostingRows(candidate, func(row uint32) bool {
		for _, posting := range others {
			if !posting.Contains(row) {
				return true
			}
		}
		dst = append(dst, row)
		return true
	})
	return dst
}

func chu13MatchAllStackScratchDocuments(count int) []string {
	documents := make([]string, count)
	for row := range documents {
		document := "document common words"
		if row%7 == 0 {
			document += " needle"
		}
		if row%11 == 0 {
			document += " rare"
		}
		if row%19 == 0 {
			document += " hot"
		}
		documents[row] = document
	}
	return documents
}

func chu13VerifySingleCPU(t *testing.T) {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read process CPU mask: %v", err)
	}
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "Cpus_allowed_list:") {
			continue
		}
		allowed := strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:"))
		if allowed == "" || strings.ContainsAny(allowed, ",- ") {
			t.Fatalf("Go test is not pinned to exactly one CPU: %q", allowed)
		}
		t.Logf("CHU13_MATCHALL_PROCESS cpu=%s", allowed)
		return
	}
	t.Fatal("Cpus_allowed_list missing from /proc/self/status")
}

func chu13MatchAllHostCPULimit(t *testing.T) int {
	t.Helper()
	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		return runtime.NumCPU()
	}
	limit, err := strconv.Atoi(configured)
	if err != nil || limit < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	return limit
}
