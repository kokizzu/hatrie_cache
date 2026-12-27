package hatSql

import (
	"strings"
	"testing"
)

func TestFTS195LastStart(t *testing.T) {
	for _, width := range []int{1, 2, 3, 8, 32, 33, 128} {
		query := strings.Repeat("a ", width-1) + "猫"
		for _, gap := range []int{0, 1, maxSQLTextProximityGap} {
			for _, prefix := range []string{"", "x ", "a a x ", "K\xff² "} {
				if !textContainsProximity(prefix+query, query, gap) {
					t.Fatalf("lost last start with prefix %q, width %d, gap %d", prefix, width, gap)
				}
			}
			if textContainsProximity(strings.Repeat("a ", width-1), strings.Repeat("a ", width), gap) {
				t.Fatalf("matched %d tokens in %d positions at gap %d", width, width-1, gap)
			}
		}
	}
}

var fts195Cases = []fts127Case{
	{"shortfall", strings.Repeat("a ", 128), strings.Repeat("a ", 129), 0, false},
	{"equalMiss", strings.Repeat("a ", 128), strings.Repeat("a ", 127) + "b", 0, false},
	{"gapMiss", strings.Repeat("a ", 128), strings.Repeat("a ", 120) + "b", 2, false},
	{"lastStart", strings.Repeat("a ", 128) + "b", strings.Repeat("a ", 127) + "b", 0, true},
	{"greedy", "a b b x c", "a b c", 1, false},
	{"bounded", "x a x b x c", "a b c", 1, true},
	{"unicode", "K-猫 ²", "k 猫 ²", 0, true},
	{"single", "a b", "b", 0, true},
}

func TestFTS195SQL(t *testing.T) {
	for _, tc := range fts195Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS195 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS195SQL(b *testing.B) {
	for _, tc := range fts195Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
