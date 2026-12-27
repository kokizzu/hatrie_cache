package hatSql

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"testing"
)

func TestRPD202Width(t *testing.T) {
	mode := os.Getenv("RPD202_WIDTH")
	for _, width := range []int{4, 5, 32, 33, 128} {
		for _, double := range []bool{false, true} {
			name := fmt.Sprintf("w%d", width)
			if double {
				name += "Double"
			}
			t.Run(name, func(t *testing.T) {
				tc := rpd202Case{name, width, 8, double}
				encode, decode := tc.runner(t), tc.decodeRunner(t)
				encode()
				decode()
				switch mode {
				case "":
				case "history":
					rpd202Sample(t, name, encode)
				case "decode":
					rpd202Sample(t, name, decode)
				default:
					t.Fatal("unknown RPD202_WIDTH mode")
				}
			})
		}
	}
}

func rpd202Sample(t *testing.T, name string, run func()) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("width samples require one P")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	for range 5 {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range 32 {
			run()
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during width sample")
		}
		t.Logf("width32 %s %d %d", name, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
	}
}
