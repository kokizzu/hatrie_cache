package hatPeer

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
)

type compactReadHeap struct {
	startup, live, allocated, history int64
}

func compactReadProfile(t *testing.T) compactReadHeap {
	// MemProfile can lag by two collections. Include fully freed sites
	// so a missing decoder stack cannot masquerade as zero live bytes.
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete memory profile")
	}
	var totals compactReadHeap
	for _, record := range records[:n] {
		stack := runtime.CallersFrames(record.Stack())
		var read, initCodec, history bool
		for {
			frame, more := stack.Next()
			switch {
			case strings.HasSuffix(frame.Function, "/hatPeer.CompactProtocol.Read"):
				read = true
			case strings.HasSuffix(frame.Function, "/hatPeer.init") && strings.HasSuffix(frame.File, "/compact_compression.go"):
				initCodec = true
			case strings.HasSuffix(frame.Function, "flate.(*dictDecoder).init"):
				history = true
			}
			if !more {
				break
			}
		}
		if initCodec {
			totals.startup += record.InUseBytes()
		}
		if read {
			totals.live += record.InUseBytes()
			totals.allocated += record.AllocBytes
			if history {
				totals.history += record.AllocBytes
			}
		}
	}
	return totals
}

// Run each workload in a fresh process with profiling enabled from startup.
func TestCompactReadRetainedHeap(t *testing.T) {
	mode := os.Getenv("RPD132_HEAP")
	if mode == "" {
		t.Skip("use make rpd132-heap")
	}
	workers, reads := 1, 1
	switch mode {
	case "cold":
	case "concurrent":
		workers, reads = 8, 16
	default:
		t.Fatal(mode)
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 4 {
		t.Fatal("expected exhaustive profiling with four CPUs")
	}
	protocol, err := NewCompactProtocol(CompactProtocolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("stable-repeated-payload-"), 512)
	wire, err := protocol.Marshal(CompactFrame{Kind: CompactResponse, Flags: CompactFrameFlagPayloadCompressed, RequestID: 42, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	before := compactReadProfile(t)
	if before.startup == 0 || before.allocated != 0 {
		t.Fatalf("missing codec initialization or earlier reads: %+v", before)
	}
	held := make([][]byte, workers)
	start := make(chan struct{})
	ready := make(chan struct{}, workers)
	done := make(chan error, workers)
	for i := range workers {
		go func() {
			ready <- struct{}{}
			<-start
			for range reads {
				frame, err := protocol.Read(bytes.NewReader(wire))
				if err != nil || frame.RequestID != 42 || !bytes.Equal(frame.Payload, payload) {
					done <- fmt.Errorf("worker %d read failed: %v", i, err)
					return
				}
				held[i] = frame.Payload
			}
			done <- nil
		}()
	}
	for range workers {
		<-ready
	}
	close(start)
	for range workers {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	positive := compactReadProfile(t)
	runtime.KeepAlive(held)
	clear(held)
	after := compactReadProfile(t)
	if positive.live < int64(workers*len(payload)) || after.history < 32768 ||
		after.allocated < int64(workers*reads*len(payload)) || after.startup != before.startup {
		t.Fatalf("invalid profile before=%+v held=%+v after=%+v", before, positive, after)
	}
	t.Logf("RPD132-heap %s startup=%d held=%d released=%d", mode, after.startup, positive.live, after.live)
}
