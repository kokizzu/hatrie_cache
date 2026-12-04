package hatCommand

import (
	"strconv"
	"sync"
	"testing"
)

var commandWireBufferBaselinePool = sync.Pool{
	New: func() interface{} {
		return make([]byte, 0, 4096)
	},
}

var commandWireBufferBenchmarkSink []byte

func acquireCommandWireBufferBeforeCandidate(size int) []byte {
	if size < 0 {
		size = 0
	}
	data := commandWireBufferBaselinePool.Get().([]byte)
	if cap(data) < size {
		return make([]byte, 0, size)
	}
	return data[:0]
}

func releaseCommandWireBufferBeforeCandidate(data []byte) {
	if data == nil || cap(data) > maxPooledCommandWireBufferCapacity {
		return
	}
	commandWireBufferBaselinePool.Put(data[:0])
}

func TestAcquireCommandWireBufferPreservesCapacity(t *testing.T) {
	sizes := []int{-1, 0, 1, 4096, 4097, maxPooledCommandWireBufferCapacity, maxPooledCommandWireBufferCapacity + 1}
	for _, size := range sizes {
		t.Run(testNameForWireBufferSize(size), func(t *testing.T) {
			data := acquireCommandWireBuffer(size)
			if len(data) != 0 {
				t.Fatalf("acquired buffer length = %d, want 0", len(data))
			}
			wantCapacity := size
			if wantCapacity < 0 {
				wantCapacity = 0
			}
			if cap(data) < wantCapacity {
				t.Fatalf("acquired buffer capacity = %d, want at least %d", cap(data), wantCapacity)
			}
			releaseCommandWireBuffer(data)
		})
	}
}

func testNameForWireBufferSize(size int) string {
	if size < 0 {
		return "negative"
	}
	return "size_" + strconv.Itoa(size)
}

func BenchmarkAcquireCommandWireBufferOversized(b *testing.B) {
	size := maxPooledCommandWireBufferCapacity + 1
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.Run("baseline", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			commandWireBufferBenchmarkSink = acquireCommandWireBufferBeforeCandidate(size)
		}
	})
	b.Run("candidate", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			commandWireBufferBenchmarkSink = acquireCommandWireBuffer(size)
		}
	})
}

func BenchmarkAcquireCommandWireBufferSmall(b *testing.B) {
	const size = 64
	b.ReportAllocs()
	b.Run("baseline", func(b *testing.B) {
		releaseCommandWireBufferBeforeCandidate(acquireCommandWireBufferBeforeCandidate(size))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			data := acquireCommandWireBufferBeforeCandidate(size)
			commandWireBufferBenchmarkSink = data
			releaseCommandWireBufferBeforeCandidate(data)
		}
	})
	b.Run("candidate", func(b *testing.B) {
		releaseCommandWireBuffer(acquireCommandWireBuffer(size))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			data := acquireCommandWireBuffer(size)
			commandWireBufferBenchmarkSink = data
			releaseCommandWireBuffer(data)
		}
	})
}
