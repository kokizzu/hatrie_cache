package hatCommand

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

func nestedWireResponse(valueSize int) Response {
	return Response{
		OK:      true,
		Message: "response",
		Value:   strings.Repeat("v", valueSize),
		Responses: []Response{{
			OK:      false,
			Message: "nested response",
			Value:   "nested value",
			Code:    ErrorCodeInvalidArgument,
		}},
	}
}

func TestWriteCommandResponseWireMatchesProtobufBytes(t *testing.T) {
	valueSizes := []int{
		0,
		64,
		maxPooledCommandWireBufferCapacity - 256,
		maxPooledCommandWireBufferCapacity + 256,
	}
	for _, valueSize := range valueSizes {
		t.Run(testNameForWireBufferSize(valueSize), func(t *testing.T) {
			response := nestedWireResponse(valueSize)
			req := httptest.NewRequest(http.MethodGet, "/commands", nil)
			req.Header.Set("Accept", commandWireContentTypeProtobuf)
			writer := httptest.NewRecorder()

			WriteResponseWire(writer, req, http.StatusAccepted, response, CommandWireFormatJSON)

			message := cacheCommandResponseToPooledProto(response)
			want, err := proto.Marshal(message)
			releaseCommandResponseProto(message)
			if err != nil {
				t.Fatalf("proto.Marshal() error = %v", err)
			}
			if got := writer.Body.Bytes(); !bytes.Equal(got, want) {
				t.Fatalf("protobuf response bytes differ: got %d bytes, want %d bytes", len(got), len(want))
			}
			if writer.Code != http.StatusAccepted {
				t.Fatalf("status = %d, want %d", writer.Code, http.StatusAccepted)
			}
			if got := writer.Header().Get("Content-Type"); got != commandWireContentTypeProtobuf {
				t.Fatalf("Content-Type = %q, want %q", got, commandWireContentTypeProtobuf)
			}
			if got := writer.Header().Get("Vary"); got != "Accept" {
				t.Fatalf("Vary = %q, want Accept", got)
			}
		})
	}
}

// Observe the borrowed slice only during Write. The recorder takes its own copy.
type wireCapacityRecorder struct {
	*httptest.ResponseRecorder
	capacity int
}

func (w *wireCapacityRecorder) Write(data []byte) (int, error) {
	w.capacity = cap(data)
	return w.ResponseRecorder.Write(data)
}

func TestRPD016ResponseCapacity(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/commands", nil)
	req.Header.Set("Accept", commandWireContentTypeProtobuf)
	const limit = maxPooledCommandWireBufferCapacity
	for step, size := range []int{64, limit + 256, 64, limit - 256, 64, 0, limit + 256, 64} {
		wire, capacity := observeWireResponse(t, req, size)
		// sync.Pool can discard entries at any time. Never require a reuse hit.
		t.Logf("step=%d value=%d wire=%d capacity=%d", step, size, wire, capacity)
	}
}

func observeWireResponse(t *testing.T, req *http.Request, size int) (int, int) {
	t.Helper()
	response := nestedWireResponse(size)
	message := cacheCommandResponseToPooledProto(response)
	want, err := proto.Marshal(message)
	releaseCommandResponseProto(message)
	if err != nil {
		t.Fatal(err)
	}
	w := &wireCapacityRecorder{ResponseRecorder: httptest.NewRecorder()}
	WriteResponseWire(w, req, http.StatusAccepted, response, CommandWireFormatJSON)
	if w.Code != http.StatusAccepted || !bytes.Equal(w.Body.Bytes(), want) ||
		w.Header().Get("Content-Type") != commandWireContentTypeProtobuf || w.Header().Get("Vary") != "Accept" {
		t.Fatalf("unexpected response for size %d", size)
	}
	return len(want), w.capacity
}

// Run each case in a fresh process. Keep the request mix identical and vary
// only when the small writes occur relative to the six forced collections.
func TestRPD016Retention(t *testing.T) {
	mode := os.Getenv("RPD016_PROFILE")
	if mode == "" {
		t.Skip("requires isolated memory profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full sampling and one P")
	}
	req := httptest.NewRequest(http.MethodGet, "/commands", nil)
	req.Header.Set("Accept", commandWireContentTypeProtobuf)
	size := maxPooledCommandWireBufferCapacity - 256
	if strings.HasPrefix(mode, "oversized-") {
		size += 512
	}
	observeWireResponse(t, req, size)
	active := strings.HasSuffix(mode, "-active")
	for range 6 {
		if active {
			runtime.GC()
		}
		observeWireResponse(t, req, 64)
	}
	if !active {
		for range 6 {
			runtime.GC()
		}
	}
	// Count only large allocations attributed to the wire acquisition stack.
	// The request, reference marshal and recorder also allocate large objects.
	name := runtime.FuncForPC(reflect.ValueOf(acquireCommandWireBuffer).Pointer()).Name()
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete memory profile")
	}
	var objects, allocated, live int64
	for _, record := range records[:n] {
		if record.AllocObjects == 0 || record.AllocBytes/record.AllocObjects < int64(size) {
			continue
		}
		frames := runtime.CallersFrames(record.Stack())
		for {
			frame, more := frames.Next()
			if frame.Function == name {
				objects += record.AllocObjects
				allocated += record.AllocBytes
				live += record.InUseBytes()
				break
			}
			if !more {
				break
			}
		}
	}
	if objects != 1 || live < 0 || live > allocated {
		t.Fatalf("unexpected wire profile: objects=%d allocated=%d live=%d", objects, allocated, live)
	}
	t.Logf("mode=%s allocated=%d live=%d", mode, allocated, live)
}

var commandResponseMarshalBenchmarkSink []byte

func BenchmarkCommandResponseMarshalSizeAABaseline(b *testing.B) {
	workloads := []struct {
		name      string
		valueSize int
	}{
		{name: "small", valueSize: 64},
		{name: "below-pool-cap", valueSize: maxPooledCommandWireBufferCapacity - 256},
		{name: "above-pool-cap", valueSize: maxPooledCommandWireBufferCapacity + 256},
		{name: "large", valueSize: maxPooledCommandWireBufferCapacity * 16},
	}
	for _, workload := range workloads {
		workload := workload
		b.Run(workload.name, func(b *testing.B) {
			response := nestedWireResponse(workload.valueSize)
			message := cacheCommandResponseToPooledProto(response)
			defer releaseCommandResponseProto(message)

			for _, arm := range []string{"baseline-a", "baseline-b"} {
				b.Run(arm, func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						data := acquireCommandWireBuffer(proto.Size(message))
						data, err := proto.MarshalOptions{}.MarshalAppend(data, message)
						if err != nil {
							b.Fatalf("MarshalAppend() error = %v", err)
						}
						commandResponseMarshalBenchmarkSink = data
						releaseCommandWireBuffer(data)
					}
				})
			}
		})
	}
}
