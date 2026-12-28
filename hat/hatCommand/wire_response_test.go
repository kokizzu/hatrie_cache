package hatCommand

import (
	"bytes"
	"net/http"
	"net/http/httptest"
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
			t.Fatalf("step %d: unexpected response", step)
		}
		// sync.Pool can discard entries at any time. Never require a reuse hit.
		t.Logf("step=%d value=%d wire=%d capacity=%d", step, size, len(want), w.capacity)
	}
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
