package hatCommand

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestWriteCommandResponseWireMatchesProtobufBytes(t *testing.T) {
	valueSizes := []int{
		0,
		64,
		maxPooledCommandWireBufferCapacity - 256,
		maxPooledCommandWireBufferCapacity + 256,
	}
	for _, valueSize := range valueSizes {
		t.Run(testNameForWireBufferSize(valueSize), func(t *testing.T) {
			response := Response{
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
