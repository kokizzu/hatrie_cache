package hatCommand

import (
	"bytes"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestFillCacheCommandRequestProtoReusesBoundedValuesBacking(t *testing.T) {
	for _, test := range []struct {
		count    int
		capacity int
	}{{1, 1}, {4, 16}, {16, 16}, {17, 17}} {
		t.Run(strconv.Itoa(test.count)+"-of-"+strconv.Itoa(test.capacity), func(t *testing.T) {
			message, err := RequestToProto(Request{})
			if err != nil {
				t.Fatalf("RequestToProto() error = %v", err)
			}
			storage := make([]string, test.capacity)
			message.Values = storage[:0]
			backing := &storage[0]
			requestValues := make([]any, test.count)
			for index := range requestValues {
				requestValues[index] = "value-" + strconv.Itoa(index)
			}

			err = fillCacheCommandRequestProto(message, Request{Values: requestValues})
			if err != nil {
				t.Fatalf("fillCacheCommandRequestProto() error = %v", err)
			}
			t.Cleanup(func() { releaseCommandRequestProto(message) })
			if len(message.Values) != test.count {
				t.Fatalf("Values length = %d, want %d", len(message.Values), test.count)
			}
			for index, value := range message.Values {
				if want := "value-" + strconv.Itoa(index); value != want {
					t.Fatalf("Values[%d] = %q, want %q", index, value, want)
				}
			}
			if test.capacity <= 16 && &message.Values[0] != backing {
				t.Fatalf("bounded Values backing was not reused: count=%d capacity=%d", test.count, cap(storage))
			}
			if test.capacity > 16 && &message.Values[0] == backing {
				t.Fatalf("oversized Values backing was reused: count=%d", test.count)
			}
		})
	}
}

func TestReleaseCommandRequestProtoRetainsBoundedValuesAndClearsReferences(t *testing.T) {
	for _, capacity := range []int{4, 16, 17} {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			message, err := RequestToProto(Request{})
			if err != nil {
				t.Fatalf("RequestToProto() error = %v", err)
			}
			values := make([]string, capacity)
			for index := range values {
				values[index] = "retained-value"
			}
			message.Values = values[:capacity/2]
			releaseCommandRequestProto(message)

			if capacity <= 16 {
				if len(message.Values) != 0 || cap(message.Values) != capacity {
					t.Fatalf("bounded Values capacity was not retained: want len=0 cap=%d, got len=%d cap=%d", capacity, len(message.Values), cap(message.Values))
				}
				for index, value := range message.Values[:cap(message.Values)] {
					if value != "" {
						t.Fatalf("retained Values[%d] = %q, want cleared string", index, value)
					}
				}
				return
			}
			if len(message.Values) != 0 || cap(message.Values) != 0 {
				t.Fatalf("oversized Values backing retained: len=%d cap=%d, want zero", len(message.Values), cap(message.Values))
			}
		})
	}
}

func TestPooledCommandRequestValuesParityAndErrorRecovery(t *testing.T) {
	requests := []Request{
		{Command: "SETSTR", Key: "root", Values: []any{"first", "second"}},
		{Command: "INTERNALBATCH", Batch: []Request{{Command: "SETSTR", Key: "child", Values: []any{"nested"}}}},
	}
	for _, request := range requests {
		want, err := RequestToProto(request)
		if err != nil {
			t.Fatalf("RequestToProto() error = %v", err)
		}
		got, err := cacheCommandRequestToPooledProto(request)
		if err != nil {
			t.Fatalf("cacheCommandRequestToPooledProto() error = %v", err)
		}
		if !proto.Equal(got, want) {
			t.Fatalf("pooled protobuf = %v, want %v", got, want)
		}
		gotWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(got)
		if err != nil {
			t.Fatalf("marshal pooled protobuf: %v", err)
		}
		wantWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(want)
		if err != nil {
			t.Fatalf("marshal RequestToProto(): %v", err)
		}
		if !bytes.Equal(gotWire, wantWire) {
			t.Fatalf("pooled protobuf wire bytes = %x, want %x", gotWire, wantWire)
		}
		releaseCommandRequestProto(got)
	}

	_, err := cacheCommandRequestToPooledProto(Request{Values: []any{"valid-prefix", func() {}}})
	if !errors.Is(err, ErrUnsupportedCommandWireProtobufValue) {
		t.Fatalf("unsupported Values error = %v, want %v", err, ErrUnsupportedCommandWireProtobufValue)
	}
	if !strings.Contains(err.Error(), "command value 1") {
		t.Fatalf("unsupported Values error = %v, want failing value index 1", err)
	}
	valid := Request{Values: []any{"after-error"}}
	want, err := RequestToProto(valid)
	if err != nil {
		t.Fatalf("RequestToProto() after error = %v", err)
	}
	got, err := cacheCommandRequestToPooledProto(valid)
	if err != nil {
		t.Fatalf("cacheCommandRequestToPooledProto() after error = %v", err)
	}
	defer releaseCommandRequestProto(got)
	if !proto.Equal(got, want) {
		t.Fatalf("pooled protobuf after error = %v, want %v", got, want)
	}
	gotWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(got)
	if err != nil {
		t.Fatalf("marshal pooled protobuf after error: %v", err)
	}
	wantWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(want)
	if err != nil {
		t.Fatalf("marshal RequestToProto() after error: %v", err)
	}
	if !bytes.Equal(gotWire, wantWire) {
		t.Fatalf("pooled protobuf wire bytes after error = %x, want %x", gotWire, wantWire)
	}
}

func TestCommandRequestBodyProtobufValuesErrorRecovery(t *testing.T) {
	invalid := Request{Command: "SETSTR", Key: "invalid", Values: []any{"valid-prefix", func() {}}}
	if _, _, _, err := CommandRequestBody(invalid, CommandWireFormatProtobuf, 0, 0); !errors.Is(err, ErrUnsupportedCommandWireProtobufValue) {
		t.Fatalf("CommandRequestBody() error = %v, want %v", err, ErrUnsupportedCommandWireProtobufValue)
	} else if !strings.Contains(err.Error(), "command value 1") {
		t.Fatalf("CommandRequestBody() error = %v, want failing value index 1", err)
	}

	valid := Request{Command: "SETSTR", Key: "after-error", Values: []any{"valid"}}
	body, contentType, _, err := CommandRequestBody(valid, CommandWireFormatProtobuf, 0, 0)
	if err != nil {
		t.Fatalf("CommandRequestBody() after error = %v", err)
	}
	if closer, ok := body.(io.Closer); ok {
		defer closer.Close()
	}
	gotWire, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("read pooled protobuf body: %v", err)
	}
	if contentType != commandWireContentTypeProtobuf {
		t.Fatalf("content type = %q, want %q", contentType, commandWireContentTypeProtobuf)
	}
	want, err := RequestToProto(valid)
	if err != nil {
		t.Fatalf("RequestToProto() after body error = %v", err)
	}
	wantWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(want)
	if err != nil {
		t.Fatalf("marshal RequestToProto() after body error: %v", err)
	}
	if !bytes.Equal(gotWire, wantWire) {
		t.Fatalf("CommandRequestBody() wire bytes = %x, want %x", gotWire, wantWire)
	}
}

func BenchmarkCommandRequestBodyProtobufValues(b *testing.B) {
	for _, count := range []int{0, 1, 16, 17, 256} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			values := make([]any, count)
			for index := range values {
				values[index] = "value"
			}
			request := Request{Command: "SETSTR", Key: "benchmark", Values: values}
			b.ReportAllocs()
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				body, _, _, err := CommandRequestBody(request, CommandWireFormatProtobuf, 0, 0)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = io.Copy(io.Discard, body); err != nil {
					b.Fatal(err)
				}
				if closer, ok := body.(io.Closer); ok {
					if err = closer.Close(); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(count), "values/op")
		})
	}
}
