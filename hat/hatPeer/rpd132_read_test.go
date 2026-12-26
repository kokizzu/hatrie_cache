package hatPeer

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"math/rand"
	"runtime"
	"testing"
)

type rpd132Case struct {
	name string
	size int
}

var rpd132Cases = []rpd132Case{
	{"small", 64}, {"batch", 12288}, {"large", 131072}, {"noise", 8192},
	{"empty", 0}, {"plain", 128}, {"exact", 4096}, {"corrupt", 1024},
}

func (tc rpd132Case) runner(tb testing.TB) func() []byte {
	payload := bytes.Repeat([]byte("stable-repeated-payload-"), tc.size/24+1)[:tc.size]
	if tc.name == "noise" {
		rand.New(rand.NewSource(132)).Read(payload)
	}
	var flags byte = CompactFrameFlagPayloadCompressed
	if tc.name == "plain" {
		flags = 0
	}
	limit := DefaultCompactProtocolMaxPayloadBytes
	if tc.name == "exact" {
		limit = len(payload)
	}
	protocol, err := NewCompactProtocol(CompactProtocolOptions{MaxDecompressedPayloadBytes: limit})
	if err != nil {
		tb.Fatal(err)
	}
	wire, err := protocol.Marshal(CompactFrame{Kind: CompactResponse, Flags: flags, RequestID: 42, Payload: payload})
	if err != nil {
		tb.Fatal(err)
	}
	if tc.name == "corrupt" {
		wire[len(wire)-1] ^= 1
	}
	return func() []byte {
		frame, err := protocol.Read(bytes.NewReader(wire))
		if tc.name == "corrupt" {
			if !errors.Is(err, ErrCompactProtocolCompressedPayloadInvalid) || !errors.Is(err, gzip.ErrChecksum) || frame.Payload != nil {
				tb.Fatalf("corrupt frame returned %v and %d bytes", err, len(frame.Payload))
			}
			return nil
		}
		if err != nil || frame.Kind != CompactResponse || frame.RequestID != 42 || frame.Flags != flags || !bytes.Equal(frame.Payload, payload) {
			tb.Fatalf("read %s returned %v and %d bytes", tc.name, err, len(frame.Payload))
		}
		return frame.Payload
	}
}

func TestRPD132Read(t *testing.T) {
	for _, tc := range rpd132Cases {
		t.Run(tc.name, func(t *testing.T) {
			read := tc.runner(t)
			first := read()
			if len(first) > 0 {
				first[0] ^= 1
			}
			saved := bytes.Clone(first)
			t.Logf("RPD132 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, func() { read() }))
			if !bytes.Equal(first, saved) {
				t.Fatal("a later read changed a returned payload")
			}
		})
	}
}

func TestRPD132Recovery(t *testing.T) {
	protocol, err := NewCompactProtocol(CompactProtocolOptions{MaxDecompressedPayloadBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("12345678")
	valid, err := gzipCompactPayload(data)
	if err != nil {
		t.Fatal(err)
	}
	oversize, err := gzipCompactPayload(append(data, '9'))
	if err != nil {
		t.Fatal(err)
	}
	checksum := bytes.Clone(valid)
	checksum[len(checksum)-1] ^= 1
	for _, tc := range []struct {
		input []byte
		want  error
		cause error
	}{
		{nil, ErrCompactProtocolCompressedPayloadInvalid, io.EOF},
		{valid[:3], ErrCompactProtocolCompressedPayloadInvalid, io.ErrUnexpectedEOF},
		{valid[:len(valid)-1], ErrCompactProtocolCompressedPayloadInvalid, io.ErrUnexpectedEOF},
		{checksum, ErrCompactProtocolCompressedPayloadInvalid, gzip.ErrChecksum},
		{append(bytes.Clone(valid), 0), ErrCompactProtocolCompressedPayloadInvalid, nil},
		{append(bytes.Clone(valid), valid...), ErrCompactProtocolCompressedPayloadInvalid, nil},
		{oversize, ErrCompactProtocolDecompressedPayloadTooLarge, nil},
	} {
		got, err := protocol.decodePayload(CompactFrameFlagPayloadCompressed, tc.input)
		if got != nil || !errors.Is(err, tc.want) || (tc.cause != nil && !errors.Is(err, tc.cause)) {
			t.Fatalf("length %d: got %v, want %v with cause %v", len(tc.input), err, tc.want, tc.cause)
		}
		got, err = protocol.decodePayload(CompactFrameFlagPayloadCompressed, valid)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("recovery failed: %v, %q", err, got)
		}
	}
}

func TestRPD132Idle(t *testing.T) {
	read := (rpd132Case{"batch", 12288}).runner(t)
	first := read()
	// The overlay observes its idle entry across the same forced GC.
	runtime.GC()
	if !bytes.Equal(first, read()) {
		t.Fatal("collection changed decoded data")
	}
}

func TestRPD132Concurrent(t *testing.T) {
	for _, tc := range rpd132Cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			read := tc.runner(t)
			for range 16 {
				read()
			}
		})
	}
}

func BenchmarkRPD132Read(b *testing.B) {
	for _, tc := range rpd132Cases {
		b.Run(tc.name, func(b *testing.B) {
			read := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				read()
			}
		})
	}
}
