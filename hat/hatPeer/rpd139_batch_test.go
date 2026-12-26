package hatPeer

import (
	"bytes"
	"context"
	"testing"
)

func TestRPD139CountPrecedence(t *testing.T) {
	p, err := NewCompactProtocol(CompactProtocolOptions{MaxCommandBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Advertise 256 entries with only one complete entry. The first
	// command's size error precedes the missing second entry.
	for _, tc := range []struct {
		wire []byte
		want error
	}{
		{[]byte{1, 0x80, 2, 2, 'a', 'b', 0}, ErrCompactBatchCommandTooLarge},
		{[]byte{1, 0x80, 2, 2, 'a', 'b'}, ErrCompactBatchInvalid},
		{[]byte{1, 0x80, 2, 1, 'a', 0}, ErrCompactBatchInvalid},
		{[]byte{1, 0x81, 2}, ErrCompactBatchTooManyItems},
	} {
		if got, err := p.UnmarshalBatch(tc.wire); got != nil || err != tc.want {
			t.Fatalf("%x returned %v, %v, want nil, %v", tc.wire, got, err, tc.want)
		}
	}
}

func TestRPD139BatchOwnership(t *testing.T) {
	p, err := NewCompactProtocol(CompactProtocolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Inner lengths and counts accept redundant zero groups. The outer
	// protocol separately requires a minimal frame prefix.
	wire := []byte{1, 0x81, 0, 0x82, 0, 0, 0xff, 0x81, 0, 'x'}
	requests, err := p.UnmarshalBatch(wire)
	if err != nil || len(requests) != 1 {
		t.Fatalf("requests %v: %v", requests, err)
	}
	clear(wire)
	if !bytes.Equal(requests[0].Command, []byte{0, 0xff}) || string(requests[0].Payload) != "x" {
		t.Fatal("request data borrowed or normalized")
	}
	wire = []byte{1, 1, byte(CompactResponse), 0x80, 0, 1, 'R', 1, 'y'}
	responses, err := p.UnmarshalBatchResponses(wire)
	if err != nil || len(responses) != 1 {
		t.Fatalf("responses %v: %v", responses, err)
	}
	clear(wire)
	if string(responses[0].Command) != "R" || string(responses[0].Payload) != "y" || responses[0].ResponseSchemaID != 0 {
		t.Fatal("response data borrowed or changed")
	}
	if _, err := p.Read(bytes.NewReader([]byte{0x88, 0})); err != ErrCompactProtocolInvalidFrame {
		t.Fatalf("nonminimal outer length: %v", err)
	}
}

func TestRPD139BatchCallbacks(t *testing.T) {
	p, err := NewCompactProtocol(CompactProtocolOptions{MaxFrameBytes: 512, MaxCommandBytes: 8, MaxPayloadBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	input, err := p.MarshalBatch([]CompactBatchRequest{{Command: []byte("A")}, {Command: []byte("B")}})
	if err != nil {
		t.Fatal(err)
	}
	for _, oversized := range []bool{false, true} {
		var calls int
		buf := []byte{0}
		h, err := NewCompactBatchHandlerWithProtocol(func(_ context.Context, f CompactFrame) (CompactFrame, error) {
			calls++
			if f.RequestID != uint64(calls) {
				t.Fatalf("unexpected request ID %d on call %d", f.RequestID, calls)
			}
			buf[0] = byte(calls)
			if oversized && calls == 1 {
				return CompactFrame{Kind: CompactResponse, Payload: make([]byte, 65)}, nil
			}
			return CompactFrame{Kind: CompactResponse, Payload: buf}, nil
		}, p)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := h(context.Background(), CompactFrame{Kind: CompactRequest, RequestID: 7, Command: []byte(CompactBatchCommand), Payload: input})
		if calls != 2 {
			t.Fatalf("oversized=%v, got %d callbacks", oversized, calls)
		}
		if oversized {
			if err != ErrCompactBatchPayloadTooLarge || frame.Payload != nil {
				t.Fatalf("expected size error without partial output, got %v, %v", frame, err)
			}
			continue
		}
		if err != nil || frame.RequestID != 7 {
			t.Fatalf("outer response %v: %v", frame, err)
		}
		clear(buf)
		got, err := p.UnmarshalBatchResponses(frame.Payload)
		if err != nil || len(got) != 2 || !bytes.Equal(got[0].Payload, []byte{1}) || !bytes.Equal(got[1].Payload, []byte{2}) {
			t.Fatalf("lost callback snapshots: %v, %v", got, err)
		}
	}
}
