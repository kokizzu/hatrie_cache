package hatPeer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompactPeerListenerCapacityDuringHandshake(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		MaxConnections: 1,
		Authorize: func(ctx context.Context, _ net.Conn, _ CompactPeerHandshake) error {
			if calls.Add(1) == 1 {
				close(entered)
				select {
				case <-release:
					return ErrCompactPeerHandshakeRejected
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx) }()
	defer func() {
		_ = server.Close()
		select {
		case err := <-done:
			if !errors.Is(err, ErrCompactPeerListenerClosed) {
				t.Errorf("Serve: %v", err)
			}
		case <-ctx.Done():
			t.Error("listener did not stop")
		}
	}()
	dial := func() net.Conn {
		t.Helper()
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	expectClose := func(conn net.Conn) {
		t.Helper()
		deadline, _ := ctx.Deadline()
		if err := conn.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		if n, err := conn.Read(make([]byte, 1)); n != 0 || err != io.EOF {
			t.Fatalf("expected close without data, got %d bytes and %v", n, err)
		}
	}

	first := dial()
	defer first.Close()
	result := make(chan error, 1)
	go func() {
		_, err := PerformCompactPeerHandshake(ctx, first, CompactPeerHandshakeOptions{})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("authorization did not start")
	}
	second := dial()
	defer second.Close()
	expectClose(second)
	if s := server.Stats(); s.Accepted != 1 || s.Rejected != 1 || s.Active != 0 || s.HandshakeFailures != 0 || calls.Load() != 1 {
		t.Fatalf("saturated listener: %+v, authorizations %d", s, calls.Load())
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrCompactPeerHandshakeRejected) {
		t.Fatalf("expected authorization failure, got %v", err)
	}
	// The server releases its slot before closing the failed connection.
	expectClose(first)
	third := dial()
	defer third.Close()
	if _, err := PerformCompactPeerHandshake(ctx, third, CompactPeerHandshakeOptions{}); err != nil {
		t.Fatal(err)
	}
	if s := server.Stats(); s.Accepted != 2 || s.Rejected != 1 || s.AuthFailures != 1 || s.HandshakeFailures != 1 || calls.Load() != 2 {
		t.Fatalf("recovered listener: %+v, authorizations %d", s, calls.Load())
	}
}

func TestCompactPeerListenerNegotiatesAuthorizesAndServes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	var authCalls atomic.Int32
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		Handshake: CompactPeerHandshakeOptions{Features: 0x03, Timeout: time.Second},
		Authorize: func(context.Context, net.Conn, CompactPeerHandshake) error {
			authCalls.Add(1)
			return nil
		},
		Session: CompactPeerSessionOptions{
			Handler: func(_ context.Context, request CompactFrame) (CompactFrame, error) {
				return CompactFrame{Payload: append([]byte(nil), request.Payload...)}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewCompactPeerListener() error = %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(context.Background()) }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial() error = %v", err)
	}
	negotiated, err := PerformCompactPeerHandshake(context.Background(), conn, CompactPeerHandshakeOptions{Features: 0x07, Timeout: time.Second})
	if err != nil {
		t.Fatalf("PerformCompactPeerHandshake() error = %v", err)
	}
	if negotiated.Version != CompactPeerHandshakeVersion1 || negotiated.Features != 0x03 {
		t.Fatalf("negotiated handshake = %#v, want version 1 and intersected features", negotiated)
	}
	session, err := NewCompactPeerSession(conn, CompactPeerSessionOptions{})
	if err != nil {
		t.Fatalf("NewCompactPeerSession(client) error = %v", err)
	}
	response, err := session.Call(context.Background(), []byte("ECHO"), []byte("payload"))
	if err != nil {
		t.Fatalf("session.Call() error = %v", err)
	}
	if string(response.Payload) != "payload" {
		t.Fatalf("response payload = %q, want payload", response.Payload)
	}
	if got := authCalls.Load(); got != 1 {
		t.Fatalf("authorization calls = %d, want 1", got)
	}
	if err := session.Close(); err != nil {
		t.Fatalf("client session Close() error = %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("server Close() error = %v", err)
	}
	select {
	case err := <-serveDone:
		if !errors.Is(err, ErrCompactPeerListenerClosed) {
			t.Fatalf("Serve() error = %v, want closed error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after Close()")
	}
	stats := server.Stats()
	if stats.Accepted != 1 || stats.Negotiated != 1 || stats.AuthFailures != 0 || stats.Active != 0 {
		t.Fatalf("listener stats = %#v, want one negotiated inactive session", stats)
	}
}

func TestCompactPeerListenerRequiresAuthorization(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	defer listener.Close()
	if _, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{}); !errors.Is(err, ErrCompactPeerAuthorizationRequired) {
		t.Fatalf("NewCompactPeerListener() error = %v, want authorization error", err)
	}
}

func TestCompactPeerListenerRejectsUnsupportedVersion(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		Authorize: func(context.Context, net.Conn, CompactPeerHandshake) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewCompactPeerListener() error = %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(context.Background()) }()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial() error = %v", err)
	}
	if _, err := PerformCompactPeerHandshake(context.Background(), conn, CompactPeerHandshakeOptions{Version: CompactPeerHandshakeVersion1 + 1}); !errors.Is(err, ErrCompactPeerHandshakeRejected) {
		t.Fatalf("unsupported handshake error = %v, want rejection", err)
	}
	_ = conn.Close()
	if err := server.Close(); err != nil {
		t.Fatalf("server Close() error = %v", err)
	}
	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after Close()")
	}
	stats := server.Stats()
	if stats.HandshakeFailures != 1 || stats.Negotiated != 0 {
		t.Fatalf("listener stats = %#v, want one failed handshake", stats)
	}
}

func TestCompactPeerListenerRejectsUnauthorizedConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		Authorize: func(context.Context, net.Conn, CompactPeerHandshake) error {
			return errors.New("certificate is not trusted")
		},
	})
	if err != nil {
		t.Fatalf("NewCompactPeerListener() error = %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(context.Background()) }()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial() error = %v", err)
	}
	if _, err := PerformCompactPeerHandshake(context.Background(), conn, CompactPeerHandshakeOptions{}); !errors.Is(err, ErrCompactPeerHandshakeRejected) {
		t.Fatalf("unauthorized handshake error = %v, want rejection", err)
	}
	_ = conn.Close()
	if err := server.Close(); err != nil {
		t.Fatalf("server Close() error = %v", err)
	}
	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after Close()")
	}
	stats := server.Stats()
	if stats.AuthFailures != 1 || stats.HandshakeFailures != 1 || stats.Negotiated != 0 || stats.Active != 0 {
		t.Fatalf("listener stats = %#v, want one authorization failure and no session", stats)
	}
}

func TestCompactPeerListenerRequiresTLSWhenConfigured(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		RequireTLS: true,
		Authorize:  func(context.Context, net.Conn, CompactPeerHandshake) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewCompactPeerListener() error = %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(context.Background()) }()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial() error = %v", err)
	}
	if _, err := PerformCompactPeerHandshake(context.Background(), conn, CompactPeerHandshakeOptions{}); err == nil {
		t.Fatal("raw handshake unexpectedly succeeded with RequireTLS")
	}
	_ = conn.Close()
	if err := server.Close(); err != nil {
		t.Fatalf("server Close() error = %v", err)
	}
	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after Close()")
	}
	stats := server.Stats()
	if stats.HandshakeFailures != 1 || stats.AuthFailures != 0 || stats.Negotiated != 0 {
		t.Fatalf("listener stats = %#v, want one TLS policy failure", stats)
	}
}

func TestCompactPeerListenerValidatesBoundsAndVersion(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	defer listener.Close()
	authorize := func(context.Context, net.Conn, CompactPeerHandshake) error { return nil }
	for _, options := range []CompactPeerListenerOptions{
		{MaxConnections: -1, Authorize: authorize},
		{MaxConnections: maxCompactPeerListenerMaxConnections + 1, Authorize: authorize},
		{Handshake: CompactPeerHandshakeOptions{Timeout: -1}, Authorize: authorize},
		{Handshake: CompactPeerHandshakeOptions{Version: CompactPeerHandshakeVersion1 + 1}, Authorize: authorize},
	} {
		if _, err := NewCompactPeerListener(listener, options); !errors.Is(err, ErrCompactPeerListenerOptionsInvalid) {
			t.Fatalf("NewCompactPeerListener(%#v) error = %v, want options error", options, err)
		}
	}
}

func TestCompactPeerSessionOptionsForNegotiatedHandshake(t *testing.T) {
	configured := CompactPeerSessionOptions{
		Protocol: CompactProtocolOptions{CompressPayloadsAbove: 128},
	}

	withoutCompression := CompactPeerSessionOptionsForNegotiatedHandshake(configured, CompactPeerHandshake{
		Version: CompactPeerHandshakeVersion1,
	})
	if withoutCompression.Protocol.CompressPayloadsAbove != 0 {
		t.Fatalf("unnegotiated compression threshold = %d, want disabled", withoutCompression.Protocol.CompressPayloadsAbove)
	}
	if configured.Protocol.CompressPayloadsAbove != 128 {
		t.Fatalf("options were mutated: %#v", configured)
	}

	withCompression := CompactPeerSessionOptionsForNegotiatedHandshake(configured, CompactPeerHandshake{
		Version:  CompactPeerHandshakeVersion1,
		Features: CompactPeerFeaturePayloadCompression,
	})
	if withCompression.Protocol.CompressPayloadsAbove != 128 {
		t.Fatalf("negotiated compression threshold = %d, want 128", withCompression.Protocol.CompressPayloadsAbove)
	}
}

func TestCompactPeerListenerAdvertisesConfiguredCompression(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	defer listener.Close()
	server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
		Authorize: func(context.Context, net.Conn, CompactPeerHandshake) error { return nil },
		Session: CompactPeerSessionOptions{
			Protocol: CompactProtocolOptions{CompressPayloadsAbove: 128},
		},
	})
	if err != nil {
		t.Fatalf("NewCompactPeerListener() error = %v", err)
	}
	if server.options.Handshake.Features&CompactPeerFeaturePayloadCompression == 0 {
		t.Fatalf("listener handshake features = %#x, want compression feature", server.options.Handshake.Features)
	}
}

func TestCompactPeerListenerAppliesNegotiatedCompression(t *testing.T) {
	for _, test := range []struct {
		name           string
		features       uint32
		wantCompressed bool
	}{
		{name: "peer does not advertise", features: 0},
		{name: "peer advertises", features: CompactPeerFeaturePayloadCompression, wantCompressed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("net.Listen() error = %v", err)
			}
			defer listener.Close()
			server, err := NewCompactPeerListener(listener, CompactPeerListenerOptions{
				Authorize: func(context.Context, net.Conn, CompactPeerHandshake) error { return nil },
				Session: CompactPeerSessionOptions{
					Protocol: CompactProtocolOptions{CompressPayloadsAbove: 1},
					Handler: func(context.Context, CompactFrame) (CompactFrame, error) {
						return CompactFrame{Payload: bytes.Repeat([]byte("payload"), 256)}, nil
					},
				},
			})
			if err != nil {
				t.Fatalf("NewCompactPeerListener() error = %v", err)
			}
			serveDone := make(chan error, 1)
			go func() { serveDone <- server.Serve(context.Background()) }()

			conn, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatalf("net.Dial() error = %v", err)
			}
			defer conn.Close()
			negotiated, err := PerformCompactPeerHandshake(context.Background(), conn, CompactPeerHandshakeOptions{Features: test.features, Timeout: time.Second})
			if err != nil {
				t.Fatalf("PerformCompactPeerHandshake() error = %v", err)
			}
			if test.wantCompressed != (negotiated.Features&CompactPeerFeaturePayloadCompression != 0) {
				t.Fatalf("negotiated features = %#x, want compression=%t", negotiated.Features, test.wantCompressed)
			}
			protocol, err := NewCompactProtocol(CompactProtocolOptions{})
			if err != nil {
				t.Fatalf("NewCompactProtocol() error = %v", err)
			}
			if err := protocol.Write(conn, CompactFrame{
				Kind:      CompactRequest,
				RequestID: 1,
				Command:   []byte("ECHO"),
				Payload:   []byte("request"),
			}); err != nil {
				t.Fatalf("protocol.Write() error = %v", err)
			}
			response, err := protocol.Read(conn)
			if err != nil {
				t.Fatalf("protocol.Read() error = %v", err)
			}
			gotCompressed := response.Flags&CompactFrameFlagPayloadCompressed != 0
			if gotCompressed != test.wantCompressed {
				t.Fatalf("response flags = %#x, want compressed=%t", response.Flags, test.wantCompressed)
			}
			if !bytes.Equal(response.Payload, bytes.Repeat([]byte("payload"), 256)) {
				t.Fatalf("response payload was not restored")
			}
			if err := server.Close(); err != nil {
				t.Fatalf("server.Close() error = %v", err)
			}
			select {
			case err := <-serveDone:
				if !errors.Is(err, ErrCompactPeerListenerClosed) {
					t.Fatalf("Serve() error = %v, want closed error", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Serve() did not stop after Close()")
			}
		})
	}
}
