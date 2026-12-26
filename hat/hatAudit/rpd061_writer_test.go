package hatAudit

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	json "github.com/goccy/go-json"
)

type rpd061Writer struct {
	bytes.Buffer
	writes int
	err    error
}

func (w *rpd061Writer) Write(data []byte) (int, error) {
	w.writes++
	if w.err != nil {
		return 0, w.err
	}
	return w.Buffer.Write(data)
}

func TestRPD061Delivery(t *testing.T) {
	writeErr := errors.New("write")
	sinkErr := errors.New("sink")
	for _, sinks := range []bool{false, true} {
		writer := &rpd061Writer{err: writeErr}
		calls := 0
		var options AuditLoggerOptions
		if sinks {
			options.Sinks = []AuditSink{AuditSinkFunc(func(AuditEvent) error {
				calls++
				return sinkErr
			})}
		}
		logger, err := NewAuditLoggerWithOptions(writer, options)
		if err != nil {
			t.Fatal(err)
		}
		event := AuditEvent{Time: "fixed", Action: "read", OK: true}
		if err := logger.Log(event); err != writeErr || writer.writes != 1 || calls != len(options.Sinks) {
			t.Fatalf("writer failure: %v writes=%d sinks=%d", err, writer.writes, calls)
		}
		writer.err = nil
		event.Details = map[string]any{"invalid": make(chan int)}
		before := calls
		if err := logger.Log(event); err == nil || calls != before || writer.writes != 1 {
			t.Fatalf("encoding failure: %v writes=%d sinks=%d", err, writer.writes, calls)
		}
		event.Details = nil
		var want error
		if sinks {
			want = sinkErr
		}
		if err := logger.Log(event); err != want || writer.writes != 2 || calls != 2*len(options.Sinks) || len(logger.Recent(3)) != 3 {
			t.Fatalf("recovery: %v writes=%d recent=%d", err, writer.writes, len(logger.Recent(3)))
		}
		if got := writer.String(); got != `{"time":"fixed","action":"read","ok":true}`+"\n" {
			t.Fatalf("unexpected JSONL: %q", got)
		}
	}
}

func TestRPD061Writer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		event  AuditEvent
		redact bool
	}{
		{"plain", AuditEvent{Action: "read", OK: true}, false},
		{"escaped", AuditEvent{Action: "write", Key: "<&>\xff\n", Message: "\u2028\t"}, false},
		{"details", AuditEvent{Action: "update", Details: map[string]any{"z": 1, "a": "<&>"}}, false},
		{"large", AuditEvent{Action: "import", Message: strings.Repeat("x", 65536)}, false},
		{"redacted", AuditEvent{Action: "call", Key: "sample", Path: "/path?q=v"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := tc.event
			event.Time = "fixed"
			accepted := event
			if tc.redact {
				accepted = RedactAuditEvent(event)
			}
			data, err := json.Marshal(accepted)
			if err != nil {
				t.Fatal(err)
			}
			writer := &rpd061Writer{}
			opts := AuditLoggerOptions{RedactSensitive: tc.redact}
			logger, err := NewAuditLoggerWithOptions(writer, opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := logger.Log(event); err != nil || writer.writes != 1 ||
				!bytes.Equal(writer.Bytes(), append(data, '\n')) ||
				!reflect.DeepEqual(logger.Recent(1), []AuditEvent{accepted}) {
				t.Fatalf("JSONL delivery or retention changed: %v", err)
			}
			logger, err = NewAuditLoggerWithOptions(io.Discard, opts)
			if err != nil {
				t.Fatal(err)
			}
			log := func() {
				if err := logger.Log(event); err != nil {
					t.Fatal(err)
				}
			}
			for range MaxRecentAuditEvents {
				log()
			}
			t.Logf("allocs/op=%g", testing.AllocsPerRun(100, log))
		})
	}
}
