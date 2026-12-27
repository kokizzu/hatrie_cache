package hatAudit

import (
	"bytes"
	"errors"
	"io"
	"os"
	"reflect"
	"runtime"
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

type rpd061Case struct {
	name   string
	event  AuditEvent
	redact bool
}

func rpd061Cases() []rpd061Case {
	return []rpd061Case{
		{"plain", AuditEvent{Action: "read", OK: true}, false},
		{"escaped", AuditEvent{Action: "write", Key: "<&>\xff\n", Message: "\u2028\t"}, false},
		{"details", AuditEvent{Action: "update", Details: map[string]any{"z": 1, "a": "<&>"}}, false},
		{"large", AuditEvent{Action: "import", Message: strings.Repeat("x", 65536)}, false},
		{"redacted", AuditEvent{Action: "call", Key: "sample", Path: "/path?q=v"}, true},
		{"sink", AuditEvent{Action: "read", OK: true}, false},
		{"writerless", AuditEvent{Action: "read", OK: true}, false},
	}
}

func (tc rpd061Case) logger(t testing.TB, writer io.Writer, sink AuditSinkFunc) *AuditLogger {
	t.Helper()
	opts := AuditLoggerOptions{RedactSensitive: tc.redact}
	switch tc.name {
	case "sink":
		opts.Sinks = []AuditSink{sink}
	case "writerless":
		writer = nil
	}
	logger, err := NewAuditLoggerWithOptions(writer, opts)
	if err != nil {
		t.Fatal(err)
	}
	return logger
}

func TestRPD061Writer(t *testing.T) {
	for _, tc := range rpd061Cases() {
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
			var delivered []AuditEvent
			logger := tc.logger(t, writer, func(got AuditEvent) error {
				delivered = append(delivered, got)
				return nil
			})
			var expected []AuditEvent
			if tc.name == "sink" {
				expected = []AuditEvent{accepted}
			}
			writes, line := 1, append(data, '\n')
			if tc.name == "writerless" {
				writes, line = 0, nil
			}
			if err := logger.Log(event); err != nil || writer.writes != writes ||
				!bytes.Equal(writer.Bytes(), line) || !reflect.DeepEqual(delivered, expected) ||
				!reflect.DeepEqual(logger.Recent(1), []AuditEvent{accepted}) {
				t.Fatalf("JSONL delivery or retention changed: %v", err)
			}
			logger = tc.logger(t, io.Discard, func(AuditEvent) error { return nil })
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

func TestRPD061Costs(t *testing.T) {
	name := os.Getenv("RPD061_COST")
	if name == "" {
		t.Skip("run make inspect-rpd061-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P with automatic GC disabled")
	}
	for _, tc := range rpd061Cases() {
		if tc.name != name {
			continue
		}
		logger := tc.logger(t, io.Discard, func(AuditEvent) error { return nil })
		event := tc.event
		event.Time = "fixed"
		run := func() {
			if err := logger.Log(event); err != nil {
				t.Fatal(err)
			}
		}
		for range MaxRecentAuditEvents + 2 {
			run()
		}
		var samples [10][2]uint64
		var before, after runtime.MemStats
		for i := range samples {
			runtime.ReadMemStats(&before)
			run()
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during Log")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("audit-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatalf("unknown event %q", name)
}

func BenchmarkRPD061Writer(b *testing.B) {
	for _, tc := range rpd061Cases() {
		b.Run(tc.name, func(b *testing.B) {
			logger := tc.logger(b, io.Discard, func(AuditEvent) error { return nil })
			event := tc.event
			event.Time = "fixed"
			for range MaxRecentAuditEvents {
				if err := logger.Log(event); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := logger.Log(event); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
