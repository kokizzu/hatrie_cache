package hatCommand

import "testing"

func TestCommandWireFormatFromAcceptPreference(t *testing.T) {
	tests := []struct {
		name     string
		accept   string
		fallback CommandWireFormat
		want     CommandWireFormat
		wantOK   bool
	}{
		{name: "empty JSON fallback", fallback: CommandWireFormatJSON, want: CommandWireFormatJSON, wantOK: true},
		{name: "empty protobuf fallback", fallback: CommandWireFormatProtobuf, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "exact JSON", accept: "application/json", fallback: CommandWireFormatProtobuf, want: CommandWireFormatJSON, wantOK: true},
		{name: "exact protobuf", accept: "application/x-protobuf", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "JSON has higher quality", accept: "application/json;q=0.8, application/x-protobuf;q=0.5", fallback: CommandWireFormatProtobuf, want: CommandWireFormatJSON, wantOK: true},
		{name: "protobuf has higher quality", accept: "application/json;q=0.5, application/x-protobuf;q=0.8", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "exact tie uses JSON fallback", accept: "application/json, application/x-protobuf", fallback: CommandWireFormatJSON, want: CommandWireFormatJSON, wantOK: true},
		{name: "exact tie uses protobuf fallback", accept: "application/json, application/x-protobuf", fallback: CommandWireFormatProtobuf, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "global wildcard uses JSON fallback", accept: "*/*;q=0.5", fallback: CommandWireFormatJSON, want: CommandWireFormatJSON, wantOK: true},
		{name: "application wildcard uses protobuf fallback", accept: "application/*;q=0.5", fallback: CommandWireFormatProtobuf, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "explicit zero overrides wildcard", accept: "application/json;q=0, */*;q=1", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "duplicate media type keeps highest quality", accept: "application/json;q=0.2, application/json;q=0.8, application/x-protobuf;q=0.6", fallback: CommandWireFormatProtobuf, want: CommandWireFormatJSON, wantOK: true},
		{name: "quality above one is clamped", accept: "application/json;q=2, application/x-protobuf;q=1", fallback: CommandWireFormatProtobuf, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "negative quality is clamped to zero", accept: "application/json;q=-1, application/x-protobuf;q=0.2", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "malformed quality is unacceptable", accept: "application/json;q=invalid", fallback: CommandWireFormatJSON, wantOK: false},
		{name: "NaN quality is unacceptable", accept: "application/json;q=NaN", fallback: CommandWireFormatJSON, wantOK: false},
		{name: "unknown fallback ties prefer protobuf", accept: "application/json, application/x-protobuf", fallback: CommandWireFormat("custom"), want: CommandWireFormatProtobuf, wantOK: true},
		{name: "text JSON alias", accept: "text/json", fallback: CommandWireFormatProtobuf, want: CommandWireFormatJSON, wantOK: true},
		{name: "protobuf alias", accept: "application/protobuf", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "binary protobuf alias", accept: "application/octet-stream", fallback: CommandWireFormatJSON, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "media types and parameters are case insensitive", accept: " APPLICATION/JSON ; Q=0.9 , application/x-protobuf ; q=0.1 ", fallback: CommandWireFormatProtobuf, want: CommandWireFormatJSON, wantOK: true},
		{name: "zero qualities reject all formats", accept: "application/json;q=0, application/x-protobuf;q=0", fallback: CommandWireFormatJSON, wantOK: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := commandWireFormatFromAccept(test.accept, test.fallback)
			if got != test.want || ok != test.wantOK {
				t.Fatalf("commandWireFormatFromAccept(%q, %q) = (%q, %t), want (%q, %t)", test.accept, test.fallback, got, ok, test.want, test.wantOK)
			}
			fastGot, fastOK := commandWireFormatFromAcceptExactFastPathForTest(test.accept, test.fallback)
			if fastGot != got || fastOK != ok {
				t.Fatalf("test-only exact fast path(%q, %q) = (%q, %t), production parser = (%q, %t)", test.accept, test.fallback, fastGot, fastOK, got, ok)
			}
		})
	}
}

func commandWireFormatFromAcceptExactFastPathForTest(value string, fallback CommandWireFormat) (CommandWireFormat, bool) {
	switch value {
	case commandWireContentTypeJSON:
		return CommandWireFormatJSON, true
	case commandWireContentTypeProtobuf:
		return CommandWireFormatProtobuf, true
	default:
		return commandWireFormatFromAccept(value, fallback)
	}
}

var commandWireAcceptBenchmarkFormat CommandWireFormat
var commandWireAcceptBenchmarkOK bool

func BenchmarkCommandWireFormatFromAccept(b *testing.B) {
	tests := []struct {
		name     string
		accept   string
		fallback CommandWireFormat
	}{
		{name: "two_entry_tie", accept: "application/json, application/x-protobuf", fallback: CommandWireFormatJSON},
		{name: "typical_quality", accept: "application/json;q=0.9, application/x-protobuf;q=0.7, */*;q=0.1", fallback: CommandWireFormatProtobuf},
		{name: "long_mixed", accept: "text/html;q=0.8, image/avif,image/webp,*/*;q=0.1, application/json;q=0.9, application/x-protobuf;q=0.7, application/octet-stream;q=0.3, application/protobuf;q=0.2, text/plain;q=0.4", fallback: CommandWireFormatJSON},
	}
	for _, test := range tests {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			var format CommandWireFormat
			var ok bool
			for iteration := 0; iteration < b.N; iteration++ {
				format, ok = commandWireFormatFromAccept(test.accept, test.fallback)
			}
			commandWireAcceptBenchmarkFormat = format
			commandWireAcceptBenchmarkOK = ok
		})
	}
}
