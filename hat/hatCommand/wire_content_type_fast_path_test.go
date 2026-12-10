package hatCommand

import (
	"strings"
	"testing"
)

func commandWireFormatFromContentTypeReferenceForTest(value string) (CommandWireFormat, bool) {
	mediaType, _, _ := strings.Cut(value, ";")
	mediaType = strings.TrimSpace(mediaType)
	if mediaType == "" {
		return CommandWireFormatJSON, true
	}
	switch {
	case strings.EqualFold(mediaType, commandWireContentTypeJSON), strings.EqualFold(mediaType, "text/json"):
		return CommandWireFormatJSON, true
	case strings.EqualFold(mediaType, commandWireContentTypeProtobuf),
		strings.EqualFold(mediaType, "application/protobuf"),
		strings.EqualFold(mediaType, "application/octet-stream"):
		return CommandWireFormatProtobuf, true
	default:
		return "", false
	}
}

func commandWireFormatFromContentTypeExactCandidateForTest(value string) (CommandWireFormat, bool) {
	switch value {
	case commandWireContentTypeJSON:
		return CommandWireFormatJSON, true
	case commandWireContentTypeProtobuf:
		return CommandWireFormatProtobuf, true
	default:
		return commandWireFormatFromContentTypeReferenceForTest(value)
	}
}

func TestCommandWireFormatFromContentTypeExactFastPathParity(t *testing.T) {
	tests := []struct {
		name   string
		value  string
		want   CommandWireFormat
		wantOK bool
	}{
		{name: "empty defaults to JSON", value: "", want: CommandWireFormatJSON, wantOK: true},
		{name: "exact JSON", value: commandWireContentTypeJSON, want: CommandWireFormatJSON, wantOK: true},
		{name: "exact protobuf", value: commandWireContentTypeProtobuf, want: CommandWireFormatProtobuf, wantOK: true},
		{name: "JSON parameter", value: "application/json; charset=utf-8", want: CommandWireFormatJSON, wantOK: true},
		{name: "mixed-case JSON and whitespace", value: " Application/JSON ; charset=utf-8", want: CommandWireFormatJSON, wantOK: true},
		{name: "text JSON alias", value: "text/json", want: CommandWireFormatJSON, wantOK: true},
		{name: "protobuf parameters and case", value: "Application/X-Protobuf ; proto=cache", want: CommandWireFormatProtobuf, wantOK: true},
		{name: "protobuf alias", value: "application/protobuf", want: CommandWireFormatProtobuf, wantOK: true},
		{name: "binary protobuf alias", value: "application/octet-stream", want: CommandWireFormatProtobuf, wantOK: true},
		{name: "whitespace defaults to JSON", value: " \t ", want: CommandWireFormatJSON, wantOK: true},
		{name: "unsupported type", value: "application/xml", wantOK: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want, wantOK := commandWireFormatFromContentTypeReferenceForTest(test.value)
			if want != test.want || wantOK != test.wantOK {
				t.Fatalf("frozen parser(%q) = %q/%t, want %q/%t", test.value, want, wantOK, test.want, test.wantOK)
			}

			live, liveOK := commandWireFormatFromContentType(test.value)
			if live != want || liveOK != wantOK {
				t.Fatalf("live parser(%q) = %q/%t, frozen = %q/%t", test.value, live, liveOK, want, wantOK)
			}

			candidate, candidateOK := commandWireFormatFromContentTypeExactCandidateForTest(test.value)
			if candidate != want || candidateOK != wantOK {
				t.Fatalf("test candidate(%q) = %q/%t, frozen = %q/%t", test.value, candidate, candidateOK, want, wantOK)
			}
		})
	}
}
