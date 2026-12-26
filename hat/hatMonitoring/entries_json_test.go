package hatMonitoring

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"hatrie_cache/internal/jsonwire"
)

type entriesJSONCase struct {
	name string
	page EntriesResponse
}

func entriesJSONCases() []entriesJSONCase {
	ttl := int64(123)
	escaped := Entry{Key: "<&>\n\"\\\u2028\u2029", Type: "string", TTLMillis: &ttl,
		OnDisk: true, SizeBytes: 17, ValuePreview: "\x00\xff日本語"}
	page := EntriesResponse{Entries: []Entry{escaped}, Limit: 1, HasMore: true,
		AfterKey: "\xff", NextAfterKey: escaped.Key}
	full := EntriesResponse{Entries: make([]Entry, 256), Limit: 256, HasMore: true,
		AfterKey: "before", NextAfterKey: "last", AfterKeyPresent: true, NextAfterKeyPresent: true}
	for i := range full.Entries {
		full.Entries[i] = Entry{Key: "key", Type: "string", SizeBytes: 5, ValuePreview: "hello"}
	}
	return []entriesJSONCase{
		{"nil", EntriesResponse{}},
		{"empty", EntriesResponse{Entries: []Entry{}}},
		{"emptyAfter", EntriesResponse{AfterKeyPresent: true}},
		{"emptyNext", EntriesResponse{NextAfterKeyPresent: true}},
		{"bothEmpty", EntriesResponse{AfterKeyPresent: true, NextAfterKeyPresent: true}},
		{"escaped", page},
		{"full", full},
	}
}

func entriesWire(page EntriesResponse) ([]byte, error) {
	b, err := jsonwire.Marshal(page)
	return append(b, '\n'), err
}

func entriesDirect(page EntriesResponse) ([]byte, error) {
	b, err := page.MarshalJSON()
	return append(b, '\n'), err
}

func TestEntriesJSONWire(t *testing.T) {
	for _, tc := range entriesJSONCases() {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := entriesWire(tc.page)
			if err != nil || !json.Valid(wire) || !bytes.HasSuffix(wire, []byte("}\n")) {
				t.Fatalf("invalid page: %v", err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(wire, &fields); err != nil {
				t.Fatal(err)
			}
			for key, present := range map[string]bool{
				"after_key":      tc.page.AfterKeyPresent || tc.page.AfterKey != "",
				"next_after_key": tc.page.NextAfterKeyPresent || tc.page.NextAfterKey != "",
			} {
				if _, ok := fields[key]; ok != present {
					t.Fatalf("%s presence = %t", key, ok)
				}
			}
			if (string(fields["entries"]) == "null") != (tc.page.Entries == nil) {
				t.Fatal("nil and empty entries differ")
			}
			direct, err := entriesDirect(tc.page)
			if err != nil || !bytes.Equal(wire, direct) {
				t.Fatalf("direct encoding differs: %v", err)
			}
			second, err := entriesDirect(tc.page)
			direct[0] = '!'
			if err != nil || !bytes.Equal(second, wire) {
				t.Fatal("direct output is not independent")
			}
		})
	}
}

func TestEntriesJSONEscapes(t *testing.T) {
	for i := range 256 {
		key := string([]byte{'\\', byte(i), '"', 0xff, '<', '&'})
		page := EntriesResponse{Entries: []Entry{{Key: key, ValuePreview: key}},
			AfterKey: key, NextAfterKey: key, Limit: ^uint64(0)}
		want, err := entriesWire(page)
		got, directErr := entriesDirect(page)
		if err != nil || directErr != nil || !bytes.Equal(want, got) {
			t.Fatalf("escape %02x: %v, %v", i, err, directErr)
		}
	}
}

type entriesEncoder func(EntriesResponse) ([]byte, error)

func TestEntriesJSONAllocations(t *testing.T) {
	if os.Getenv("HATRIE_ENTRIES_JSON_ALLOC") != "1" {
		t.Skip("isolated allocation screen only")
	}
	measure := func(page EntriesResponse, encode entriesEncoder) float64 {
		return testing.AllocsPerRun(100, func() {
			if _, err := encode(page); err != nil {
				t.Fatal(err)
			}
		})
	}
	cases := entriesJSONCases()
	for _, tc := range cases {
		for range 3 {
			if measure(tc.page, entriesWire) != measure(tc.page, entriesWire) {
				t.Fatalf("%s unstable allocation controls", tc.name)
			}
		}
	}
	for _, tc := range cases {
		for i := range 3 {
			left, right := entriesWire, entriesDirect
			if i%2 == 1 {
				left, right = right, left
			}
			a, b := measure(tc.page, left), measure(tc.page, right)
			if i%2 == 1 {
				a, b = b, a
			}
			t.Logf("%s pair=%d allocs=%.0f/%.0f", tc.name, i, a, b)
			if b >= a {
				t.Errorf("%s did not save an allocation", tc.name)
			}
		}
	}
}

func BenchmarkEntriesJSON(b *testing.B) {
	for _, tc := range entriesJSONCases() {
		b.Run(tc.name, func(b *testing.B) {
			run := func(encode entriesEncoder) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := encode(tc.page); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run("primary", run(entriesWire))
			b.Run("direct", run(entriesDirect))
		})
	}
}
