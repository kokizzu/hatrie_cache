package hatSql

import (
	"errors"
	"reflect"
	"testing"
	"unicode/utf8"

	"hatrie_cache/hat/hatDataStructure"
)

type ch039RawStringJSONAlias struct{}

func (ch039RawStringJSONAlias) MarshalJSON() ([]byte, error) {
	return []byte(`"same"`), nil
}

type ch039RawStringJSONFailure struct{}

func (ch039RawStringJSONFailure) MarshalJSON() ([]byte, error) {
	return nil, errCH039RawStringJSONFailure
}

var errCH039RawStringJSONFailure = errors.New("CH-039 test JSON marshaler failure")

type sqlAutoDistinctRawStringCandidateState struct {
	exactLimit int
	precision  uint8
	exact      map[string]struct{}
	rawStrings bool
	hll        *hatDataStructure.HyperLogLog
}

func newSQLAutoDistinctRawStringCandidateState(config sqlAutoDistinctConfig) (*sqlAutoDistinctRawStringCandidateState, error) {
	state := &sqlAutoDistinctRawStringCandidateState{
		exactLimit: config.exactLimit,
		precision:  config.precision,
		rawStrings: config.exactLimit > 0,
	}
	if config.exactLimit == 0 {
		sketch, err := hatDataStructure.NewHyperLogLog(config.precision)
		if err != nil {
			return nil, err
		}
		state.hll = &sketch
	}
	return state, nil
}

func (state *sqlAutoDistinctRawStringCandidateState) addValue(value interface{}) error {
	if value == nil {
		return nil
	}
	if state.hll != nil {
		encoded, err := sqlApproximateValueKey(value)
		if err != nil {
			return err
		}
		state.hll.AddJSONString(encoded)
		return nil
	}

	if state.rawStrings {
		if raw, ok := value.(string); ok && utf8.ValidString(raw) {
			if _, exists := state.exact[raw]; exists {
				return nil
			}
			if len(state.exact) < state.exactLimit {
				if state.exact == nil {
					state.exact = make(map[string]struct{})
				}
				state.exact[raw] = struct{}{}
				return nil
			}
			return state.promoteRawString(raw)
		}

		encoded, err := sqlApproximateValueKey(value)
		if err != nil {
			return err
		}
		if err := state.canonicalizeRawStrings(); err != nil {
			return err
		}
		return state.addCanonicalKey(encoded)
	}

	encoded, err := sqlApproximateValueKey(value)
	if err != nil {
		return err
	}
	return state.addCanonicalKey(encoded)
}

func (state *sqlAutoDistinctRawStringCandidateState) canonicalizeRawStrings() error {
	if !state.rawStrings {
		return nil
	}
	canonical := make(map[string]struct{}, len(state.exact))
	for raw := range state.exact {
		encoded, err := sqlApproximateValueKey(raw)
		if err != nil {
			return err
		}
		canonical[encoded] = struct{}{}
	}
	state.exact = canonical
	state.rawStrings = false
	return nil
}

func (state *sqlAutoDistinctRawStringCandidateState) addCanonicalKey(encoded string) error {
	if _, exists := state.exact[encoded]; exists {
		return nil
	}
	if len(state.exact) < state.exactLimit {
		if state.exact == nil {
			state.exact = make(map[string]struct{})
		}
		state.exact[encoded] = struct{}{}
		return nil
	}
	return state.promoteCanonicalKey(encoded)
}

func (state *sqlAutoDistinctRawStringCandidateState) promoteRawString(next string) error {
	sketch, err := hatDataStructure.NewHyperLogLog(state.precision)
	if err != nil {
		return err
	}
	for raw := range state.exact {
		encoded, err := sqlApproximateValueKey(raw)
		if err != nil {
			return err
		}
		sketch.AddJSONString(encoded)
	}
	nextEncoded, err := sqlApproximateValueKey(next)
	if err != nil {
		return err
	}
	sketch.AddJSONString(nextEncoded)
	state.hll = &sketch
	state.exact = nil
	state.rawStrings = false
	return nil
}

func (state *sqlAutoDistinctRawStringCandidateState) promoteCanonicalKey(next string) error {
	sketch, err := hatDataStructure.NewHyperLogLog(state.precision)
	if err != nil {
		return err
	}
	for encoded := range state.exact {
		sketch.AddJSONString(encoded)
	}
	sketch.AddJSONString(next)
	state.hll = &sketch
	state.exact = nil
	state.rawStrings = false
	return nil
}

func (state *sqlAutoDistinctRawStringCandidateState) count() uint64 {
	if state.hll != nil {
		return state.hll.Count()
	}
	return uint64(len(state.exact))
}

func TestSQLAutoDistinctRawStringCandidateParity(t *testing.T) {
	const precision = uint8(16)
	tests := []struct {
		name       string
		exactLimit int
		values     []interface{}
	}{
		{
			name:       "valid duplicate escaped and unicode strings",
			exactLimit: 16,
			values:     []interface{}{"same", "same", "line\nwith \"quotes\"", "💡", nil},
		},
		{
			name:       "mixed custom JSON collision",
			exactLimit: 16,
			values:     []interface{}{"same", ch039RawStringJSONAlias{}, "different"},
		},
		{
			name:       "invalid UTF-8 remains distinct from replacement character",
			exactLimit: 16,
			values:     []interface{}{"�", string([]byte{0xff}), "�"},
		},
		{
			name:       "exact-limit promotion preserves canonical HLL inputs",
			exactLimit: 2,
			values:     []interface{}{"a", "b", "c", "d", "a"},
		},
		{
			name:       "zero-limit HLL path",
			exactLimit: 0,
			values:     []interface{}{"same", "same", ch039RawStringJSONAlias{}},
		},
		{
			name:       "marshal error does not change state",
			exactLimit: 16,
			values:     []interface{}{"kept", ch039RawStringJSONFailure{}, "after error"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := sqlAutoDistinctConfig{exactLimit: test.exactLimit, precision: precision}
			production, err := newSQLAutoDistinctState(config)
			if err != nil {
				t.Fatalf("newSQLAutoDistinctState() error = %v", err)
			}
			candidate, err := newSQLAutoDistinctRawStringCandidateState(config)
			if err != nil {
				t.Fatalf("newSQLAutoDistinctRawStringCandidateState() error = %v", err)
			}

			for index, value := range test.values {
				wantErr := production.addValue(value)
				gotErr := candidate.addValue(value)
				if (wantErr == nil) != (gotErr == nil) {
					t.Fatalf("step %d addValue(%#v) errors differ: production=%v candidate=%v", index, value, wantErr, gotErr)
				}
				if wantErr != nil && wantErr.Error() != gotErr.Error() {
					t.Fatalf("step %d addValue(%#v) error = %q, production error = %q", index, value, gotErr, wantErr)
				}
				assertSQLAutoDistinctRawStringCandidateStateParity(t, production, candidate)
			}
		})
	}
}

func TestSQLAutoDistinctRawStringCandidateGroupedStateParity(t *testing.T) {
	const precision = uint8(16)
	rows := []SQLRow{
		{"region": "east", "value": "same"},
		{"region": "west", "value": "same"},
		{"region": "east", "value": "same"},
		{"region": "east", "value": ch039RawStringJSONAlias{}},
		{"region": "west", "value": string([]byte{0xff})},
	}
	for _, region := range []string{"east", "west"} {
		t.Run(region, func(t *testing.T) {
			config := sqlAutoDistinctConfig{exactLimit: 16, precision: precision}
			production, err := newSQLAutoDistinctState(config)
			if err != nil {
				t.Fatalf("newSQLAutoDistinctState() error = %v", err)
			}
			candidate, err := newSQLAutoDistinctRawStringCandidateState(config)
			if err != nil {
				t.Fatalf("newSQLAutoDistinctRawStringCandidateState() error = %v", err)
			}
			for index, row := range rows {
				if row["region"] != region {
					continue
				}
				value := row["value"]
				if err := production.addValue(value); err != nil {
					t.Fatalf("production addValue at row %d: %v", index, err)
				}
				if err := candidate.addValue(value); err != nil {
					t.Fatalf("candidate addValue at row %d: %v", index, err)
				}
				assertSQLAutoDistinctRawStringCandidateStateParity(t, production, candidate)
			}
		})
	}
}

func TestSQLAutoDistinctRawStringCandidatePublicExecutionParity(t *testing.T) {
	query := `SELECT AUTO_COUNT_DISTINCT(value, 16, 16) AS unique_count FROM CACHE('events')`
	rows := []SQLRow{
		{"value": "same"},
		{"value": "same"},
		{"value": "line\nwith \"quotes\""},
		{"value": "💡"},
		{"value": string([]byte{0xff})},
		{"value": "�"},
		{"value": ch039RawStringJSONAlias{}},
	}
	materialized, err := ExecuteSQLQuery(query, approximateAggregateSource(rows))
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	streamed, err := ExecuteSQLQuery(query, approximateAggregateStreamSource{rows: rows})
	if err != nil {
		t.Fatalf("streamed ExecuteSQLQuery() error = %v", err)
	}
	if !reflect.DeepEqual(streamed, materialized) {
		t.Fatalf("streamed result = %#v, materialized result = %#v", streamed, materialized)
	}
	if got, ok := materialized.Rows[0]["unique_count"].(uint64); !ok || got != 5 {
		t.Fatalf("unique_count = %#v, want 5 distinct canonical JSON keys", materialized.Rows[0]["unique_count"])
	}

	failureRows := []SQLRow{{"value": "kept"}, {"value": ch039RawStringJSONFailure{}}}
	_, materializedErr := ExecuteSQLQuery(query, approximateAggregateSource(failureRows))
	_, streamedErr := ExecuteSQLQuery(query, approximateAggregateStreamSource{rows: failureRows})
	if materializedErr == nil || streamedErr == nil {
		t.Fatalf("marshal errors = materialized %v, streamed %v; both must preserve the failure", materializedErr, streamedErr)
	}
	if materializedErr.Error() != streamedErr.Error() {
		t.Fatalf("marshal errors differ: materialized=%q streamed=%q", materializedErr, streamedErr)
	}
}

func assertSQLAutoDistinctRawStringCandidateStateParity(t *testing.T, production *sqlAutoDistinctState, candidate *sqlAutoDistinctRawStringCandidateState) {
	t.Helper()
	if got, want := candidate.count(), production.count(); got != want {
		t.Fatalf("candidate count = %d, production count = %d", got, want)
	}
	if (candidate.hll == nil) != (production.hll == nil) {
		t.Fatalf("candidate HLL active = %t, production HLL active = %t", candidate.hll != nil, production.hll != nil)
	}
	if candidate.hll != nil {
		if !reflect.DeepEqual(candidate.hll, production.hll) {
			t.Fatal("candidate HLL registers differ from canonical production HLL inputs")
		}
		return
	}

	canonicalCandidateKeys := make(map[string]struct{}, len(candidate.exact))
	for key := range candidate.exact {
		if candidate.rawStrings {
			encoded, err := sqlApproximateValueKey(key)
			if err != nil {
				t.Fatalf("sqlApproximateValueKey(%q) error = %v", key, err)
			}
			key = encoded
		}
		canonicalCandidateKeys[key] = struct{}{}
	}
	if !reflect.DeepEqual(canonicalCandidateKeys, production.exact) {
		t.Fatalf("candidate canonical keys = %#v, production exact keys = %#v", canonicalCandidateKeys, production.exact)
	}
}
