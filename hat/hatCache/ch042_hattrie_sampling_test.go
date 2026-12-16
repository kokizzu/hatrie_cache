package hatCache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"hatrie_cache/hat/hatSql"
)

type ch042MaterializedResolver struct {
	*HatTrie
}

func (ch042MaterializedResolver) ResolveSQLSampledSource(string, string, hatSql.SQLSampleRequest) ([]SQLRow, int, bool, error) {
	return nil, 0, false, nil
}

func TestCH042HatTrieTableSampleMatchesMaterializedResolver(t *testing.T) {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	rows := make([]map[string]interface{}, 97)
	for index := range rows {
		rows[index] = map[string]interface{}{
			"id":      index,
			"payload": "sample-row",
		}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal source rows: %v", err)
	}
	if err := trie.UpsertBytesChecked("events", data); err != nil {
		t.Fatalf("store source rows: %v", err)
	}

	queries := []string{
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (0) REPEATABLE (7)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (1) REPEATABLE (0)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (10) REPEATABLE (7)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (50) REPEATABLE (0)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (99) REPEATABLE (123456)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (100) REPEATABLE (7)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (1) REPEATABLE (0)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (13) REPEATABLE (11)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (96) REPEATABLE (11)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (97) REPEATABLE (11)`,
		`SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (128) REPEATABLE (11)`,
	}
	legacy := ch042MaterializedResolver{HatTrie: trie}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			direct, directErr := ExecuteSQLQuery(query, trie)
			materialized, materializedErr := ExecuteSQLQuery(query, legacy)
			if (directErr == nil) != (materializedErr == nil) {
				t.Fatalf("HatTrie error = %v, materialized error = %v", directErr, materializedErr)
			}
			if directErr != nil {
				if directErr.Error() != materializedErr.Error() {
					t.Fatalf("HatTrie error = %q, materialized error = %q", directErr, materializedErr)
				}
				return
			}
			if !reflect.DeepEqual(direct.Rows, materialized.Rows) {
				t.Fatalf("HatTrie rows = %#v, materialized rows = %#v", direct.Rows, materialized.Rows)
			}
		})
	}
}

func TestCH042HatTrieTableSamplePreservesFallbackAndRowBudget(t *testing.T) {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	legacy := ch042MaterializedResolver{HatTrie: trie}

	tests := []struct {
		name  string
		value []byte
		query string
		limit int
	}{
		{
			name:  "object source fallback",
			value: []byte(`{"id":42}`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (100) REPEATABLE (7)`,
		},
		{
			name:  "empty array",
			value: []byte(`[]`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (1) REPEATABLE (7)`,
		},
		{
			name:  "null top-level value",
			value: []byte(`null`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (0) REPEATABLE (7)`,
		},
		{
			name:  "null row and nested fields",
			value: []byte(`[null,{"id":2,"nested":{"score":4,"tags":["a","b"]}}]`),
			query: `SELECT nested FROM CACHE('events') TABLESAMPLE BERNOULLI (100) REPEATABLE (7)`,
		},
		{
			name:  "malformed source fallback",
			value: []byte(`[{"id":1},broken]`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (10) REPEATABLE (7)`,
		},
		{
			name:  "invalid array element fallback",
			value: []byte(`[{"id":1},2]`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (0) REPEATABLE (7)`,
		},
		{
			name:  "overflow in unselected row fallback",
			value: []byte(`[{"id":1e100000},{"id":2}]`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (0) REPEATABLE (7)`,
		},
		{
			name:  "trailing JSON value fallback",
			value: []byte(`[{"id":1}] true`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (100) REPEATABLE (7)`,
		},
		{
			name:  "full source row budget",
			value: []byte(`[{"id":1},{"id":2},{"id":3}]`),
			query: `SELECT id FROM CACHE('events') TABLESAMPLE RESERVOIR (1) REPEATABLE (7)`,
			limit: 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := trie.UpsertBytesChecked("events", test.value); err != nil {
				t.Fatalf("store source: %v", err)
			}
			options := SQLQueryOptions{MaxRows: test.limit}
			direct, directErr := ExecuteSQLQueryContext(context.Background(), test.query, trie, options)
			materialized, materializedErr := ExecuteSQLQueryContext(context.Background(), test.query, legacy, options)
			if (directErr == nil) != (materializedErr == nil) {
				t.Fatalf("HatTrie error = %v, materialized error = %v", directErr, materializedErr)
			}
			if directErr != nil {
				if directErr.Error() != materializedErr.Error() {
					t.Fatalf("HatTrie error = %q, materialized error = %q", directErr, materializedErr)
				}
				return
			}
			if !reflect.DeepEqual(direct.Rows, materialized.Rows) {
				t.Fatalf("HatTrie rows = %#v, materialized rows = %#v", direct.Rows, materialized.Rows)
			}
		})
	}
}

func TestCH042HatTrieSampledResolverPrototypeUsesStoragePath(t *testing.T) {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	rows := make([]map[string]interface{}, 97)
	for index := range rows {
		rows[index] = map[string]interface{}{"id": index, "payload": "sample-row"}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal source rows: %v", err)
	}
	if err := trie.UpsertBytesChecked("events", data); err != nil {
		t.Fatalf("store source rows: %v", err)
	}

	const query = `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (10) REPEATABLE (7)`
	candidate := &ch042HatTrieSampleResolver{trie: trie, useSampledPath: true}
	got, err := ExecuteSQLQuery(query, candidate)
	if err != nil {
		t.Fatalf("candidate query: %v", err)
	}
	legacy, err := ExecuteSQLQuery(query, ch042MaterializedResolver{HatTrie: trie})
	if err != nil {
		t.Fatalf("legacy query: %v", err)
	}
	if !reflect.DeepEqual(got.Rows, legacy.Rows) {
		t.Fatalf("candidate rows = %#v, legacy rows = %#v", got.Rows, legacy.Rows)
	}
	if candidate.sampledCalls == 0 || candidate.fullCalls != 0 {
		t.Fatalf("candidate did not use sampled storage path: sampled calls=%d full calls=%d", candidate.sampledCalls, candidate.fullCalls)
	}
}

type ch042SelectedSQLRow struct {
	index int
	row   SQLRow
}

// ResolveSQLSampledSource is a test-only prototype for the concrete CACHE
// sampler. It intentionally stays out of production until the registered
// A/A and candidate gates pass.
func (ht *HatTrie) ResolveSQLSampledSource(name, key string, request hatSql.SQLSampleRequest) ([]SQLRow, int, bool, error) {
	if ht == nil {
		return nil, 0, true, ErrNilHatTrie
	}
	if name != "CACHE" {
		return nil, 0, false, nil
	}
	if request.Mode == "BERNOULLI" {
		if request.Value < 0 || request.Value > 100 {
			return nil, 0, false, nil
		}
	} else if request.Mode == "RESERVOIR" {
		if request.Value < 1 {
			return nil, 0, false, nil
		}
	} else {
		return nil, 0, false, nil
	}

	plan, err := ht.SQLPartitionPruningPlan(name, key)
	if err != nil {
		return nil, 0, true, err
	}
	if plan.Pruned {
		partitions := ht.localPartitionSet()
		if partitions == nil || plan.Partition < 0 || plan.Partition >= len(partitions.tries) {
			return nil, 0, true, fmt.Errorf("CACHE(%q) has an invalid local partition route", key)
		}
		return partitions.tries[plan.Partition].ResolveSQLSampledSource(name, key, request)
	}

	data, err := ht.GetBytesChecked(key)
	if err != nil {
		return nil, 0, true, err
	}
	rows, inputRows, streamed := ch042StreamSQLSampleRows(data, request)
	if streamed {
		return rows, inputRows, true, nil
	}
	rows, err = ch042DecodeLegacySQLRows(key, data)
	if err != nil {
		return nil, 0, true, err
	}
	return ch042SampleMaterializedSQLRows(rows, request), len(rows), true, nil
}

func ch042StreamSQLSampleRows(data []byte, request hatSql.SQLSampleRequest) ([]SQLRow, int, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	opening, err := decoder.Token()
	if err != nil {
		return nil, 0, false
	}
	if delimiter, ok := opening.(json.Delim); !ok || delimiter != '[' {
		return nil, 0, false
	}

	selected := make([]ch042SelectedSQLRow, 0)
	inputRows := 0
	state := request.Seed
	for decoder.More() {
		var value interface{}
		if err := decoder.Decode(&value); err != nil {
			return nil, 0, false
		}
		var rowMap map[string]interface{}
		if value != nil {
			var ok bool
			rowMap, ok = value.(map[string]interface{})
			if !ok {
				return nil, 0, false
			}
		}

		index := inputRows
		inputRows++
		keep := false
		replace := -1
		switch request.Mode {
		case "BERNOULLI":
			if request.Value == 100 {
				keep = true
			} else if request.Value > 0 {
				keep = ch042SampleBounded(&state, 100) < uint64(request.Value)
			}
		case "RESERVOIR":
			if index < request.Value {
				keep = true
			} else {
				candidate := ch042SampleBounded(&state, uint64(index+1))
				if candidate < uint64(request.Value) {
					keep = true
					replace = int(candidate)
				}
			}
		default:
			return nil, 0, false
		}

		if keep {
			converted, ok := ch042ConvertJSONNumbers(rowMap)
			if !ok {
				return nil, 0, false
			}
			var row SQLRow
			if converted != nil {
				row = SQLRow(converted.(map[string]interface{}))
			}
			selectedRow := ch042SelectedSQLRow{index: index, row: row}
			if replace >= 0 {
				selected[replace] = selectedRow
			} else {
				selected = append(selected, selectedRow)
			}
		} else if !ch042ValidateJSONNumberRanges(rowMap) {
			return nil, 0, false
		}
	}
	closing, err := decoder.Token()
	if err != nil {
		return nil, 0, false
	}
	if delimiter, ok := closing.(json.Delim); !ok || delimiter != ']' {
		return nil, 0, false
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, 0, false
	}
	if inputRows == 0 {
		return nil, 0, true
	}
	if request.Mode == "BERNOULLI" && request.Value == 0 {
		return []SQLRow{}, inputRows, true
	}
	if request.Mode == "RESERVOIR" {
		sort.Slice(selected, func(left, right int) bool {
			return selected[left].index < selected[right].index
		})
	}
	rows := make([]SQLRow, len(selected))
	for index := range selected {
		rows[index] = selected[index].row
	}
	return rows, inputRows, true
}

func ch042ConvertJSONNumbers(value interface{}) (interface{}, bool) {
	switch typed := value.(type) {
	case json.Number:
		number, err := strconv.ParseFloat(typed.String(), 64)
		return number, err == nil
	case map[string]interface{}:
		for key, nested := range typed {
			converted, ok := ch042ConvertJSONNumbers(nested)
			if !ok {
				return nil, false
			}
			typed[key] = converted
		}
		return typed, true
	case []interface{}:
		for index, nested := range typed {
			converted, ok := ch042ConvertJSONNumbers(nested)
			if !ok {
				return nil, false
			}
			typed[index] = converted
		}
		return typed, true
	default:
		return value, true
	}
}

func ch042ValidateJSONNumberRanges(value interface{}) bool {
	switch typed := value.(type) {
	case json.Number:
		_, err := strconv.ParseFloat(typed.String(), 64)
		return err == nil
	case map[string]interface{}:
		for _, nested := range typed {
			if !ch042ValidateJSONNumberRanges(nested) {
				return false
			}
		}
	case []interface{}:
		for _, nested := range typed {
			if !ch042ValidateJSONNumberRanges(nested) {
				return false
			}
		}
	}
	return true
}

func ch042DecodeLegacySQLRows(key string, data []byte) ([]SQLRow, error) {
	if len(data) == 0 {
		return []SQLRow{}, nil
	}
	var array []SQLRow
	if err := json.Unmarshal(data, &array); err == nil {
		return array, nil
	}
	var object SQLRow
	if err := json.Unmarshal(data, &object); err == nil {
		return []SQLRow{object}, nil
	}
	return nil, fmt.Errorf("CACHE(%q) must contain a JSON object or an array of JSON objects", key)
}

func ch042SampleMaterializedSQLRows(rows []SQLRow, request hatSql.SQLSampleRequest) []SQLRow {
	if len(rows) == 0 {
		return nil
	}
	switch request.Mode {
	case "BERNOULLI":
		if request.Value == 0 {
			return []SQLRow{}
		}
		if request.Value == 100 {
			return append([]SQLRow(nil), rows...)
		}
		state := request.Seed
		out := make([]SQLRow, 0, len(rows)*request.Value/100)
		for _, row := range rows {
			if ch042SampleBounded(&state, 100) < uint64(request.Value) {
				out = append(out, row)
			}
		}
		return out
	case "RESERVOIR":
		count := request.Value
		if count >= len(rows) {
			return append([]SQLRow(nil), rows...)
		}
		selected := make([]ch042SelectedSQLRow, count)
		for index := 0; index < count; index++ {
			selected[index] = ch042SelectedSQLRow{index: index, row: rows[index]}
		}
		state := request.Seed
		for index := count; index < len(rows); index++ {
			candidate := ch042SampleBounded(&state, uint64(index+1))
			if candidate < uint64(count) {
				selected[candidate] = ch042SelectedSQLRow{index: index, row: rows[index]}
			}
		}
		sort.Slice(selected, func(left, right int) bool {
			return selected[left].index < selected[right].index
		})
		out := make([]SQLRow, len(selected))
		for index := range selected {
			out[index] = selected[index].row
		}
		return out
	}
	return nil
}

func ch042SampleBounded(state *uint64, bound uint64) uint64 {
	limit := ^uint64(0) - ^uint64(0)%bound
	for {
		value := ch042SampleNext(state)
		if value < limit {
			return value % bound
		}
	}
}

func ch042SampleNext(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	value := *state
	value = (value ^ value>>30) * 0xbf58476d1ce4e5b9
	value = (value ^ value>>27) * 0x94d049bb133111eb
	return value ^ value>>31
}

const (
	ch042HatTrieSampleHostCPULimitEnv = "HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"
	ch042HatTrieSamplePhaseEnv        = "HATRIE_CH042_HATTRIE_SAMPLE_PHASE"
	ch042HatTrieSamplePairs           = 6
	ch042HatTrieSampleResourceQueries = 16
	ch042HatTrieSampleArmDuration     = time.Second
	ch042HatTrieSampleLoadMax         = 8.0
	ch042HatTrieSampleRunMax          = 8
	ch042HatTrieSampleCPUs            = 32
)

type ch042HatTrieSampleHost struct {
	load1, load5, load15 float64
	runnable, total      int
	cpus                 int
}

type ch042HatTrieSampleArm struct {
	nsPerQuery        float64
	bytesPerQuery     float64
	allocsPerQuery    float64
	bytesP80PerQuery  float64
	allocsP80PerQuery float64
	queries           uint64
	checksum          uint64
}

type ch042HatTrieSampleResourceSample struct {
	bytes  uint64
	allocs uint64
}

type ch042HatTrieSampleResourceSummary struct {
	medianBytes  uint64
	p80Bytes     uint64
	medianAllocs uint64
	p80Allocs    uint64
}

type ch042HatTrieSampleResolver struct {
	trie           *HatTrie
	useSampledPath bool
	fullCalls      int
	sampledCalls   int
}

func (resolver *ch042HatTrieSampleResolver) ResolveSQLSource(name, key string) ([]SQLRow, error) {
	resolver.fullCalls++
	return resolver.trie.ResolveSQLSource(name, key)
}

func (resolver *ch042HatTrieSampleResolver) ResolveSQLSampledSource(name, key string, request hatSql.SQLSampleRequest) ([]SQLRow, int, bool, error) {
	resolver.sampledCalls++
	if !resolver.useSampledPath {
		return nil, 0, false, nil
	}
	sampled, ok := any(resolver.trie).(hatSql.SampledSourceResolver)
	if !ok {
		return nil, 0, false, nil
	}
	return sampled.ResolveSQLSampledSource(name, key, request)
}

func TestCH042HatTrieSamplingGateParsing(t *testing.T) {
	sample, failures, err := ch042HatTrieSampleInspectHost("8 8 8 8/32 100", 32)
	if err != nil || sample.runnable != 8 || sample.cpus != 32 || len(failures) != 0 {
		t.Fatalf("inclusive host sample = %+v, failures=%v, err=%v", sample, failures, err)
	}

	_, failures, err = ch042HatTrieSampleInspectHost("8.1 8.2 8.3 9/40 100", 16)
	if err != nil {
		t.Fatalf("over-limit sample: %v", err)
	}
	want := []string{"load1", "load5", "load15", "runnable", "cpus"}
	if !reflect.DeepEqual(failures, want) {
		t.Fatalf("over-limit failures = %v, want %v", failures, want)
	}
	for _, input := range []string{"", "1 1 1", "nan 1 1 1/4 4", "1 1 1 2/x 4"} {
		if _, _, err := ch042HatTrieSampleInspectHost(input, 32); err == nil {
			t.Errorf("malformed host sample %q was accepted", input)
		}
	}
}

func TestCH042HatTrieSamplingHostCPULimitUsesRunnerValue(t *testing.T) {
	t.Setenv(ch042HatTrieSampleHostCPULimitEnv, "32")

	got, err := ch042HatTrieSampleHostCPULimit()
	if err != nil {
		t.Fatalf("read pre-pin host CPU limit: %v", err)
	}
	if got != ch042HatTrieSampleCPUs {
		t.Fatalf("pre-pin host CPU limit = %d, want %d", got, ch042HatTrieSampleCPUs)
	}
}

func TestCH042HatTrieSamplingHostCPULimitRejectsInvalidRunnerValue(t *testing.T) {
	for _, value := range []string{"", "not-a-number", "0", "-1"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(ch042HatTrieSampleHostCPULimitEnv, value)
			if got, err := ch042HatTrieSampleHostCPULimit(); err == nil {
				t.Fatalf("invalid pre-pin host CPU limit %q accepted as %d", value, got)
			}
		})
	}
}

func TestCH042HatTrieTableSampleMeasurement(t *testing.T) {
	phase := os.Getenv(ch042HatTrieSamplePhaseEnv)
	if phase == "" {
		t.Skip("run only through the gated CH-042 HatTrie sampling target")
	}
	if phase != "control" && phase != "candidate" {
		t.Fatalf("unknown CH-042 measurement phase %q", phase)
	}
	if !ch042HatTrieSampleCheckLiveHost(t, "before setup") {
		t.Skip("host gate deferred the CH-042 schedule before setup")
	}

	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	rows := make([]map[string]interface{}, 10_000)
	for index := range rows {
		rows[index] = map[string]interface{}{"id": index, "payload": "sample-row"}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal source rows: %v", err)
	}
	if err := trie.UpsertBytesChecked("events", data); err != nil {
		t.Fatalf("store source rows: %v", err)
	}

	const query = `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (10) REPEATABLE (7)`
	control := &ch042HatTrieSampleResolver{trie: trie}
	candidate := &ch042HatTrieSampleResolver{trie: trie, useSampledPath: true}
	controlResult, err := ExecuteSQLQuery(query, control)
	if err != nil {
		t.Fatalf("control warm-up query: %v", err)
	}
	expectedChecksum, err := ch042HatTrieSampleChecksum(controlResult)
	if err != nil {
		t.Fatalf("control warm-up result: %v", err)
	}
	candidateResult, err := ExecuteSQLQuery(query, candidate)
	if err != nil {
		t.Fatalf("candidate warm-up query: %v", err)
	}
	candidateChecksum, err := ch042HatTrieSampleChecksum(candidateResult)
	if err != nil {
		t.Fatalf("candidate warm-up result: %v", err)
	}
	if candidateChecksum != expectedChecksum || !reflect.DeepEqual(candidateResult.Columns, controlResult.Columns) || !reflect.DeepEqual(candidateResult.Rows, controlResult.Rows) {
		t.Fatalf("candidate result differs from materialized control: candidate=%#v control=%#v", candidateResult, controlResult)
	}
	if phase == "candidate" && (candidate.sampledCalls == 0 || candidate.fullCalls != 0) {
		t.Fatalf("candidate did not use sampled storage path: sampled calls=%d full calls=%d", candidate.sampledCalls, candidate.fullCalls)
	}
	control.fullCalls, control.sampledCalls = 0, 0
	candidate.fullCalls, candidate.sampledCalls = 0, 0

	armA, armB := control, control
	if phase == "candidate" {
		armB = candidate
	}
	a := make([]ch042HatTrieSampleArm, ch042HatTrieSamplePairs)
	b := make([]ch042HatTrieSampleArm, ch042HatTrieSamplePairs)
	for pair := 0; pair < ch042HatTrieSamplePairs; pair++ {
		if !ch042HatTrieSampleCheckLiveHost(t, fmt.Sprintf("before pair %d", pair+1)) {
			t.Skip("host gate deferred the CH-042 schedule; partial samples are not a result")
		}
		if pair%2 == 0 {
			a[pair], err = ch042HatTrieSampleRunArm(query, armA, expectedChecksum)
			if err == nil {
				b[pair], err = ch042HatTrieSampleRunArm(query, armB, expectedChecksum)
			}
		} else {
			b[pair], err = ch042HatTrieSampleRunArm(query, armB, expectedChecksum)
			if err == nil {
				a[pair], err = ch042HatTrieSampleRunArm(query, armA, expectedChecksum)
			}
		}
		if err != nil {
			t.Fatalf("pair %d query: %v", pair+1, err)
		}
		if a[pair].checksum != b[pair].checksum {
			t.Fatalf("pair %d output checksum differs: A=%016x B=%016x", pair+1, a[pair].checksum, b[pair].checksum)
		}
		if phase == "control" && (a[pair].bytesPerQuery != b[pair].bytesPerQuery ||
			a[pair].allocsPerQuery != b[pair].allocsPerQuery ||
			a[pair].bytesP80PerQuery != b[pair].bytesP80PerQuery ||
			a[pair].allocsP80PerQuery != b[pair].allocsP80PerQuery) {
			t.Fatalf("control resource summaries differ in pair %d: median bytes %.0f/%.0f allocs %.0f/%.0f; p80 bytes %.0f/%.0f allocs %.0f/%.0f",
				pair+1, a[pair].bytesPerQuery, b[pair].bytesPerQuery, a[pair].allocsPerQuery, b[pair].allocsPerQuery,
				a[pair].bytesP80PerQuery, b[pair].bytesP80PerQuery, a[pair].allocsP80PerQuery, b[pair].allocsP80PerQuery)
		}
	}

	aNS := ch042HatTrieSampleValues(a, func(sample ch042HatTrieSampleArm) float64 { return sample.nsPerQuery })
	bNS := ch042HatTrieSampleValues(b, func(sample ch042HatTrieSampleArm) float64 { return sample.nsPerQuery })
	ratios := make([]float64, len(aNS))
	for index := range ratios {
		ratios[index] = aNS[index] / bNS[index]
	}
	aSpread, bSpread, ratioSpread := ch042HatTrieSampleSpread(aNS), ch042HatTrieSampleSpread(bNS), ch042HatTrieSampleSpread(ratios)
	t.Logf("phase=%s checksum=%016x ns_per_query A=%v B=%v A_over_B=%v spreads=%.4f/%.4f/%.4f", phase, expectedChecksum, aNS, bNS, ratios, aSpread, bSpread, ratioSpread)
	t.Logf("phase=%s median_bytes_per_query A=%v B=%v median_allocs_per_query A=%v B=%v", phase,
		ch042HatTrieSampleValues(a, func(sample ch042HatTrieSampleArm) float64 { return sample.bytesPerQuery }),
		ch042HatTrieSampleValues(b, func(sample ch042HatTrieSampleArm) float64 { return sample.bytesPerQuery }),
		ch042HatTrieSampleValues(a, func(sample ch042HatTrieSampleArm) float64 { return sample.allocsPerQuery }),
		ch042HatTrieSampleValues(b, func(sample ch042HatTrieSampleArm) float64 { return sample.allocsPerQuery }))
	t.Logf("phase=%s p80_bytes_per_query A=%v B=%v p80_allocs_per_query A=%v B=%v", phase,
		ch042HatTrieSampleValues(a, func(sample ch042HatTrieSampleArm) float64 { return sample.bytesP80PerQuery }),
		ch042HatTrieSampleValues(b, func(sample ch042HatTrieSampleArm) float64 { return sample.bytesP80PerQuery }),
		ch042HatTrieSampleValues(a, func(sample ch042HatTrieSampleArm) float64 { return sample.allocsP80PerQuery }),
		ch042HatTrieSampleValues(b, func(sample ch042HatTrieSampleArm) float64 { return sample.allocsP80PerQuery }))
	if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
		t.Fatalf("measurement spread exceeded 5%%; close this schedule before using its result")
	}
	if phase == "candidate" {
		for pair := range a {
			if b[pair].bytesPerQuery > a[pair].bytesPerQuery || b[pair].allocsPerQuery > a[pair].allocsPerQuery ||
				b[pair].bytesP80PerQuery > a[pair].bytesP80PerQuery || b[pair].allocsP80PerQuery > a[pair].allocsP80PerQuery {
				t.Fatalf("candidate resources increased in pair %d: median bytes %.0f/%.0f allocs %.0f/%.0f; p80 bytes %.0f/%.0f allocs %.0f/%.0f",
					pair+1, a[pair].bytesPerQuery, b[pair].bytesPerQuery, a[pair].allocsPerQuery, b[pair].allocsPerQuery,
					a[pair].bytesP80PerQuery, b[pair].bytesP80PerQuery, a[pair].allocsP80PerQuery, b[pair].allocsP80PerQuery)
			}
		}
		if ch042HatTrieSampleMedian(aNS)/ch042HatTrieSampleMedian(bNS) < 1.05 {
			t.Fatalf("candidate did not meet the preregistered 5%% median latency gain")
		}
		if candidate.sampledCalls == 0 || candidate.fullCalls != 0 {
			t.Fatalf("candidate did not consistently use sampled storage path: sampled calls=%d full calls=%d", candidate.sampledCalls, candidate.fullCalls)
		}
	}
	if phase == "control" && (control.fullCalls == 0 || control.sampledCalls == 0) {
		t.Fatalf("control did not preserve the legacy materialized path: sampled calls=%d full calls=%d", control.sampledCalls, control.fullCalls)
	}
}

func ch042HatTrieSampleInspectHost(loadavg string, cpus int) (ch042HatTrieSampleHost, []string, error) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return ch042HatTrieSampleHost{}, nil, fmt.Errorf("loadavg must contain three load averages and runnable/total")
	}
	loads := [3]float64{}
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch042HatTrieSampleHost{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch042HatTrieSampleHost{}, nil, fmt.Errorf("runnable field must have the form running/total")
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return ch042HatTrieSampleHost{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable || cpus < 1 {
		return ch042HatTrieSampleHost{}, nil, fmt.Errorf("invalid runnable/total counts or CPU count")
	}
	sample := ch042HatTrieSampleHost{loads[0], loads[1], loads[2], runnable, total, cpus}
	failures := make([]string, 0, 5)
	for index, name := range []string{"load1", "load5", "load15"} {
		if loads[index] > ch042HatTrieSampleLoadMax {
			failures = append(failures, name)
		}
	}
	if runnable > ch042HatTrieSampleRunMax {
		failures = append(failures, "runnable")
	}
	if cpus != ch042HatTrieSampleCPUs {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func ch042HatTrieSampleHostCPULimit() (int, error) {
	value, ok := os.LookupEnv(ch042HatTrieSampleHostCPULimitEnv)
	if !ok {
		return 0, fmt.Errorf("missing pre-pin host CPU count from isolated optimization runner")
	}
	cpus, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid pre-pin host CPU count %q: %w", value, err)
	}
	if cpus < 1 {
		return 0, fmt.Errorf("invalid pre-pin host CPU count %q: must be positive", value)
	}
	return cpus, nil
}

func ch042HatTrieSampleCheckLiveHost(t *testing.T, stage string) bool {
	t.Helper()
	hostCPUs, err := ch042HatTrieSampleHostCPULimit()
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	if runtime.NumCPU() != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("host gate at %s: measurement runner requires one process CPU and GOMAXPROCS=1 (process_cpus=%d gomaxprocs=%d)", stage, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	}
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("host gate at %s: read /proc/loadavg: %v", stage, err)
	}
	sample, failures, err := ch042HatTrieSampleInspectHost(string(contents), hostCPUs)
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	if len(failures) > 0 {
		t.Logf("host_gate=defer stage=%s load=%.2f/%.2f/%.2f runnable=%d host_cpus=%d process_cpus=%d gomaxprocs=%d failed=%s", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, runtime.NumCPU(), runtime.GOMAXPROCS(0), strings.Join(failures, ","))
		return false
	}
	t.Logf("host_gate=pass stage=%s load=%.2f/%.2f/%.2f runnable=%d host_cpus=%d process_cpus=%d gomaxprocs=%d", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	return true
}

func ch042HatTrieSampleRunArm(query string, resolver SQLSourceResolver, expected uint64) (ch042HatTrieSampleArm, error) {
	resources, err := ch042HatTrieSampleMeasureResources(query, resolver, expected)
	if err != nil {
		return ch042HatTrieSampleArm{}, err
	}
	runtime.GC()
	started := time.Now()
	var queries uint64
	var lastChecksum uint64
	for time.Since(started) < ch042HatTrieSampleArmDuration {
		result, err := ExecuteSQLQuery(query, resolver)
		if err != nil {
			return ch042HatTrieSampleArm{}, err
		}
		lastChecksum, err = ch042HatTrieSampleChecksum(result)
		if err != nil {
			return ch042HatTrieSampleArm{}, err
		}
		if lastChecksum != expected {
			return ch042HatTrieSampleArm{}, fmt.Errorf("result checksum %016x differs from expected %016x", lastChecksum, expected)
		}
		queries++
	}
	elapsed := time.Since(started)
	if queries == 0 {
		return ch042HatTrieSampleArm{}, fmt.Errorf("arm completed no queries")
	}
	return ch042HatTrieSampleArm{
		nsPerQuery:        float64(elapsed.Nanoseconds()) / float64(queries),
		bytesPerQuery:     float64(resources.medianBytes),
		allocsPerQuery:    float64(resources.medianAllocs),
		bytesP80PerQuery:  float64(resources.p80Bytes),
		allocsP80PerQuery: float64(resources.p80Allocs),
		queries:           queries,
		checksum:          lastChecksum,
	}, nil
}

func ch042HatTrieSampleMeasureResources(query string, resolver SQLSourceResolver, expected uint64) (ch042HatTrieSampleResourceSummary, error) {
	previousGCPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previousGCPercent)
	runtime.GC()
	samples := make([]ch042HatTrieSampleResourceSample, ch042HatTrieSampleResourceQueries)
	for index := range samples {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		result, err := ExecuteSQLQuery(query, resolver)
		if err != nil {
			return ch042HatTrieSampleResourceSummary{}, err
		}
		checksum, err := ch042HatTrieSampleChecksum(result)
		if err != nil {
			return ch042HatTrieSampleResourceSummary{}, err
		}
		if checksum != expected {
			return ch042HatTrieSampleResourceSummary{}, fmt.Errorf("resource query checksum %016x differs from expected %016x", checksum, expected)
		}
		runtime.ReadMemStats(&after)
		samples[index] = ch042HatTrieSampleResourceSample{
			bytes:  after.TotalAlloc - before.TotalAlloc,
			allocs: after.Mallocs - before.Mallocs,
		}
	}
	return ch042HatTrieSampleSummarizeResources(samples), nil
}

func ch042HatTrieSampleSummarizeResources(samples []ch042HatTrieSampleResourceSample) ch042HatTrieSampleResourceSummary {
	if len(samples) == 0 {
		return ch042HatTrieSampleResourceSummary{}
	}
	bytesPerQuery := make([]uint64, len(samples))
	allocsPerQuery := make([]uint64, len(samples))
	for index, sample := range samples {
		bytesPerQuery[index] = sample.bytes
		allocsPerQuery[index] = sample.allocs
	}
	sort.Slice(bytesPerQuery, func(left, right int) bool { return bytesPerQuery[left] < bytesPerQuery[right] })
	sort.Slice(allocsPerQuery, func(left, right int) bool { return allocsPerQuery[left] < allocsPerQuery[right] })
	medianIndex := len(samples) / 2
	p80Index := (len(samples)*4+4)/5 - 1
	return ch042HatTrieSampleResourceSummary{
		medianBytes:  bytesPerQuery[medianIndex],
		p80Bytes:     bytesPerQuery[p80Index],
		medianAllocs: allocsPerQuery[medianIndex],
		p80Allocs:    allocsPerQuery[p80Index],
	}
}

func ch042HatTrieSampleChecksum(result SQLQueryResult) (uint64, error) {
	if len(result.Columns) != 1 || result.Columns[0] != "id" {
		return 0, fmt.Errorf("result columns = %v, want [id]", result.Columns)
	}
	checksum := uint64(1469598103934665603)
	for index, row := range result.Rows {
		var id int64
		switch value := row["id"].(type) {
		case int64:
			id = value
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) || math.Trunc(value) != value || value < -(1<<53) || value > 1<<53 {
				return 0, fmt.Errorf("result row %d id %v is not an exact integral number", index, value)
			}
			id = int64(value)
		default:
			return 0, fmt.Errorf("result row %d id has type %T, want int64 or exact integral float64", index, row["id"])
		}
		checksum ^= uint64(id)
		checksum *= 1099511628211
	}
	return checksum, nil
}

func TestCH042HatTrieSampleChecksumAcceptsJSONNumberIDs(t *testing.T) {
	int64Result := SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": int64(7)}}}
	want, err := ch042HatTrieSampleChecksum(int64Result)
	if err != nil {
		t.Fatalf("int64 checksum: %v", err)
	}

	for _, test := range []struct {
		name    string
		id      any
		wantErr bool
	}{
		{name: "json float", id: float64(7)},
		{name: "fractional float", id: float64(7.5), wantErr: true},
		{name: "large float", id: float64(1<<53) + 2, wantErr: true},
		{name: "non-finite float", id: math.NaN(), wantErr: true},
		{name: "string", id: "7", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": test.id}}}
			got, err := ch042HatTrieSampleChecksum(result)
			if test.wantErr {
				if err == nil {
					t.Fatalf("checksum accepted id %#v", test.id)
				}
				return
			}
			if err != nil {
				t.Fatalf("checksum rejected id %#v: %v", test.id, err)
			}
			if got != want {
				t.Fatalf("checksum = %d, want %d", got, want)
			}
		})
	}
}

func TestCH042HatTrieSampleResourcesUseFixedRepeatableBatch(t *testing.T) {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	rows := make([]map[string]interface{}, 128)
	for index := range rows {
		rows[index] = map[string]interface{}{"id": index, "payload": "resource-row"}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal source rows: %v", err)
	}
	if err := trie.UpsertBytesChecked("events", data); err != nil {
		t.Fatalf("store source rows: %v", err)
	}
	const query = `SELECT id FROM CACHE('events') TABLESAMPLE BERNOULLI (10) REPEATABLE (7)`
	resolver := &ch042HatTrieSampleResolver{trie: trie}
	warmup, err := ExecuteSQLQuery(query, resolver)
	if err != nil {
		t.Fatalf("warm-up query: %v", err)
	}
	expected, err := ch042HatTrieSampleChecksum(warmup)
	if err != nil {
		t.Fatalf("warm-up checksum: %v", err)
	}

	beforeCalls := resolver.fullCalls
	firstSummary, err := ch042HatTrieSampleMeasureResources(query, resolver, expected)
	if err != nil {
		t.Fatalf("first fixed resource batch: %v", err)
	}
	if got := resolver.fullCalls - beforeCalls; got != ch042HatTrieSampleResourceQueries {
		t.Fatalf("first resource batch made %d full-source calls, want %d", got, ch042HatTrieSampleResourceQueries)
	}

	beforeCalls = resolver.fullCalls
	secondSummary, err := ch042HatTrieSampleMeasureResources(query, resolver, expected)
	if err != nil {
		t.Fatalf("second fixed resource batch: %v", err)
	}
	if got := resolver.fullCalls - beforeCalls; got != ch042HatTrieSampleResourceQueries {
		t.Fatalf("second resource batch made %d full-source calls, want %d", got, ch042HatTrieSampleResourceQueries)
	}
	if firstSummary != secondSummary {
		t.Fatalf("same-source resource summaries differ: first=%+v second=%+v", firstSummary, secondSummary)
	}
}

func TestCH042HatTrieSampleResourceSummaryRejectsPersistentOverheadButToleratesSparseNoise(t *testing.T) {
	const sampleCount = ch042HatTrieSampleResourceQueries
	base := make([]ch042HatTrieSampleResourceSample, sampleCount)
	for index := range base {
		base[index] = ch042HatTrieSampleResourceSample{bytes: 1000, allocs: 10}
	}
	base[14] = ch042HatTrieSampleResourceSample{bytes: 1088, allocs: 12}
	base[15] = ch042HatTrieSampleResourceSample{bytes: 1088, allocs: 12}

	got := ch042HatTrieSampleSummarizeResources(base)
	if got.medianBytes != 1000 || got.p80Bytes != 1000 || got.medianAllocs != 10 || got.p80Allocs != 10 {
		t.Fatalf("two sparse counter outliers changed resource summary: %+v", got)
	}

	candidate := make([]ch042HatTrieSampleResourceSample, sampleCount)
	for index := range candidate {
		candidate[index] = ch042HatTrieSampleResourceSample{bytes: 1008, allocs: 11}
	}
	candidateSummary := ch042HatTrieSampleSummarizeResources(candidate)
	if candidateSummary.medianBytes <= got.medianBytes || candidateSummary.p80Bytes <= got.p80Bytes ||
		candidateSummary.medianAllocs <= got.medianAllocs || candidateSummary.p80Allocs <= got.p80Allocs {
		t.Fatalf("consistent candidate resource overhead was hidden: base=%+v candidate=%+v", got, candidateSummary)
	}
}

func ch042HatTrieSampleValues(samples []ch042HatTrieSampleArm, metric func(ch042HatTrieSampleArm) float64) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = metric(sample)
	}
	return values
}

func ch042HatTrieSampleSpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	if minimum <= 0 || math.IsNaN(minimum) || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func ch042HatTrieSampleMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	for index := 1; index < len(ordered); index++ {
		value := ordered[index]
		position := index
		for position > 0 && ordered[position-1] > value {
			ordered[position] = ordered[position-1]
			position--
		}
		ordered[position] = value
	}
	if len(ordered)%2 == 1 {
		return ordered[len(ordered)/2]
	}
	return (ordered[len(ordered)/2-1] + ordered[len(ordered)/2]) / 2
}
