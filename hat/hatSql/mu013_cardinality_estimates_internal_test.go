package hatSql

import "testing"

func TestMU013IndexedScanEstimateMatchesFilterForSameSource(t *testing.T) {
	estimate := 5
	const defaultScanDetail = `CACHE("events") AS event`
	tests := []struct {
		name       string
		scanDetail string
		filter     string
		want       bool
	}{
		{name: "same alias", filter: "event.kind = 'hot'", want: true},
		{name: "parenthesized same alias", filter: "((event.kind = 'hot'))", want: true},
		{name: "alias with spaces around dot", filter: "event . kind = 'hot'", want: true},
		{name: "different alias", filter: "customer.kind = 'hot'", want: false},
		{name: "unqualified predicate", filter: "kind = 'hot'", want: false},
		{name: "alias text in string literal", filter: "note = 'event.kind'", want: false},
		{name: "quoted alias", scanDetail: `CACHE("events") AS "event"`, filter: `"event".kind = 'hot'`, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scanDetail := test.scanDetail
			if scanDetail == "" {
				scanDetail = defaultScanDetail
			}
			actual := SQLExplainStep{Node: "INDEX SCAN", Detail: scanDetail}
			planned := SQLExplainStep{Node: "FILTER", Detail: test.filter, EstimatedRows: &estimate}
			if got := sqlExplainCardinalityStepMatches(actual, planned); got != test.want {
				t.Fatalf("sqlExplainCardinalityStepMatches(%#v, %#v) = %t, want %t", actual, planned, got, test.want)
			}
		})
	}
}
