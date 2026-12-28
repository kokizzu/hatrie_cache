package hatSql

import (
	"encoding/json"
	"os"
	"testing"
)

// Anchor the profile below the harness and include every encoder allocation.
//
//go:noinline
func ipJSONProfileBatch(ip json.Marshaler, want string) bool {
	for range ipJSONProfileCalls {
		out, err := ip.MarshalJSON()
		if err != nil || string(out) != want {
			return false
		}
	}
	return true
}

const ipJSONProfileCalls = 1024

func TestSQLIPJSONProfile(t *testing.T) {
	if os.Getenv("HATRIE_IP_PROFILE") != "1" {
		t.Skip("use test-sql-ip-json-primary IP_JSON_PROFILE=1")
	}
	cases := ipJSONCases()
	profileJSONPairs(t, ipJSONProfileBatch, len(cases), func(i int) string { return cases[i].name },
		func(i int, candidate bool) (warm, batch func() bool) {
			tc := cases[i]
			ip := tc.ip
			if candidate {
				ip = tc.candidate()
			}
			want := `"` + tc.want + `"`
			return nil, func() bool { return ipJSONProfileBatch(ip, want) }
		})
}
