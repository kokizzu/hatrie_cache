package hatTopology_test

import (
	"strings"
	"testing"

	hatriecache "hatrie_cache/hat/hatTopology"
)

func TestFailureDomainPlacementValidation(t *testing.T) {
	tests := []struct {
		name    string
		domains []string
		minimum int
		wantErr string
	}{
		{name: "disabled", domains: []string{"", ""}, minimum: 0},
		{name: "distinct", domains: []string{"zone-a", "zone-b"}, minimum: 2},
		{name: "duplicate", domains: []string{"zone-a", "zone-a"}, minimum: 2, wantErr: "distinct failure domains"},
		{name: "unknown", domains: []string{"zone-a", ""}, minimum: 2, wantErr: "failure domain is required"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			topology := failureDomainTestTopology(test.domains)
			normalized, err := hatriecache.Normalize(topology)
			if err != nil {
				t.Fatalf("Normalize() error = %v", err)
			}
			if err := hatriecache.ValidateFailureDomainPlacement(normalized, test.minimum); err != nil {
				if test.wantErr == "" {
					t.Fatalf("ValidateFailureDomainPlacement() error = %v, want nil", err)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("ValidateFailureDomainPlacement() error = %v, want %q", err, test.wantErr)
				}
				return
			}
			if test.wantErr != "" {
				t.Fatalf("ValidateFailureDomainPlacement() error = nil, want %q", test.wantErr)
			}
		})
	}
}

func TestFailureDomainPlacementErrors(t *testing.T) {
	topology := failureDomainTestTopology([]string{" east ", "east"})
	topology.Nodes = append(topology.Nodes, hatriecache.TopologyNode{ID: "c", FailureDomain: " "})
	topology.Shards = []hatriecache.TopologyShard{
		{ID: 300, Primary: "c"},
		{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}},
	}
	check := func(minimum int, want string) {
		t.Helper()
		err := hatriecache.ValidateFailureDomainPlacement(topology, minimum)
		if err == nil && want == "" {
			return
		}
		if err == nil || err.Error() != want {
			t.Fatalf("got %v, want %q", err, want)
		}
	}
	check(2, "hatriecache: shard 2 requires at least 2 distinct failure domains, got 1")
	check(1, "hatriecache: shard 300 node \"c\" failure domain is required")
	topology.Shards[1].Replicas = []string{"node-b", "c"}
	check(1, "hatriecache: shard 2 node \"c\" failure domain is required")
	topology.Mode = hatriecache.TopologyModeFullReplica
	topology.Shards = nil
	check(1, "hatriecache: full replica topology node \"c\" failure domain is required")
	topology.Nodes[2].FailureDomain = "west"
	check(3, "hatriecache: full replica topology requires at least 3 distinct failure domains, got 2")
	check(2, "")
	topology.Nodes = nil
	check(1, "hatriecache: topology requires at least one node")
	check(-1, "")
}

func TestFailureDomainPlacementAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		topology := failureDomainTestTopology([]string{"east", "west"})
		topology.Shards = nil
		for i := range n {
			topology.Shards = append(topology.Shards, hatriecache.TopologyShard{
				ID: uint32(i), Primary: "node-a", Replicas: []string{"node-b"},
			})
		}
		base := testing.AllocsPerRun(100, func() {
			if _, err := hatriecache.Normalize(topology); err != nil {
				t.Fatal(err)
			}
		})
		cost := testing.AllocsPerRun(100, func() {
			if err := hatriecache.ValidateFailureDomainPlacement(topology, 2); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%d shards: %.0f allocations including %.0f for normalization", n, cost, base)
		if cost > base+1 {
			t.Errorf("%d shards: %.0f extra allocations, want at most one", n, cost-base)
		}
	}
}

func failureDomainTestTopology(domains []string) hatriecache.ClusterTopology {
	return hatriecache.ClusterTopology{
		Version: hatriecache.Version,
		Mode:    hatriecache.TopologyModeSharded,
		Nodes: []hatriecache.TopologyNode{
			{ID: "node-a", FailureDomain: domains[0]},
			{ID: "node-b", FailureDomain: domains[1]},
		},
		Shards: []hatriecache.TopologyShard{{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}}},
	}
}
