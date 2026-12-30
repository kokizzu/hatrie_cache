package hatTopology

import (
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestNormalizeBucketRangeErrors(t *testing.T) {
	input := ClusterTopology{
		Nodes:       []TopologyNode{{ID: "a"}},
		Shards:      []TopologyShard{{Primary: "a"}},
		BucketCount: 4,
	}
	for _, tc := range []struct {
		ranges []TopologyBucketRange
		want   string
	}{
		{[]TopologyBucketRange{{2, 3, 0}, {0, 0, 0}, {1, 0, 1}}, "range start exceeds end"},
		{[]TopologyBucketRange{{2, 3, 0}, {0, 4, 1}}, "range exceeds bucket_count"},
		{[]TopologyBucketRange{{2, 3, 1}, {0, 4, 0}}, "range shard is not registered"},
		{[]TopologyBucketRange{{3, 3, 0}, {1, 1, 0}}, "ranges must start at zero"},
		{[]TopologyBucketRange{{0, 3, 0}, {0, 1, 0}}, "ranges must not overlap or leave gaps"},
		{[]TopologyBucketRange{{0, 0, 0}, {2, 2, 0}}, "ranges must not overlap or leave gaps"},
		{[]TopologyBucketRange{{0, 2, 0}}, "ranges must cover every bucket"},
	} {
		input.BucketRanges = tc.ranges
		before := Clone(input)
		got, err := Normalize(input)
		if err == nil || err.Error() != "hatriecache: topology bucket "+tc.want ||
			!reflect.DeepEqual(got, ClusterTopology{}) || !reflect.DeepEqual(input, before) {
			t.Fatalf("ranges %v: got %+v, %v, want %q", tc.ranges, got, err, tc.want)
		}
	}
}

func TestNormalizeBucketRangeAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{
			Nodes:       []TopologyNode{{ID: "a"}},
			Shards:      []TopologyShard{{Primary: "a"}},
			BucketCount: uint32(n * 2),
		}
		for i := range n {
			input.BucketRanges = append(input.BucketRanges, TopologyBucketRange{Start: uint32(2 * i), End: uint32(2*i + 1)})
		}
		want := slices.Clone(input.BucketRanges)
		for _, reverse := range []bool{false, true} {
			if reverse {
				slices.Reverse(input.BucketRanges)
			}
			before := Clone(input)
			cost := testing.AllocsPerRun(100, func() {
				got, err := Normalize(input)
				if err != nil || !slices.Equal(got.BucketRanges, want) {
					t.Fatalf("ranges=%d reverse=%v: unexpected result %v, %v", n, reverse, got.BucketRanges, err)
				}
			})
			if !reflect.DeepEqual(input, before) {
				t.Fatal("normalization changed caller ranges")
			}
			if cost > 3 {
				t.Errorf("ranges=%d reverse=%v: %.0f allocations, want at most three", n, reverse, cost)
			}
		}
	}
}

func TestNormalizeIDOrder(t *testing.T) {
	input := ClusterTopology{
		Self: " c ", Nodes: []TopologyNode{{ID: "b"}, {ID: " c "}, {ID: "a"}},
		Shards:      []TopologyShard{{ID: 3, Primary: "a"}, {ID: 5, Primary: "b"}, {ID: 1, Primary: "c"}},
		BucketCount: 1, BucketRanges: []TopologyBucketRange{{Shard: 5}},
	}
	check := func(want string) {
		t.Helper()
		before := Clone(input)
		got, err := Normalize(input)
		if !reflect.DeepEqual(input, before) {
			t.Fatal("input changed")
		}
		if want != "" {
			if err == nil || err.Error() != want {
				t.Fatalf("got %v, want %q", err, want)
			}
			return
		}
		if err != nil || got.Nodes[0].ID != "a" || got.Shards[0].ID != 1 || got.Self != "c" {
			t.Fatalf("unexpected normalization: %+v, %v", got, err)
		}
	}
	check("")
	input.Nodes[2] = TopologyNode{ID: " b ", Role: "bad"}
	check("hatriecache: duplicate topology node")
	input.Nodes[2] = TopologyNode{ID: "a"}
	input.Nodes = append(input.Nodes, TopologyNode{ID: "c"})
	check("hatriecache: duplicate topology node")
	input.Nodes = input.Nodes[:3]
	input.Shards = append(input.Shards, TopologyShard{ID: 3, Primary: "missing"})
	check("hatriecache: duplicate topology shard")
	input.Shards = input.Shards[:3]
	input.Shards[2].ID = 3
	check("hatriecache: duplicate topology shard")
	input.Shards[2].ID = 1
	input.Shards[0].Primary = "missing"
	check("hatriecache: topology shard primary is not registered")
	input.Shards[0].Primary = "a"
	input.BucketRanges = nil
	check("")
	input.Shards = append(input.Shards, TopologyShard{ID: 5, Primary: "missing"})
	check("hatriecache: duplicate topology shard")
	input = ClusterTopology{Nodes: input.Nodes}
	got, err := Normalize(input)
	if err != nil || got.Nodes[0].ID != "a" {
		t.Fatalf("unordered full replica: %+v, %v", got, err)
	}
	input.Nodes = append(input.Nodes, TopologyNode{ID: " b ", Role: "bad"})
	check("hatriecache: duplicate topology node")
}

func TestNormalizeIDAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{}
		for i := range n {
			input.Nodes = append(input.Nodes, TopologyNode{ID: strconv.Itoa(1000 + i)})
		}
		check := func(name, want string, limit float64) {
			t.Helper()
			cost := testing.AllocsPerRun(100, func() {
				_, err := Normalize(input)
				if (err == nil) != (want == "") || err != nil && err.Error() != want {
					t.Fatalf("%s: got %v, want %q", name, err, want)
				}
			})
			t.Logf("%s n=%d: %.0f allocations", name, n, cost)
			if cost > limit {
				t.Errorf("%s n=%d: %.0f allocations, want <=%.0f", name, n, cost, limit)
			}
		}
		check("nodes", "", 1)
		input.Nodes[0].ID = ""
		check("bad node", "hatriecache: topology node id is required", 2)
		input.Nodes = input.Nodes[:1]
		input.Nodes[0].ID = "a"
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a"})
		}
		check("shards", "", 2)
		input.Shards[0].Primary = "missing"
		check("bad shard", "hatriecache: topology shard primary is not registered", 3)
	}
}

func TestNormalizeReplicaOwnership(t *testing.T) {
	shared := []string{" c ", " ", "b"}
	input := ClusterTopology{
		Nodes: []TopologyNode{{ID: "c"}, {ID: " a "}, {ID: "b"}},
		Shards: []TopologyShard{
			{ID: 3, Primary: " a ", Replicas: shared},
			{ID: 2, Primary: "a", Replicas: shared},
			{ID: 1, Primary: "a", Replicas: []string{" "}},
		},
		BucketCount:  2,
		BucketRanges: []TopologyBucketRange{{Start: 1, End: 1, Shard: 3}, {Shard: 2}},
	}
	before := Clone(input)
	got, err := Normalize(input)
	if err != nil {
		t.Fatal(err)
	}
	if got.Shards[0].ID != 1 || got.Shards[0].Replicas != nil || cap(got.Shards) != len(input.Shards) {
		t.Fatalf("unexpected normalized shards: %+v", got.Shards)
	}
	for i, shard := range got.Shards[1:] {
		if shard.ID != uint32(i+2) || shard.Primary != "a" || cap(shard.Replicas) != 3 ||
			!reflect.DeepEqual(shard.Replicas[:3], []string{"b", "c", ""}) {
			t.Fatalf("unexpected normalized shard: %+v", shard)
		}
	}
	got.Shards[1].Replicas[0] = "changed"
	got.Nodes[0].ID = "changed"
	got.BucketRanges[0].Shard = 42
	if got.Shards[2].Replicas[0] != "b" || !reflect.DeepEqual(input, before) {
		t.Fatal("normalized output shares mutable storage")
	}
	for _, shards := range [][]TopologyShard{nil, {}} {
		full, err := Normalize(ClusterTopology{Nodes: input.Nodes, Shards: shards})
		if err != nil || !reflect.DeepEqual(full.Shards, shards) {
			t.Fatalf("full replica shards changed: %#v, %v", full.Shards, err)
		}
	}
}

func TestNormalizeReplicaErrorOrder(t *testing.T) {
	for _, tc := range []struct {
		replicas []string
		want     string
	}{
		{[]string{" b ", "b", "missing"}, "hatriecache: duplicate topology shard replica"},
		{[]string{"b", " ", " c ", "b", "missing"}, "hatriecache: duplicate topology shard replica"},
		{[]string{"c", "b", " c ", "missing"}, "hatriecache: duplicate topology shard replica"},
		{[]string{"c", "b", "missing", "c"}, "hatriecache: topology shard replica is not registered"},
		{[]string{"b", " a ", "missing"}, "hatriecache: duplicate topology shard replica"},
		{[]string{"missing", " a "}, "hatriecache: topology shard replica is not registered"},
	} {
		input := ClusterTopology{
			Nodes:  []TopologyNode{{ID: "a"}, {ID: "b"}, {ID: "c"}},
			Shards: []TopologyShard{{Primary: "a", Replicas: tc.replicas}, {Primary: "missing"}},
		}
		before := Clone(input)
		got, err := Normalize(input)
		if err == nil || err.Error() != tc.want || !reflect.DeepEqual(got, ClusterTopology{}) || !reflect.DeepEqual(input, before) {
			t.Fatalf("got %+v, %v, want empty topology and %q with untouched input", got, err, tc.want)
		}
	}
}

func TestNormalizeReplicaWidth(t *testing.T) {
	for _, width := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "0"}}}
		var ids []string
		for i := range width {
			id := strconv.Itoa(1000 + i)
			ids = append(ids, id)
			input.Nodes = append(input.Nodes, TopologyNode{ID: id})
		}
		for i := range 8 {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "0"})
		}
		measure := func(want []string) float64 {
			before := Clone(input)
			cost := testing.AllocsPerRun(100, func() {
				got, err := Normalize(input)
				if err != nil || len(got.Shards) != len(input.Shards) {
					t.Fatalf("unexpected shards: %v", err)
				}
				for _, shard := range got.Shards {
					if !slices.Equal(shard.Replicas, want) {
						t.Fatalf("unexpected replicas on shard %d", shard.ID)
					}
				}
			})
			if !reflect.DeepEqual(input, before) {
				t.Fatal("modified shared input")
			}
			return cost
		}
		base := measure(nil)
		replicas := slices.Clone(ids)
		for i := range input.Shards {
			input.Shards[i].Replicas = replicas
		}
		for _, reverse := range []bool{false, true} {
			if reverse {
				slices.Reverse(replicas)
			}
			if cost := measure(ids); cost > base+float64(len(input.Shards)) {
				t.Errorf("width=%d reverse=%v: %.0f allocations, base %.0f, want at most one extra per shard", width, reverse, cost, base)
			}
		}
	}
}

func TestNormalizeReplicaAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}}}
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a"})
		}
		measure := func() float64 {
			return testing.AllocsPerRun(100, func() {
				if _, err := Normalize(input); err != nil {
					t.Fatal(err)
				}
			})
		}
		base := measure()
		for i := range input.Shards {
			input.Shards[i].Replicas = []string{"b"}
		}
		if cost := measure(); cost > base+float64(n) {
			t.Errorf("%d shards: %.0f allocations vs %.0f without replicas, want at most one extra per shard", n, cost, base)
		}
	}
}
