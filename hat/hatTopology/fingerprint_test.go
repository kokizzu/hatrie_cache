package hatTopology

import (
	"hash/fnv"
	"io"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// Frozen at f62161739 to check field order, delimiters and number formatting.
func fingerprintControl(normalized ClusterTopology) string {
	normalized.Self = ""
	hash := fnv.New64a()
	part := func(value string) { _, _ = io.WriteString(hash, value); _, _ = hash.Write([]byte{0}) }
	part(strconv.FormatUint(normalized.Version, 10))
	part(normalized.Mode)
	part(strconv.FormatUint(uint64(normalized.BucketCount), 10))
	part(strconv.FormatUint(normalized.FencingToken, 10))
	for _, bucketRange := range normalized.BucketRanges {
		part(strconv.FormatUint(uint64(bucketRange.Start), 10))
		part(strconv.FormatUint(uint64(bucketRange.End), 10))
		part(strconv.FormatUint(uint64(bucketRange.Shard), 10))
	}
	for _, node := range normalized.Nodes {
		part(node.ID)
		part(node.Address)
		part(node.GRPCAddress)
		part(node.Role)
		part(node.Region)
	}
	for _, shard := range normalized.Shards {
		part(strconv.FormatUint(uint64(shard.ID), 10))
		part(shard.Primary)
		for _, replica := range shard.Replicas {
			part(replica)
		}
	}
	return strconv.FormatUint(hash.Sum64(), 16)
}

func TestNormalizeWithFingerprint(t *testing.T) {
	input := ClusterTopology{
		Nodes:  []TopologyNode{{ID: "b"}, {ID: " a "}},
		Shards: []TopologyShard{{Primary: "a", Replicas: []string{" b "}}},
	}
	before := Clone(input)
	want, err := Normalize(input)
	if err != nil {
		t.Fatal(err)
	}
	got, fingerprint, err := NormalizeWithFingerprint(input)
	if err != nil || !reflect.DeepEqual(got, want) || fingerprint != fingerprintControl(want) {
		t.Fatalf("unexpected topology or fingerprint: %+v %q %v", got, fingerprint, err)
	}
	got.Shards[0].Replicas[0] = "changed"
	if !reflect.DeepEqual(input, before) {
		t.Fatal("mutated input")
	}
	input.Shards[0].Primary = "missing"
	got, fingerprint, err = NormalizeWithFingerprint(input)
	if err == nil || err.Error() != "hatriecache: topology shard primary is not registered" ||
		fingerprint != "" || !reflect.DeepEqual(got, ClusterTopology{}) {
		t.Fatalf("unexpected invalid result: %+v %q %v", got, fingerprint, err)
	}
}

func TestFingerprintNormalizedParity(t *testing.T) {
	for _, topology := range []ClusterTopology{
		{},
		SingleNodeTopology("n", "localhost:1"),
		{
			Version: ^uint64(0), Self: "ignored", Mode: TopologyModeSharded,
			BucketCount: ^uint32(0), FencingToken: ^uint64(0),
			BucketRanges: []TopologyBucketRange{{Start: 99, End: 100, Shard: ^uint32(0)}},
			Nodes: []TopologyNode{
				{ID: "a\x00b", Address: strings.Repeat("界", 128), GRPCAddress: "grpc", Role: "r", Region: "\xff"},
				{},
			},
			Shards: []TopologyShard{{ID: ^uint32(0), Primary: "p", Replicas: []string{"", "x", "x"}}},
		},
	} {
		if got, want := fingerprintNormalized(topology), fingerprintControl(topology); got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}

func TestFingerprintNormalizedAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		topology := ClusterTopology{Version: 1, Mode: TopologyModeSharded, BucketCount: uint32(n * 128), FencingToken: 123456}
		for i := range n {
			id := strconv.Itoa(1000 + i)
			topology.Nodes = append(topology.Nodes, TopologyNode{ID: id, Address: "node-" + id, Region: "east"})
			topology.Shards = append(topology.Shards, TopologyShard{ID: uint32(i), Primary: id})
			topology.BucketRanges = append(topology.BucketRanges, TopologyBucketRange{Start: uint32(i * 128), End: uint32(i*128 + 127), Shard: uint32(i)})
		}
		want := fingerprintControl(topology)
		cost := testing.AllocsPerRun(100, func() {
			if fingerprintNormalized(topology) != want {
				t.Fatal("fingerprint changed")
			}
		})
		if cost > 1 {
			t.Errorf("%d nodes: %.0f allocations, want at most one", n, cost)
		}
	}
}
