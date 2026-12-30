package hatTopology

import (
	"fmt"
	"slices"
	"strings"
)

// PartitionOwnership is an immutable-by-convention snapshot of the nodes that
// own one logical partition and the topology generation that authorizes it.
// It is derived from ClusterTopology and is intentionally separate from the
// topology JSON schema so older nodes can continue to read existing files.
type PartitionOwnership struct {
	ShardID             uint32   `json:"shard_id"`
	Primary             string   `json:"primary"`
	Replicas            []string `json:"replicas,omitempty"`
	TopologyFingerprint string   `json:"topology_fingerprint"`
	FencingToken        uint64   `json:"fencing_token,omitempty"`
}

// OwnershipForShard returns the current ownership snapshot for shardID. Full
// replica topologies expose their single logical partition as shard zero.
func (topology ClusterTopology) OwnershipForShard(shardID uint32) (PartitionOwnership, bool) {
	normalized, err := Normalize(topology)
	if err != nil {
		return PartitionOwnership{}, false
	}
	return partitionOwnershipForNormalizedShard(normalized, shardID)
}

// OwnershipForKey returns the ownership snapshot for the partition selected
// by key.
func (topology ClusterTopology) OwnershipForKey(key string) (PartitionOwnership, bool) {
	normalized, err := Normalize(topology)
	if err != nil {
		return PartitionOwnership{}, false
	}
	if normalized.Mode == TopologyModeFullReplica {
		return partitionOwnershipForNormalizedShard(normalized, 0)
	}
	shard, _, ok := normalized.selectOrderedShard(key, normalized.Shards)
	if !ok {
		return PartitionOwnership{}, false
	}
	return ownershipSnapshot(normalized, shard), true
}

func partitionOwnershipForNormalizedShard(topology ClusterTopology, shardID uint32) (PartitionOwnership, bool) {
	var shard TopologyShard
	if ModeFor(topology) == TopologyModeFullReplica {
		if shardID != 0 {
			return PartitionOwnership{}, false
		}
		var ok bool
		shard, ok = topology.FullReplicaShard()
		if !ok {
			return PartitionOwnership{}, false
		}
	} else {
		var found bool
		shard, found = findOwnershipShard(topology.Shards, shardID)
		if !found {
			return PartitionOwnership{}, false
		}
	}
	return ownershipSnapshot(topology, shard), true
}

func findOwnershipShard(shards []TopologyShard, id uint32) (TopologyShard, bool) {
	for _, shard := range shards {
		if shard.ID == id {
			return shard, true
		}
	}
	return TopologyShard{}, false
}

func ownershipSnapshot(topology ClusterTopology, shard TopologyShard) PartitionOwnership {
	return PartitionOwnership{
		ShardID:             shard.ID,
		Primary:             shard.Primary,
		Replicas:            append([]string(nil), shard.Replicas...),
		TopologyFingerprint: fingerprintNormalized(topology),
		FencingToken:        topology.FencingToken,
	}
}

// Owners returns primary first, followed by replicas, as an independent
// slice.
func (ownership PartitionOwnership) Owners() []string {
	owners := make([]string, 0, 1+len(ownership.Replicas))
	if ownership.Primary != "" {
		owners = append(owners, ownership.Primary)
	}
	return append(owners, ownership.Replicas...)
}

// IsPrimary reports whether nodeID is the write owner for the partition.
func (ownership PartitionOwnership) IsPrimary(nodeID string) bool {
	return strings.TrimSpace(nodeID) != "" && ownership.Primary == strings.TrimSpace(nodeID)
}

// IsOwner reports whether nodeID is the primary or one of the replicas.
func (ownership PartitionOwnership) IsOwner(nodeID string) bool {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return false
	}
	if ownership.Primary == nodeID {
		return true
	}
	for _, replica := range ownership.Replicas {
		if replica == nodeID {
			return true
		}
	}
	return false
}

// ValidatePartitionOwnership verifies that a snapshot still describes the
// current partition and topology generation.
func (topology ClusterTopology) ValidatePartitionOwnership(ownership PartitionOwnership) error {
	normalized, err := Normalize(topology)
	if err != nil {
		return err
	}
	full := normalized.Mode == TopologyModeFullReplica
	var expected TopologyShard
	var ok bool
	if full {
		ok = ownership.ShardID == 0
		expected.Primary = normalized.Self
		if expected.Primary == "" {
			expected.Primary = normalized.Nodes[0].ID
		}
	} else {
		expected, ok = findOwnershipShard(normalized.Shards, ownership.ShardID)
	}
	if !ok {
		return fmt.Errorf("hatriecache: partition %d is not present in topology", ownership.ShardID)
	}
	if ownership.Primary != expected.Primary {
		return fmt.Errorf("hatriecache: partition %d primary changed from %q to %q", ownership.ShardID, ownership.Primary, expected.Primary)
	}
	if full {
		ok = matchesFullReplicas(normalized.Nodes, ownership)
	} else {
		ok = slices.Equal(ownership.Replicas, expected.Replicas)
	}
	if !ok {
		return fmt.Errorf("hatriecache: partition %d replica set changed", ownership.ShardID)
	}
	if ownership.TopologyFingerprint != fingerprintNormalized(normalized) {
		return fmt.Errorf("hatriecache: partition %d topology fingerprint is stale", ownership.ShardID)
	}
	if ownership.FencingToken != normalized.FencingToken {
		return fmt.Errorf("hatriecache: partition %d fencing token is stale", ownership.ShardID)
	}
	return nil
}

// Normalization guarantees sorted unique node IDs and a registered primary.
func matchesFullReplicas(nodes []TopologyNode, ownership PartitionOwnership) bool {
	if len(ownership.Replicas) != len(nodes)-1 {
		return false
	}
	next := 0
	for i := range nodes {
		if nodes[i].ID == ownership.Primary {
			continue
		}
		if nodes[i].ID != ownership.Replicas[next] {
			return false
		}
		next++
	}
	return true
}

// ValidatePartitionWrite verifies that nodeID is the current primary and that
// the supplied fencing token belongs to the same ownership snapshot.
func (topology ClusterTopology) ValidatePartitionWrite(ownership PartitionOwnership, nodeID string, fencingToken uint64) error {
	if err := topology.ValidatePartitionOwnership(ownership); err != nil {
		return err
	}
	if !ownership.IsPrimary(nodeID) {
		return fmt.Errorf("hatriecache: node %q is not the primary for partition %d", strings.TrimSpace(nodeID), ownership.ShardID)
	}
	if fencingToken != ownership.FencingToken {
		return fmt.Errorf("hatriecache: partition %d fencing token %d does not match current token %d", ownership.ShardID, fencingToken, ownership.FencingToken)
	}
	return nil
}
