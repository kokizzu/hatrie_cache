package hatTopology

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
)

// ErrAutomaticBucketRebalanceInvalid reports an invalid input or a rebalance
// that cannot preserve the current replica contract.
var ErrAutomaticBucketRebalanceInvalid = errors.New("hatriecache: invalid automatic bucket rebalance")

// AutomaticBucketRebalanceOptions controls target-primary generation. A zero
// MaxPrimaryMoves permits every beneficial primary move. Maintenance nodes are
// excluded unless IncludeMaintenance is set.
type AutomaticBucketRebalanceOptions struct {
	MaxPrimaryMoves    int
	IncludeMaintenance bool
}

// AutomaticBucketRebalancePlan is a deterministic target topology plus the
// existing caller-executable bucket migration plans. Planning does not copy
// data or publish ownership; callers run Migrations through their transfer
// transport and coordinator before committing Target.
type AutomaticBucketRebalancePlan struct {
	Target               ClusterTopology
	Migrations           []BucketMigrationPlan
	BeforePrimaryBuckets map[string]uint32
	AfterPrimaryBuckets  map[string]uint32
	PrimaryMoves         int
}

type automaticRebalanceShard struct {
	index  int
	id     uint32
	weight uint32
}

// PlanAutomaticBucketRebalance derives a balanced primary assignment from the
// current bucket distribution. Virtual shards remain stable, so existing
// BucketMigrationCoordinator transfer and fencing semantics continue to apply.
func PlanAutomaticBucketRebalance(current ClusterTopology, options AutomaticBucketRebalanceOptions) (AutomaticBucketRebalancePlan, error) {
	if options.MaxPrimaryMoves < 0 {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: max primary moves must not be negative", ErrAutomaticBucketRebalanceInvalid)
	}
	normalized, err := Normalize(current)
	if err != nil {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: current topology: %v", ErrAutomaticBucketRebalanceInvalid, err)
	}
	if normalized.Mode != TopologyModeSharded || normalized.BucketCount == 0 || len(normalized.Shards) == 0 {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: topology must be sharded with buckets", ErrAutomaticBucketRebalanceInvalid)
	}
	nodes := eligibleRebalanceNodes(normalized.Nodes, options.IncludeMaintenance)
	if len(nodes) == 0 {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: no eligible primary nodes", ErrAutomaticBucketRebalanceInvalid)
	}
	if normalized.FencingToken == ^uint64(0) {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: fencing token overflow", ErrAutomaticBucketRebalanceInvalid)
	}

	weights := make(map[uint32]uint32, len(normalized.Shards))
	if len(normalized.BucketRanges) != 0 {
		// Normalize guarantees complete, disjoint ranges with registered shards.
		for _, span := range normalized.BucketRanges {
			weights[span.Shard] += span.End - span.Start + 1
		}
	} else {
		// Modulo routing assigns the last partial cycle in normalized order.
		n := uint32(len(normalized.Shards))
		cycles, extra := normalized.BucketCount/n, normalized.BucketCount%n
		for i, shard := range normalized.Shards {
			weight := cycles
			if uint32(i) < extra {
				weight++
			}
			weights[shard.ID] = weight
		}
	}

	before := rebalancePrimaryBucketLoads(normalized, weights)
	desired := automaticRebalancePrimaries(normalized.Shards, weights, nodes)
	// Normalize already copied nodes and ranges. Only shards change, and
	// migration planning still needs the original ownership for comparison.
	target := normalized
	target.Shards = make([]TopologyShard, len(normalized.Shards))
	target.FencingToken++
	actual := make(map[string]uint32, len(normalized.Nodes))
	for _, node := range normalized.Nodes {
		actual[node.ID] = 0
	}
	primaryMoves := 0
	for index, shard := range normalized.Shards {
		primary := desired[shard.ID]
		if primary == "" {
			return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: shard %d has no target primary", ErrAutomaticBucketRebalanceInvalid, shard.ID)
		}
		if primary != shard.Primary {
			if options.MaxPrimaryMoves > 0 && primaryMoves >= options.MaxPrimaryMoves {
				if _, ok := FindNode(nodes, shard.Primary); !ok {
					return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: move limit prevents evacuating primary %q", ErrAutomaticBucketRebalanceInvalid, shard.Primary)
				}
				primary = shard.Primary
			} else {
				primaryMoves++
			}
		}
		updated := shard
		updated.Primary = primary
		updated.Replicas = automaticRebalanceReplicas(shard, primary, nodes)
		if len(updated.Replicas) != len(shard.Replicas) {
			return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: shard %d cannot preserve %d replicas", ErrAutomaticBucketRebalanceInvalid, shard.ID, len(shard.Replicas))
		}
		target.Shards[index] = updated
		actual[primary] += weights[shard.ID]
	}
	if primaryMoves == 0 {
		target.FencingToken = normalized.FencingToken
	}
	migrations, err := planBucketMigrationsFromNormalized(normalized, target)
	if err != nil {
		return AutomaticBucketRebalancePlan{}, fmt.Errorf("%w: migration plan: %v", ErrAutomaticBucketRebalanceInvalid, err)
	}
	return AutomaticBucketRebalancePlan{
		Target:               target,
		Migrations:           migrations,
		BeforePrimaryBuckets: before,
		AfterPrimaryBuckets:  actual,
		PrimaryMoves:         primaryMoves,
	}, nil
}

// Normalize sorts nodes by ID. Callers only read the resulting slice.
func eligibleRebalanceNodes(nodes []TopologyNode, includeMaintenance bool) []TopologyNode {
	if includeMaintenance {
		return nodes
	}
	count := len(nodes)
	for i := range nodes {
		if nodes[i].Maintenance {
			count--
		}
	}
	if count == len(nodes) {
		return nodes
	}
	eligible := make([]TopologyNode, 0, count)
	for i := range nodes {
		if !nodes[i].Maintenance {
			eligible = append(eligible, nodes[i])
		}
	}
	return eligible
}

func rebalancePrimaryBucketLoads(topology ClusterTopology, weights map[uint32]uint32) map[string]uint32 {
	loads := make(map[string]uint32, len(topology.Nodes))
	for _, node := range topology.Nodes {
		loads[node.ID] = 0
	}
	for _, shard := range topology.Shards {
		loads[shard.Primary] += weights[shard.ID]
	}
	return loads
}

func automaticRebalancePrimaries(shards []TopologyShard, weights map[uint32]uint32, nodes []TopologyNode) map[uint32]string {
	loads := make(map[string]uint32, len(nodes))
	for _, node := range nodes {
		loads[node.ID] = 0
	}
	// Modulo routing already yields descending weights in shard ID order.
	// Check the order while computing loads so that case needs no scratch.
	ordered := true
	var previous uint32
	for i, shard := range shards {
		weight := weights[shard.ID]
		if i > 0 && (weight > previous || (weight == previous && shard.ID < shards[i-1].ID)) {
			ordered = false
		}
		previous = weight
		if _, exists := loads[shard.Primary]; exists {
			loads[shard.Primary] += weight
		}
	}
	var order []automaticRebalanceShard
	if !ordered {
		order = make([]automaticRebalanceShard, len(shards))
		for i, shard := range shards {
			order[i] = automaticRebalanceShard{index: i, id: shard.ID, weight: weights[shard.ID]}
		}
		slices.SortFunc(order, func(a, b automaticRebalanceShard) int {
			if a.weight != b.weight {
				return cmp.Compare(b.weight, a.weight)
			}
			return cmp.Compare(a.id, b.id)
		})
	}
	desired := make(map[uint32]string, len(shards))
	for i := range shards {
		index := i
		if !ordered {
			index = order[i].index
		}
		shard := shards[index]
		weight := weights[shard.ID]
		if current, exists := loads[shard.Primary]; exists {
			loads[shard.Primary] = current - weight
		}
		best := nodes[0].ID
		bestLoad := loads[best] + weight
		for j := 1; j < len(nodes); j++ {
			id := nodes[j].ID
			candidateLoad := loads[id] + weight
			if candidateLoad < bestLoad || (candidateLoad == bestLoad && id < best) {
				best = id
				bestLoad = candidateLoad
			}
		}
		desired[shard.ID] = best
		loads[best] += weight
	}
	return desired
}

// eligible is the planner's sorted list of nodes allowed by the maintenance policy.
func automaticRebalanceReplicas(shard TopologyShard, primary string, eligible []TopologyNode) []string {
	want := len(shard.Replicas)
	if want == 0 {
		return nil
	}
	if primary == shard.Primary {
		return append([]string(nil), shard.Replicas...)
	}
	result := make([]string, 0, want)
	seen := map[string]struct{}{primary: {}}
	appendReplica := func(nodeID string) {
		if _, exists := seen[nodeID]; exists {
			return
		}
		seen[nodeID] = struct{}{}
		result = append(result, nodeID)
	}
	if _, ok := FindNode(eligible, shard.Primary); ok {
		appendReplica(shard.Primary)
	}
	for _, replica := range shard.Replicas {
		if len(result) == want {
			return result
		}
		if _, ok := FindNode(eligible, replica); ok {
			appendReplica(replica)
		}
	}
	for i := range eligible {
		if len(result) == want {
			return result
		}
		appendReplica(eligible[i].ID)
	}
	// A maintenance replica may still be the only available copy. Keep it as a
	// last resort rather than silently reducing the configured replica count.
	for _, replica := range shard.Replicas {
		if len(result) >= want {
			break
		}
		appendReplica(replica)
	}
	return result
}
