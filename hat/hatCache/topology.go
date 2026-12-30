package hatCache

import (
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"

	"hatrie_cache/hat/hatTopology"
)

const clusterTopologyVersion = hatTopology.Version

const (
	TopologyModeSharded     = hatTopology.TopologyModeSharded
	TopologyModeFullReplica = hatTopology.TopologyModeFullReplica
)

type ClusterTopology = hatTopology.ClusterTopology
type TopologyNode = hatTopology.TopologyNode
type TopologyShard = hatTopology.TopologyShard
type TopologyBucketRange = hatTopology.TopologyBucketRange
type TopologyRoute = hatTopology.TopologyRoute
type PartitionOwnership = hatTopology.PartitionOwnership
type TopologyCommit = hatTopology.TopologyCommit

// TopologyCommitResult reports whether a proposal changed the store or was
// already installed by an earlier retry.
type TopologyCommitResult struct {
	Applied             bool   `json:"applied"`
	AlreadyApplied      bool   `json:"already_applied"`
	PreviousFingerprint string `json:"previous_fingerprint"`
	CurrentFingerprint  string `json:"current_fingerprint"`
}

// TopologyStore stores a validated topology and optionally persists updates.
type TopologyStore struct {
	mu                  sync.RWMutex
	path                string
	topology            ClusterTopology
	fingerprint         string
	verifiesFingerprint bool
	hasMaintenance      bool
}

// SingleNodeTopology returns a valid one-node topology with sharding disabled.
func SingleNodeTopology(nodeID string, address string) ClusterTopology {
	return hatTopology.SingleNodeTopology(nodeID, address)
}

// OpenTopologyStore loads a topology file, or uses fallback when the path is
// empty or the file does not exist.
func OpenTopologyStore(path string, fallback ClusterTopology) (*TopologyStore, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return NewTopologyStore(fallback)
	}

	topology, err := LoadTopology(path)
	if errors.Is(err, os.ErrNotExist) {
		topology = fallback
	} else if err != nil {
		return nil, err
	}
	return newTopologyStore(path, topology)
}

// NewTopologyStore validates and stores topology in memory.
func NewTopologyStore(topology ClusterTopology) (*TopologyStore, error) {
	return newTopologyStore("", topology)
}

func newTopologyStore(path string, input ClusterTopology) (*TopologyStore, error) {
	topology, fingerprint, err := hatTopology.NormalizeWithFingerprint(input)
	if err != nil {
		return nil, err
	}
	return &TopologyStore{
		path:                path,
		topology:            topology,
		fingerprint:         fingerprint,
		verifiesFingerprint: normalizedTopologyVerifiesReplicationFingerprint(topology),
		hasMaintenance:      topologyHasMaintenance(topology),
	}, nil
}

// LoadTopology reads and validates topology JSON from disk.
func LoadTopology(path string) (ClusterTopology, error) {
	return hatTopology.LoadTopology(path)
}

// SaveTopology validates and writes topology JSON atomically.
func SaveTopology(path string, topology ClusterTopology) error {
	return hatTopology.SaveTopology(path, topology)
}

// Get returns a copy of the current topology.
func (store *TopologyStore) Get() ClusterTopology {
	if store == nil {
		return ClusterTopology{}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return cloneTopology(store.topology)
}

// TopologySnapshot implements hatTopology.TopologySnapshotProvider. The
// returned topology is normalized and independent from later store updates.
func (store *TopologyStore) TopologySnapshot() hatTopology.ClusterTopology {
	return store.Get()
}

func (store *TopologyStore) replicationSnapshot() (ClusterTopology, string) {
	if store == nil {
		return ClusterTopology{}, ""
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return cloneTopology(store.topology), store.fingerprint
}

func (store *TopologyStore) replicationRoutingGeneration() (ClusterTopology, string) {
	if store == nil {
		return ClusterTopology{}, ""
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	// Set replaces the normalized generation instead of mutating its backing.
	return store.topology, store.fingerprint
}

// Fingerprint returns a stable content hash for the current topology. The local
// Self field is ignored so the same cluster file can be compared across nodes.
func (store *TopologyStore) Fingerprint() string {
	if store == nil {
		return ""
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.fingerprint
}

// FencingToken returns the current topology fencing token.
func (store *TopologyStore) FencingToken() uint64 {
	if store == nil {
		return 0
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.topology.FencingToken
}

// VerifiesReplicationFingerprint reports whether the store has enough cluster
// routing metadata to reject replication from a different topology.
func (store *TopologyStore) VerifiesReplicationFingerprint() bool {
	if store == nil {
		return false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.verifiesFingerprint
}

// Set validates and stores topology, persisting it when the store has a path.
func (store *TopologyStore) Set(topology ClusterTopology) error {
	if store == nil {
		return errors.New("hatriecache: topology store is nil")
	}
	normalized, fingerprint, err := hatTopology.NormalizeWithFingerprint(topology)
	if err != nil {
		return err
	}
	verifiesFingerprint := normalizedTopologyVerifiesReplicationFingerprint(normalized)
	hasMaintenance := topologyHasMaintenance(normalized)

	store.mu.Lock()
	defer store.mu.Unlock()
	if current := store.topology.FencingToken; current > 0 && normalized.FencingToken < current {
		return fmt.Errorf("hatriecache: topology fencing token %d is older than current token %d", normalized.FencingToken, current)
	}
	if store.path != "" {
		if err := SaveTopology(store.path, normalized); err != nil {
			return err
		}
	}
	store.topology = normalized
	store.fingerprint = fingerprint
	store.verifiesFingerprint = verifiesFingerprint
	store.hasMaintenance = hasMaintenance
	return nil
}

// ApplyCommit atomically applies a CAS-style topology proposal. The proposal
// must match the current fingerprint and advance the fencing token. Repeating
// an already-applied proposal is successful and reports AlreadyApplied.
func (store *TopologyStore) ApplyCommit(commit TopologyCommit) (TopologyCommitResult, error) {
	return store.applyCommit(commit, nil)
}

// ApplyConsensusCommit applies a proposal only after a bound quorum decision
// has been produced by hatTopology.EvaluateTopologyConsensus.
func (store *TopologyStore) ApplyConsensusCommit(commit TopologyCommit, decision hatTopology.TopologyConsensusDecision) (TopologyCommitResult, error) {
	if !decision.Satisfied {
		return TopologyCommitResult{}, hatTopology.ErrTopologyConsensusUnsatisfied
	}
	return store.applyCommit(commit, &decision)
}

func (store *TopologyStore) applyCommit(commit TopologyCommit, decision *hatTopology.TopologyConsensusDecision) (TopologyCommitResult, error) {
	if decision == nil && store == nil {
		return TopologyCommitResult{}, errors.New("hatriecache: topology store is nil")
	}
	normalized, candidateFingerprint, err := hatTopology.NormalizeWithFingerprint(commit.Topology)
	// Consensus errors take precedence even on a nil store or an invalid
	// candidate, whose fingerprint is the empty string.
	if decision != nil {
		if decisionErr := hatTopology.ValidateTopologyConsensusDecision(*decision, commit.ExpectedFingerprint, candidateFingerprint); decisionErr != nil {
			return TopologyCommitResult{}, decisionErr
		}
	}
	if store == nil {
		return TopologyCommitResult{}, errors.New("hatriecache: topology store is nil")
	}
	if err != nil {
		return TopologyCommitResult{}, fmt.Errorf("%w: topology: %v", hatTopology.ErrTopologyCommitInvalid, err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	previousFingerprint := store.fingerprint
	if previousFingerprint == "" {
		// A zero-value store has no validated snapshot.
		err = commit.Validate(store.topology)
	} else {
		err = hatTopology.ValidateTopologyTransition(commit.ExpectedFingerprint, previousFingerprint, candidateFingerprint, store.topology.FencingToken, normalized.FencingToken)
	}
	if err != nil {
		return TopologyCommitResult{PreviousFingerprint: previousFingerprint, CurrentFingerprint: previousFingerprint}, err
	}
	if candidateFingerprint == previousFingerprint {
		return TopologyCommitResult{
			AlreadyApplied:      true,
			PreviousFingerprint: previousFingerprint,
			CurrentFingerprint:  previousFingerprint,
		}, nil
	}
	if store.path != "" {
		if err := SaveTopology(store.path, normalized); err != nil {
			return TopologyCommitResult{PreviousFingerprint: previousFingerprint, CurrentFingerprint: previousFingerprint}, err
		}
	}
	store.topology = normalized
	store.fingerprint = candidateFingerprint
	store.verifiesFingerprint = normalizedTopologyVerifiesReplicationFingerprint(normalized)
	store.hasMaintenance = topologyHasMaintenance(normalized)
	return TopologyCommitResult{
		Applied:             true,
		PreviousFingerprint: previousFingerprint,
		CurrentFingerprint:  candidateFingerprint,
	}, nil
}

// Route returns the shard selected for key by the current topology.
func (store *TopologyStore) Route(key string) (TopologyRoute, bool) {
	if store == nil {
		return TopologyRoute{}, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return normalizedTopologyRouteForKey(store.topology, key)
}

// OwnershipForShard returns a copy of the current ownership metadata for a
// logical partition.
func (store *TopologyStore) OwnershipForShard(shardID uint32) (PartitionOwnership, bool) {
	if store == nil {
		return PartitionOwnership{}, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return normalizedTopologyOwnershipForShard(store.topology, store.fingerprint, shardID)
}

// OwnershipForKey returns a copy of the current ownership metadata for key.
func (store *TopologyStore) OwnershipForKey(key string) (PartitionOwnership, bool) {
	if store == nil {
		return PartitionOwnership{}, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.topology.Mode == TopologyModeFullReplica {
		return normalizedTopologyOwnershipForShard(store.topology, store.fingerprint, 0)
	}
	shard, _, ok := normalizedShardForKey(store.topology, key)
	if !ok {
		return PartitionOwnership{}, false
	}
	return ownershipSnapshot(shard, store.fingerprint, store.topology.FencingToken), true
}

// normalizedTopologyOwnershipForShard reads a topology already normalized by
// TopologyStore. Keeping this path separate avoids rebuilding validation maps
// for every control-plane lookup while returning the same independent snapshot.
func normalizedTopologyOwnershipForShard(topology ClusterTopology, fingerprint string, shardID uint32) (PartitionOwnership, bool) {
	full := hatTopology.ModeFor(topology) == TopologyModeFullReplica
	shard, ok := ownershipShard(topology, shardID, full)
	if !ok {
		return PartitionOwnership{}, false
	}
	snapshot := ownershipSnapshot(shard, fingerprint, topology.FencingToken)
	if full {
		// Grow from nil just as the snapshot copy would, leaving a
		// single-node replica list nil.
		replicas := slices.Grow(snapshot.Replicas, len(topology.Nodes)-1)
		for _, node := range topology.Nodes {
			if node.ID != shard.Primary {
				replicas = append(replicas, node.ID)
			}
		}
		snapshot.Replicas = replicas
	}
	return snapshot, true
}

// ownershipShard borrows sharded replicas. In full-replica mode the
// replicas are implicit in node order, excluding the primary.
func ownershipShard(topology ClusterTopology, id uint32, full bool) (TopologyShard, bool) {
	if full {
		if id != 0 || len(topology.Nodes) == 0 {
			return TopologyShard{}, false
		}
		primary := strings.TrimSpace(topology.Self)
		if primary == "" {
			primary = topology.Nodes[0].ID
		}
		return TopologyShard{Primary: primary}, true
	}
	index := sort.Search(len(topology.Shards), func(i int) bool {
		return topology.Shards[i].ID >= id
	})
	if index >= len(topology.Shards) || topology.Shards[index].ID != id {
		return TopologyShard{}, false
	}
	return topology.Shards[index], true
}

func ownershipSnapshot(shard TopologyShard, fingerprint string, fencingToken uint64) PartitionOwnership {
	return PartitionOwnership{
		ShardID:             shard.ID,
		Primary:             shard.Primary,
		Replicas:            append([]string(nil), shard.Replicas...),
		TopologyFingerprint: fingerprint,
		FencingToken:        fencingToken,
	}
}

// ValidatePartitionOwnership verifies ownership metadata against the current
// topology generation.
func (store *TopologyStore) ValidatePartitionOwnership(ownership PartitionOwnership) error {
	if store == nil {
		return errors.New("hatriecache: topology store is nil")
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return validateNormalizedPartitionOwnership(store.topology, store.fingerprint, ownership)
}

// ValidatePartitionWrite verifies that nodeID is the current primary and that
// fencingToken belongs to the current ownership generation.
func (store *TopologyStore) ValidatePartitionWrite(ownership PartitionOwnership, nodeID string, fencingToken uint64) error {
	if store == nil {
		return errors.New("hatriecache: topology store is nil")
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := validateNormalizedPartitionOwnership(store.topology, store.fingerprint, ownership); err != nil {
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

func validateNormalizedPartitionOwnership(topology ClusterTopology, fingerprint string, ownership PartitionOwnership) error {
	full := hatTopology.ModeFor(topology) == TopologyModeFullReplica
	expected, ok := ownershipShard(topology, ownership.ShardID, full)
	if !ok {
		return fmt.Errorf("hatriecache: partition %d is not present in topology", ownership.ShardID)
	}
	if ownership.Primary != expected.Primary {
		return fmt.Errorf("hatriecache: partition %d primary changed from %q to %q", ownership.ShardID, ownership.Primary, expected.Primary)
	}
	if full {
		i := 0
		for _, node := range topology.Nodes {
			if node.ID == expected.Primary {
				continue
			}
			if i >= len(ownership.Replicas) || ownership.Replicas[i] != node.ID {
				return fmt.Errorf("hatriecache: partition %d replica set changed", ownership.ShardID)
			}
			i++
		}
		if i != len(ownership.Replicas) {
			return fmt.Errorf("hatriecache: partition %d replica set changed", ownership.ShardID)
		}
	} else if !slices.Equal(ownership.Replicas, expected.Replicas) {
		return fmt.Errorf("hatriecache: partition %d replica set changed", ownership.ShardID)
	}
	if ownership.TopologyFingerprint != fingerprint {
		return fmt.Errorf("hatriecache: partition %d topology fingerprint is stale", ownership.ShardID)
	}
	if ownership.FencingToken != topology.FencingToken {
		return fmt.Errorf("hatriecache: partition %d fencing token is stale", ownership.ShardID)
	}
	return nil
}

func (store *TopologyStore) electionRouteSnapshot(key string) (TopologyRoute, []TopologyNode, bool) {
	if store == nil {
		return TopologyRoute{}, nil, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	route, ok := normalizedTopologyRouteForKey(store.topology, key)
	if !ok {
		return TopologyRoute{}, nil, false
	}
	// Set replaces the normalized generation instead of mutating its backing.
	return route, store.topology.Nodes, true
}

func (store *TopologyStore) electionStatusSnapshot() (ClusterTopology, bool) {
	if store == nil {
		return ClusterTopology{}, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	// Set replaces the normalized generation instead of mutating its backing.
	return store.topology, store.hasMaintenance
}

func topologyHasMaintenance(topology ClusterTopology) bool {
	for _, node := range topology.Nodes {
		if node.Maintenance {
			return true
		}
	}
	return false
}

func (store *TopologyStore) hasNode(nodeID string) bool {
	if store == nil {
		return false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	_, ok := normalizedTopologyNode(store.topology.Nodes, nodeID)
	return ok
}

func normalizedTopologyNode(nodes []TopologyNode, nodeID string) (TopologyNode, bool) {
	low, high := 0, len(nodes)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if nodes[middle].ID < nodeID {
			low = middle + 1
		} else {
			high = middle
		}
	}
	if low >= len(nodes) || nodes[low].ID != nodeID {
		return TopologyNode{}, false
	}
	return nodes[low], true
}

func normalizedTopologyRouteForKey(topology ClusterTopology, key string) (TopologyRoute, bool) {
	mode := topology.Mode
	if mode == TopologyModeFullReplica {
		shard, ok := normalizedFullReplicaShard(topology)
		if !ok {
			return TopologyRoute{}, false
		}
		return TopologyRoute{Key: key, Mode: mode, Shard: shard, Owners: routeOwners(shard)}, true
	}

	shard, bucket, ok := normalizedShardForKey(topology, key)
	if !ok {
		return TopologyRoute{}, false
	}
	route := TopologyRoute{Key: key, Mode: mode, Shard: cloneShard(shard), Owners: routeOwners(shard)}
	if topology.BucketCount > 0 {
		value := bucket
		route.Bucket = &value
	}
	return route, true
}

// normalizedShardForKey borrows a shard from a normalized sharded topology.
// Copy its replicas before returning them to the caller.
func normalizedShardForKey(topology ClusterTopology, key string) (TopologyShard, uint32, bool) {
	shards := topology.Shards
	if len(shards) == 0 {
		return TopologyShard{}, 0, false
	}
	if topology.BucketCount > 0 {
		bucket := hashKeyToBucket(key, topology.BucketCount)
		shard, ok := shardForBucket(topology, bucket, shards)
		return shard, bucket, ok
	}
	return shards[hashKeyToShardIndex(key, len(shards))], 0, true
}

func normalizedFullReplicaShard(topology ClusterTopology) (TopologyShard, bool) {
	nodes := topology.Nodes
	if len(nodes) == 0 {
		return TopologyShard{}, false
	}
	primary := topology.Self
	if primary == "" || !topologyNodeExists(nodes, primary) {
		primary = nodes[0].ID
	}
	replicas := make([]string, 0, len(nodes)-1)
	for _, node := range nodes {
		if node.ID != primary {
			replicas = append(replicas, node.ID)
		}
	}
	return TopologyShard{ID: 0, Primary: primary, Replicas: replicas}, true
}

func normalizedTopologyVerifiesReplicationFingerprint(topology ClusterTopology) bool {
	return len(topology.Nodes) > 1 || len(topology.Shards) > 1 || len(topology.BucketRanges) > 0
}

func decodeTopologyJSONReader(reader io.Reader) (ClusterTopology, error) {
	return hatTopology.DecodeJSON(reader)
}

func normalizeTopology(topology ClusterTopology) (ClusterTopology, error) {
	return hatTopology.Normalize(topology)
}

func topologyMode(mode string) string {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		return TopologyModeFullReplica
	}
	return mode
}

func shardForBucket(topology ClusterTopology, bucket uint32, shards []TopologyShard) (TopologyShard, bool) {
	for _, bucketRange := range topology.BucketRanges {
		if bucket >= bucketRange.Start && bucket <= bucketRange.End {
			for _, shard := range shards {
				if shard.ID == bucketRange.Shard {
					return shard, true
				}
			}
			return TopologyShard{}, false
		}
	}
	if len(shards) == 0 {
		return TopologyShard{}, false
	}
	return shards[int(bucket%uint32(len(shards)))], true
}

func fullReplicaShard(topology ClusterTopology) (TopologyShard, bool) {
	nodes := cloneNodes(topology.Nodes)
	if len(nodes) == 0 {
		return TopologyShard{}, false
	}
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID < nodes[j].ID
	})
	primary := strings.TrimSpace(topology.Self)
	if primary == "" || !topologyNodeExists(nodes, primary) {
		primary = nodes[0].ID
	}
	replicas := make([]string, 0, len(nodes)-1)
	for _, node := range nodes {
		if node.ID != primary {
			replicas = append(replicas, node.ID)
		}
	}
	return TopologyShard{ID: 0, Primary: primary, Replicas: replicas}, true
}

func topologyNodeExists(nodes []TopologyNode, id string) bool {
	for _, node := range nodes {
		if node.ID == id {
			return true
		}
	}
	return false
}

func routeOwners(shard TopologyShard) []string {
	owners := make([]string, 0, 1+len(shard.Replicas))
	if shard.Primary != "" {
		owners = append(owners, shard.Primary)
	}
	owners = append(owners, shard.Replicas...)
	return owners
}

func hashKeyToBucket(key string, bucketCount uint32) uint32 {
	if bucketCount == 0 {
		return 0
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(key))
	return hash.Sum32() % bucketCount
}

func hashKeyToShardIndex(key string, shardCount int) int {
	if shardCount <= 0 {
		return 0
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(key))
	return int(hash.Sum32() % uint32(shardCount))
}

func cloneTopology(topology ClusterTopology) ClusterTopology {
	return ClusterTopology{
		Version:      topology.Version,
		Mode:         topology.Mode,
		BucketCount:  topology.BucketCount,
		BucketRanges: cloneBucketRanges(topology.BucketRanges),
		Self:         topology.Self,
		FencingToken: topology.FencingToken,
		Nodes:        cloneNodes(topology.Nodes),
		Shards:       cloneShards(topology.Shards),
	}
}

func cloneNodes(nodes []TopologyNode) []TopologyNode {
	if nodes == nil {
		return nil
	}
	out := make([]TopologyNode, len(nodes))
	copy(out, nodes)
	return out
}

func cloneShards(shards []TopologyShard) []TopologyShard {
	if shards == nil {
		return nil
	}
	out := make([]TopologyShard, len(shards))
	for idx, shard := range shards {
		out[idx] = cloneShard(shard)
	}
	return out
}

func cloneShard(shard TopologyShard) TopologyShard {
	out := shard
	if shard.Replicas != nil {
		out.Replicas = append([]string(nil), shard.Replicas...)
	}
	return out
}

func cloneBucketRanges(ranges []TopologyBucketRange) []TopologyBucketRange {
	if ranges == nil {
		return nil
	}
	out := make([]TopologyBucketRange, len(ranges))
	copy(out, ranges)
	return out
}
