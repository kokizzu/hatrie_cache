package hatCache

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"hatrie_cache/hat/hatTopology"
)

func topologyForCommit(fencingToken uint64) ClusterTopology {
	return ClusterTopology{
		Version:      1,
		Mode:         TopologyModeFullReplica,
		FencingToken: fencingToken,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a"},
			{ID: "node-b", Address: "http://node-b"},
			{ID: "node-c", Address: "http://node-c"},
		},
	}
}

func TestTopologyStoreApplyConsensusCommitErrorOrder(t *testing.T) {
	store, err := NewTopologyStore(topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	fp := store.Fingerprint()
	bad := TopologyCommit{ExpectedFingerprint: " " + fp + " "}
	decision := hatTopology.TopologyConsensusDecision{
		ExpectedFingerprint: fp, Required: 1,
		Voters: []string{"a"}, Acknowledged: []string{"a"},
	}
	for _, target := range []*TopologyStore{nil, store} {
		check := func(d hatTopology.TopologyConsensusDecision, want error) {
			t.Helper()
			got, err := target.ApplyConsensusCommit(bad, d)
			if got != (TopologyCommitResult{}) || err == nil || !errors.Is(err, want) {
				t.Fatalf("got %+v, %v, want %v", got, err, want)
			}
		}
		d := decision
		check(d, hatTopology.ErrTopologyConsensusUnsatisfied)
		d.Satisfied = true
		d.CandidateFingerprint = "mismatch"
		check(d, hatTopology.ErrTopologyConsensusInvalid)
		d.CandidateFingerprint = ""
		if target == nil {
			if _, err := target.ApplyConsensusCommit(bad, d); err == nil || err.Error() != "hatriecache: topology store is nil" {
				t.Fatalf("nil store precedence: %v", err)
			}
		} else {
			check(d, hatTopology.ErrTopologyCommitInvalid)
		}
	}
	if store.Fingerprint() != fp || store.FencingToken() != 1 {
		t.Fatal("rejected consensus changed store")
	}
}

func TestTopologyStoreApplyConsensusCommitAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}}}
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a", Replicas: []string{"b"}})
		}
		store, err := NewTopologyStore(input)
		if err != nil {
			t.Fatal(err)
		}
		const runs = 100
		// Prepare bound decisions outside measurement, including the warmup.
		fingerprints := make([]string, runs+2)
		for i := range fingerprints {
			input.FencingToken = uint64(i)
			fingerprints[i] = input.Fingerprint()
		}
		d := hatTopology.TopologyConsensusDecision{
			Voters: []string{"a", "b", "c"}, Acknowledged: []string{"a", "b"}, Required: 2,
		}
		var proposal TopologyCommit
		i := 0
		for _, mode := range []string{"install", "retry", "unsatisfied"} {
			d.Satisfied = mode != "unsatisfied"
			cost := testing.AllocsPerRun(runs, func() {
				if mode == "install" {
					i++
					input.FencingToken = uint64(i)
					d.ExpectedFingerprint, d.CandidateFingerprint = fingerprints[i-1], fingerprints[i]
					proposal = TopologyCommit{ExpectedFingerprint: d.ExpectedFingerprint, Topology: input}
				}
				got, err := store.ApplyConsensusCommit(proposal, d)
				if !d.Satisfied {
					if !errors.Is(err, hatTopology.ErrTopologyConsensusUnsatisfied) || got != (TopologyCommitResult{}) {
						t.Fatalf("unsatisfied: %+v %v", got, err)
					}
				} else if err != nil || got.Applied != (mode == "install") || got.AlreadyApplied != (mode == "retry") || got.CurrentFingerprint != fingerprints[i] {
					t.Fatalf("%s: %+v %v", mode, got, err)
				}
			})
			limit := n + 3
			if !d.Satisfied {
				limit = 0
			}
			if cost > float64(limit) {
				t.Errorf("%d shards %s: %.0f allocations, want <=%d", n, mode, cost, limit)
			}
		}
	}
}

func TestTopologyStoreApplyConsensusCommitIsAtomicAndRetrySafe(t *testing.T) {
	store, err := NewTopologyStore(topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	expected := store.Fingerprint()
	commit, err := hatTopology.NewTopologyCommit(expected, topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	candidate := commit.CandidateFingerprint()
	decision, err := hatTopology.EvaluateTopologyConsensus(
		hatTopology.TopologyConsensusPolicy{Voters: []string{"node-a", "node-b", "node-c"}},
		expected,
		candidate,
		[]hatTopology.TopologyConsensusVote{
			{NodeID: "node-a", ExpectedFingerprint: expected, CandidateFingerprint: candidate, Accepted: true},
			{NodeID: "node-b", ExpectedFingerprint: expected, CandidateFingerprint: candidate, Accepted: true},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.ApplyConsensusCommit(commit, decision)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Applied || result.AlreadyApplied || result.CurrentFingerprint != candidate {
		t.Fatalf("first commit result = %+v", result)
	}
	if store.FencingToken() != 2 {
		t.Fatalf("fencing token = %d, want 2", store.FencingToken())
	}

	retry, err := store.ApplyConsensusCommit(commit, decision)
	if err != nil {
		t.Fatal(err)
	}
	if retry.Applied || !retry.AlreadyApplied || retry.CurrentFingerprint != candidate {
		t.Fatalf("retry result = %+v", retry)
	}
}

func TestTopologyCommitJSONRoundTripPreservesProposal(t *testing.T) {
	commit, err := hatTopology.NewTopologyCommit("current", topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(commit)
	if err != nil {
		t.Fatal(err)
	}
	var decoded hatTopology.TopologyCommit
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.ExpectedFingerprint != commit.ExpectedFingerprint || decoded.CandidateFingerprint() != commit.CandidateFingerprint() {
		t.Fatalf("decoded commit = %+v, want %+v", decoded, commit)
	}
}

func TestTopologyStoreApplyCommitBoundaries(t *testing.T) {
	current := topologyForCommit(7)
	store, err := NewTopologyStore(current)
	if err != nil {
		t.Fatal(err)
	}
	fp := store.Fingerprint()
	unchanged := TopologyCommitResult{PreviousFingerprint: fp, CurrentFingerprint: fp}
	for _, proposal := range []TopologyCommit{
		{ExpectedFingerprint: " ", Topology: current},
		{ExpectedFingerprint: "wrong", Topology: topologyForCommit(6)},
		{ExpectedFingerprint: " " + fp + " ", Topology: topologyForCommit(6)},
	} {
		want := proposal.Validate(current)
		got, err := store.ApplyCommit(proposal)
		if want == nil || err == nil || err.Error() != want.Error() || !errors.Is(err, errors.Unwrap(want)) || got != unchanged {
			t.Fatalf("got %+v, %v, want unchanged and %v", got, err, want)
		}
	}
	if got, err := store.ApplyCommit(TopologyCommit{}); got != (TopologyCommitResult{}) ||
		!errors.Is(err, hatTopology.ErrTopologyCommitInvalid) || err.Error() != "hatriecache: invalid topology commit: topology: hatriecache: topology requires at least one node" {
		t.Fatalf("invalid candidate precedence: %+v %v", got, err)
	}
	proposal := TopologyCommit{ExpectedFingerprint: " " + fp + " ", Topology: topologyForCommit(8)}
	var empty TopologyStore
	if _, err := empty.ApplyCommit(proposal); err == nil || err.Error() != proposal.Validate(ClusterTopology{}).Error() {
		t.Fatalf("zero store: %v", err)
	}
	store.path = t.TempDir() // A file cannot replace this directory.
	if got, err := store.ApplyCommit(proposal); err == nil || got != unchanged || store.Fingerprint() != fp || store.FencingToken() != 7 {
		t.Fatalf("persistence failure: %+v %v", got, err)
	}
	store.path = ""
	if got, err := store.ApplyCommit(proposal); err != nil || !got.Applied || got.CurrentFingerprint != proposal.CandidateFingerprint() {
		t.Fatalf("install: %+v %v", got, err)
	}
	proposal.Topology.Nodes[0].ID = "changed"
	if store.Get().Nodes[0].ID != "node-a" {
		t.Fatal("store retained caller nodes")
	}
}

func TestTopologyStoreApplyCommitAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}}}
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a", Replicas: []string{"b"}})
		}
		store, err := NewTopologyStore(input)
		if err != nil {
			t.Fatal(err)
		}
		proposal := TopologyCommit{Topology: input}
		for _, retry := range []bool{false, true} {
			cost := testing.AllocsPerRun(100, func() {
				if !retry {
					proposal.ExpectedFingerprint = store.Fingerprint()
					proposal.Topology.FencingToken++
				}
				got, err := store.ApplyCommit(proposal)
				if err != nil || got.Applied == retry || got.AlreadyApplied != retry || got.CurrentFingerprint != store.Fingerprint() {
					t.Fatalf("retry=%v: %+v %v", retry, got, err)
				}
			})
			if cost > float64(n+3) {
				t.Errorf("%d shards retry=%v: %.0f allocations, want <=%d", n, retry, cost, n+3)
			}
		}
	}
}

func TestTopologyStoreApplyCommitRejectsConflictsAndStaleFences(t *testing.T) {
	store, err := NewTopologyStore(topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := hatTopology.NewTopologyCommit("wrong-fingerprint", topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyCommit(wrong); !errors.Is(err, hatTopology.ErrTopologyCommitConflict) {
		t.Fatalf("wrong expected fingerprint error = %v", err)
	}
	if store.FencingToken() != 1 {
		t.Fatalf("fencing token changed after conflict: %d", store.FencingToken())
	}

	staleTopology := topologyForCommit(1)
	staleTopology.Nodes[0].Region = "asia"
	stale, err := hatTopology.NewTopologyCommit(store.Fingerprint(), staleTopology)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyCommit(stale); !errors.Is(err, hatTopology.ErrTopologyCommitStale) {
		t.Fatalf("stale fence error = %v", err)
	}
}

func TestEvaluateTopologyConsensusBindsVotesAndUsesMajorityDefault(t *testing.T) {
	decision, err := hatTopology.EvaluateTopologyConsensus(
		hatTopology.TopologyConsensusPolicy{Voters: []string{"node-c", "node-a", "node-b"}},
		"current",
		"candidate",
		[]hatTopology.TopologyConsensusVote{
			{NodeID: "node-a", ExpectedFingerprint: "current", CandidateFingerprint: "candidate", Accepted: true},
			{NodeID: "node-b", ExpectedFingerprint: "other", CandidateFingerprint: "candidate", Accepted: true},
			{NodeID: "node-c", ExpectedFingerprint: "current", CandidateFingerprint: "candidate", Accepted: false},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Satisfied || decision.Required != 2 {
		t.Fatalf("decision = %+v, want unsatisfied majority", decision)
	}
	if len(decision.Acknowledged) != 1 || decision.Acknowledged[0] != "node-a" {
		t.Fatalf("acknowledgements = %v", decision.Acknowledged)
	}
	if len(decision.Rejected) != 2 || decision.Rejected[0] != "node-b" || decision.Rejected[1] != "node-c" {
		t.Fatalf("rejections = %v", decision.Rejected)
	}
}

func TestTopologyStoreApplyConsensusCommitRejectsUnboundDecision(t *testing.T) {
	store, err := NewTopologyStore(topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	commit, err := hatTopology.NewTopologyCommit(store.Fingerprint(), topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	decision := hatTopology.TopologyConsensusDecision{
		ExpectedFingerprint:  store.Fingerprint(),
		CandidateFingerprint: "different",
		Voters:               []string{"node-a", "node-b", "node-c"},
		Required:             2,
		Acknowledged:         []string{"node-a", "node-b"},
		Satisfied:            true,
	}
	if _, err := store.ApplyConsensusCommit(commit, decision); !errors.Is(err, hatTopology.ErrTopologyConsensusInvalid) {
		t.Fatalf("unbound decision error = %v", err)
	}
	if store.FencingToken() != 1 {
		t.Fatalf("fencing token changed after invalid decision: %d", store.FencingToken())
	}
}

func TestTopologyStoreApplyCommitPersistsAndReloads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.json")
	store, err := OpenTopologyStore(path, topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	commit, err := hatTopology.NewTopologyCommit(store.Fingerprint(), topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyCommit(commit); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadTopology(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Fingerprint() != commit.CandidateFingerprint() || loaded.FencingToken != 2 {
		t.Fatalf("loaded topology = %+v, want candidate", loaded)
	}
}

func TestTopologyStoreApplyCommitConcurrentRetriesInstallOnce(t *testing.T) {
	store, err := NewTopologyStore(topologyForCommit(1))
	if err != nil {
		t.Fatal(err)
	}
	commit, err := hatTopology.NewTopologyCommit(store.Fingerprint(), topologyForCommit(2))
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan TopologyCommitResult, 4)
	errorsCh := make(chan error, 4)
	var group sync.WaitGroup
	for i := 0; i < 4; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			result, err := store.ApplyCommit(commit)
			results <- result
			errorsCh <- err
		}()
	}
	group.Wait()
	close(results)
	close(errorsCh)
	applied := 0
	alreadyApplied := 0
	for result := range results {
		if result.Applied {
			applied++
		}
		if result.AlreadyApplied {
			alreadyApplied++
		}
	}
	for err := range errorsCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	if applied != 1 || alreadyApplied != 3 {
		t.Fatalf("applied = %d, already applied = %d, want 1 and 3", applied, alreadyApplied)
	}
}
