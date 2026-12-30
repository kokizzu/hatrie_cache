package hatTopology

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func c153fTestOwnership() PartitionOwnership {
	return PartitionOwnership{
		ShardID:             9,
		Primary:             "node-a",
		Replicas:            []string{"node-b", "node-c"},
		TopologyFingerprint: "topology-9",
		FencingToken:        11,
	}
}

func c153fTestPolicy(required int) TopologyConsensusPolicy {
	return TopologyConsensusPolicy{
		Voters:   []string{"node-d", "node-b", "node-a", "node-c"},
		Required: required,
	}
}

func c153fTestVote(voter string, ownership PartitionOwnership) PartitionOwnershipConsensusVote {
	return PartitionOwnershipConsensusVote{NodeID: voter, Ownership: ownership, Accepted: true}
}

func TestCollectPartitionOwnershipConsensusFinalDecision(t *testing.T) {
	for _, change := range []string{"unchanged", "replace", "invalid policy", "invalid ownership"} {
		expected := c153fTestOwnership()
		policy := TopologyConsensusPolicy{Voters: []string{" node-a "}}
		got, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, func(context.Context, string, PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
			switch change {
			case "replace":
				policy.Voters[0] = "node-z"
			case "invalid policy":
				policy.Voters[0] = ""
			case "invalid ownership":
				expected.Replicas[0] = expected.Primary
			}
			return PartitionOwnershipConsensusVote{}, context.DeadlineExceeded
		}, PartitionOwnershipConsensusCollectorOptions{})
		want, cause := EvaluatePartitionOwnershipConsensus(policy, expected, nil)
		if cause != nil {
			if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) || err.Error() != cause.Error() || !reflect.DeepEqual(got, PartitionOwnershipConsensusCollection{}) {
				t.Fatalf("%s: got %+v, %v, want empty result and %v", change, got, err, cause)
			}
			continue
		}
		policy.Voters[0] = "changed"
		expected.Replicas[0] = "changed"
		if err != nil || !reflect.DeepEqual(got.Decision, want) || len(got.Failures) != 1 || got.Failures[0].NodeID != "node-a" {
			t.Fatalf("%s: got %+v, %v, want decision %+v", change, got, err, want)
		}
	}
}

func TestCollectPartitionOwnershipConsensusFailedFetchAllocations(t *testing.T) {
	expected := c153fTestOwnership()
	policy := TopologyConsensusPolicy{Voters: make([]string, 128)}
	fetch := func(context.Context, string, PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		return PartitionOwnershipConsensusVote{}, context.DeadlineExceeded
	}
	for _, padded := range []bool{false, true} {
		for i := range policy.Voters {
			policy.Voters[i] = fmt.Sprintf("v%03d", i)
			if padded {
				policy.Voters[i] = fmt.Sprintf(" v%03d ", 127-i)
			}
		}
		want, err := EvaluatePartitionOwnershipConsensus(policy, expected, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got PartitionOwnershipConsensusCollection
		n := testing.AllocsPerRun(20, func() {
			got, err = CollectPartitionOwnershipConsensus(context.Background(), policy, expected, fetch, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: 1})
		})
		if err != nil || !reflect.DeepEqual(got.Decision, want) || len(got.Failures) != 128 {
			t.Fatalf("padded=%v: got %+v, %v", padded, got, err)
		}
		limit := 150
		if padded {
			limit = 156
		}
		if n > float64(limit) {
			t.Errorf("padded=%v: %v allocations, want at most %d", padded, n, limit)
		}
	}
}

func TestCollectPartitionOwnershipConsensusReplyParity(t *testing.T) {
	expected := c153fTestOwnership()
	for _, change := range []string{"replace voter", "invalid metadata", "both"} {
		policy := TopologyConsensusPolicy{Voters: []string{" node-a "}}
		vote := c153fTestVote("node-a", expected)
		got, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, func(context.Context, string, PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
			if change != "invalid metadata" {
				policy.Voters[0] = "node-z"
			}
			if change != "replace voter" {
				vote.Ownership.Primary = ""
			}
			return vote, nil
		}, PartitionOwnershipConsensusCollectorOptions{})
		_, cause := EvaluatePartitionOwnershipConsensus(policy, expected, []PartitionOwnershipConsensusVote{vote})
		want := fmt.Sprintf("%v: voter %q: %v", ErrPartitionOwnershipConsensusCollectorInvalid, vote.NodeID, cause)
		if err != nil || cause == nil || got.Decision.Satisfied || len(got.Votes) != 0 || len(got.Failures) != 1 ||
			!errors.Is(got.Failures[0].Err, ErrPartitionOwnershipConsensusCollectorInvalid) || got.Failures[0].Err.Error() != want {
			t.Fatalf("%s: got %+v, %v, want %s", change, got, err, want)
		}
	}
}

func TestCollectPartitionOwnershipConsensusReplyAllocations(t *testing.T) {
	expected := c153fTestOwnership()
	const count = 128
	policy := TopologyConsensusPolicy{Voters: make([]string, count), Required: count}
	fetch := func(_ context.Context, voter string, ownership PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		return c153fTestVote(voter, ownership), nil
	}
	for _, reverse := range []bool{false, true} {
		for i := range policy.Voters {
			id := i
			if reverse {
				id = count - 1 - i
			}
			policy.Voters[i] = fmt.Sprintf("v%03d", id)
		}
		n := testing.AllocsPerRun(10, func() {
			got, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, fetch, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: 1})
			if err != nil || !got.Decision.Satisfied || len(got.Votes) != count || len(got.Failures) != 0 {
				t.Fatalf("reverse=%v: got %+v, %v", reverse, got, err)
			}
		})
		if n > 2*count+64 {
			t.Errorf("reverse=%v: %v allocations", reverse, n)
		}
	}
}

func TestCollectPartitionOwnershipConsensusMixedReplies(t *testing.T) {
	policy := c153fTestPolicy(4)
	expected := c153fTestOwnership()
	unavailable := errors.New("offline")
	fetch := func(_ context.Context, voter string, ownership PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		vote := c153fTestVote(voter, ownership)
		switch voter {
		case "node-a":
			return vote, unavailable
		case "node-c":
			vote.NodeID = "node-b"
		case "node-d":
			vote.Accepted = false
		}
		return vote, nil
	}
	collect := func(workers int) {
		got, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, fetch, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: workers})
		if err != nil || got.Decision.Satisfied || len(got.Votes) != 2 || len(got.Failures) != 2 ||
			got.Votes[0].NodeID != "node-b" || got.Votes[1].NodeID != "node-d" || got.Votes[1].Accepted ||
			got.Failures[0].NodeID != "node-a" || got.Failures[0].Err != unavailable ||
			got.Failures[1].NodeID != "node-c" || !errors.Is(got.Failures[1].Err, ErrPartitionOwnershipConsensusCollectorInvalid) {
			t.Fatalf("mixed replies: %+v, %v", got, err)
		}
		for _, unused := range got.Votes[len(got.Votes):cap(got.Votes)] {
			if unused.NodeID != "" || unused.Ownership.Replicas != nil {
				t.Fatal("unused vote slot retained a reply")
			}
		}
	}
	collect(4)
	if n := testing.AllocsPerRun(50, func() { collect(1) }); n > 49 {
		t.Errorf("mixed collection: %v allocations", n)
	}
}

func TestCollectPartitionOwnershipConsensusBoundsConcurrencyAndSortsResult(t *testing.T) {
	policy := c153fTestPolicy(4)
	expected := c153fTestOwnership()
	var active atomic.Int32
	var maximum atomic.Int32

	result, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, func(ctx context.Context, voter string, ownership PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		current := active.Add(1)
		for {
			previous := maximum.Load()
			if current <= previous || maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		defer active.Add(-1)
		select {
		case <-ctx.Done():
			return PartitionOwnershipConsensusVote{}, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
		return c153fTestVote(voter, ownership), nil
	}, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: 2})
	if err != nil {
		t.Fatalf("CollectPartitionOwnershipConsensus() error = %v", err)
	}
	if !result.Decision.Satisfied {
		t.Fatalf("decision = %#v, want satisfied", result.Decision)
	}
	if got, want := maximum.Load(), int32(2); got > want {
		t.Fatalf("maximum concurrency = %d, want <= %d", got, want)
	}
	if got, want := result.Decision.Acknowledged, []string{"node-a", "node-b", "node-c", "node-d"}; !equalStrings(got, want) {
		t.Fatalf("acknowledged = %#v, want %#v", got, want)
	}
	if got, want := len(result.Votes), 4; got != want {
		t.Fatalf("valid vote count = %d, want %d", got, want)
	}
}

func TestCollectPartitionOwnershipConsensusStopsAfterQuorum(t *testing.T) {
	policy := c153fTestPolicy(1)
	expected := c153fTestOwnership()
	secondStarted := make(chan struct{})
	var secondCanceled atomic.Bool
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	result, err := CollectPartitionOwnershipConsensus(ctx, policy, expected, func(ctx context.Context, voter string, ownership PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		switch voter {
		case "node-a":
			// Quorum can otherwise stop dispatch before any other fetch starts.
			select {
			case <-secondStarted:
				return c153fTestVote(voter, ownership), nil
			case <-ctx.Done():
				return PartitionOwnershipConsensusVote{}, ctx.Err()
			}
		case "node-b":
			close(secondStarted)
		}
		select {
		case <-ctx.Done():
			if voter == "node-b" && ctx.Err() == context.Canceled {
				secondCanceled.Store(true)
			}
			return PartitionOwnershipConsensusVote{}, ctx.Err()
		case <-time.After(time.Second):
			return c153fTestVote(voter, ownership), nil
		}
	}, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: 4})
	if err != nil {
		t.Fatalf("CollectPartitionOwnershipConsensus() error = %v", err)
	}
	if !result.Decision.Satisfied {
		t.Fatalf("decision = %#v, want satisfied", result.Decision)
	}
	if !secondCanceled.Load() {
		t.Fatal("collector did not cancel the in-flight node-b request after quorum")
	}
}

func TestCollectPartitionOwnershipConsensusAuthenticatesAndBindsVoter(t *testing.T) {
	policy := c153fTestPolicy(4)
	expected := c153fTestOwnership()
	authenticator, err := NewPartitionOwnershipConsensusAuthenticator("key-1", []byte("01234567890123456789012345678901"))
	if err != nil {
		t.Fatalf("NewPartitionOwnershipConsensusAuthenticator() error = %v", err)
	}

	result, err := CollectPartitionOwnershipConsensus(context.Background(), policy, expected, func(_ context.Context, voter string, ownership PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		vote := c153fTestVote(voter, ownership)
		if voter == "node-a" {
			vote.NodeID = "node-b"
			return vote, nil
		}
		return authenticator.Sign(vote)
	}, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: 4, Authenticator: authenticator})
	if err != nil {
		t.Fatalf("CollectPartitionOwnershipConsensus() error = %v", err)
	}
	if result.Decision.Satisfied {
		t.Fatalf("decision = %#v, mismatched voter must not satisfy quorum", result.Decision)
	}
	if got, want := len(result.Failures), 1; got != want {
		t.Fatalf("failure count = %d, want %d", got, want)
	}
	if got, want := result.Failures[0].NodeID, "node-a"; got != want {
		t.Fatalf("failure node = %q, want %q", got, want)
	}
}

func TestCollectPartitionOwnershipConsensusReturnsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := CollectPartitionOwnershipConsensus(ctx, c153fTestPolicy(2), c153fTestOwnership(), func(context.Context, string, PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		t.Fatal("fetcher called after context cancellation")
		return PartitionOwnershipConsensusVote{}, nil
	}, PartitionOwnershipConsensusCollectorOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestCollectPartitionOwnershipConsensusRejectsInvalidOptions(t *testing.T) {
	_, err := CollectPartitionOwnershipConsensus(context.Background(), c153fTestPolicy(2), c153fTestOwnership(), func(context.Context, string, PartitionOwnership) (PartitionOwnershipConsensusVote, error) {
		return PartitionOwnershipConsensusVote{}, nil
	}, PartitionOwnershipConsensusCollectorOptions{MaxConcurrent: -1})
	if !errors.Is(err, ErrPartitionOwnershipConsensusCollectorInvalid) {
		t.Fatalf("error = %v, want ErrPartitionOwnershipConsensusCollectorInvalid", err)
	}
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
