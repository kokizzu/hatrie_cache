package hatDataStructure

import (
	"reflect"
	"testing"
	"time"
)

func priorityVisibilityQueueAckTokenFusedLookupCandidate[T any](queue *PriorityVisibilityQueue[T], token PriorityVisibilityQueueLeaseToken) bool {
	if queue == nil || token.ID == 0 || token.Epoch == 0 || token.Epoch != queue.Epoch() {
		return false
	}
	lease, ok := queue.leases[token.ID]
	if !ok {
		return false
	}
	queue.expiryRemove(lease.expiryIndex)
	delete(queue.leases, token.ID)
	return true
}

type priorityVisibilityQueueAckTokenParityStep struct {
	name       string
	production func(*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) bool
	candidate  func(*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) bool
	want       bool
}

func TestPriorityVisibilityQueueAckTokenFusedLookupCandidateParity(t *testing.T) {
	now := time.Unix(700, 0).UTC()
	ackStep := priorityVisibilityQueueAckTokenParityStep{
		name: "ack token",
		production: func(queue *PriorityVisibilityQueue[int], token PriorityVisibilityQueueLeaseToken) bool {
			return queue.AckToken(token)
		},
		candidate: func(queue *PriorityVisibilityQueue[int], token PriorityVisibilityQueueLeaseToken) bool {
			return priorityVisibilityQueueAckTokenFusedLookupCandidate(queue, token)
		},
		want: true,
	}
	buildSingleLease := func(t *testing.T) (*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) {
		t.Helper()
		queue := NewPriorityVisibilityQueueWithEpoch[int](4, time.Minute, 19)
		if !queue.Enqueue(1, 42) {
			t.Fatal("Enqueue returned false")
		}
		lease, ok := queue.LeaseWithToken(now)
		if !ok {
			t.Fatal("LeaseWithToken returned no item")
		}
		return queue, lease.Token
	}
	runPair := func(
		t *testing.T,
		build func(*testing.T) (*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken),
		steps ...priorityVisibilityQueueAckTokenParityStep,
	) {
		t.Helper()
		production, productionToken := build(t)
		candidate, candidateToken := build(t)
		if productionToken != candidateToken {
			t.Fatalf("initial tokens differ: production=%+v candidate=%+v", productionToken, candidateToken)
		}
		assertPriorityVisibilityQueueAckTokenCandidateState(t, production, candidate)
		for _, step := range steps {
			t.Run(step.name, func(t *testing.T) {
				productionResult := step.production(production, productionToken)
				candidateResult := step.candidate(candidate, candidateToken)
				if productionResult != step.want || candidateResult != step.want {
					t.Fatalf("results differ from want %t: production=%t candidate=%t", step.want, productionResult, candidateResult)
				}
				assertPriorityVisibilityQueueAckTokenCandidateState(t, production, candidate)
			})
		}
	}

	t.Run("nil queue", func(t *testing.T) {
		build := func(*testing.T) (*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) {
			return nil, PriorityVisibilityQueueLeaseToken{Epoch: 1, ID: 1}
		}
		invalid := ackStep
		invalid.name = "nil queue rejects token"
		invalid.want = false
		runPair(t, build, invalid)
	})

	t.Run("invalid tokens", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(PriorityVisibilityQueueLeaseToken) PriorityVisibilityQueueLeaseToken
		}{
			{name: "zero id", mutate: func(token PriorityVisibilityQueueLeaseToken) PriorityVisibilityQueueLeaseToken {
				token.ID = 0
				return token
			}},
			{name: "zero epoch", mutate: func(token PriorityVisibilityQueueLeaseToken) PriorityVisibilityQueueLeaseToken {
				token.Epoch = 0
				return token
			}},
			{name: "wrong epoch", mutate: func(token PriorityVisibilityQueueLeaseToken) PriorityVisibilityQueueLeaseToken {
				token.Epoch++
				return token
			}},
			{name: "absent id", mutate: func(token PriorityVisibilityQueueLeaseToken) PriorityVisibilityQueueLeaseToken {
				token.ID++
				return token
			}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				build := func(t *testing.T) (*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) {
					queue, token := buildSingleLease(t)
					return queue, testCase.mutate(token)
				}
				invalid := ackStep
				invalid.name = "reject invalid token"
				invalid.want = false
				runPair(t, build, invalid)
			})
		}
	})

	t.Run("successful then repeated acknowledgement", func(t *testing.T) {
		repeated := ackStep
		repeated.name = "repeated ack returns false"
		repeated.want = false
		runPair(t, buildSingleLease, ackStep, repeated)
	})

	t.Run("old token after nack", func(t *testing.T) {
		nack := priorityVisibilityQueueAckTokenParityStep{
			name: "nack token",
			production: func(queue *PriorityVisibilityQueue[int], token PriorityVisibilityQueueLeaseToken) bool {
				return queue.NackToken(token, now)
			},
			candidate: func(queue *PriorityVisibilityQueue[int], token PriorityVisibilityQueueLeaseToken) bool {
				return queue.NackToken(token, now)
			},
			want: true,
		}
		staleAck := ackStep
		staleAck.name = "stale token after lease removal"
		staleAck.want = false
		runPair(t, buildSingleLease, nack, staleAck)
	})

	t.Run("zero value queue initializes default epoch", func(t *testing.T) {
		production := &PriorityVisibilityQueue[int]{}
		candidate := &PriorityVisibilityQueue[int]{}
		token := PriorityVisibilityQueueLeaseToken{Epoch: DefaultVisibilityQueueEpoch, ID: 1}
		productionResult := production.AckToken(token)
		candidateResult := priorityVisibilityQueueAckTokenFusedLookupCandidate(candidate, token)
		if productionResult || candidateResult {
			t.Fatalf("missing lease results: production=%t candidate=%t, want false", productionResult, candidateResult)
		}
		if production.epoch != DefaultVisibilityQueueEpoch || candidate.epoch != DefaultVisibilityQueueEpoch {
			t.Fatalf("lazy epochs: production=%d candidate=%d, want %d", production.epoch, candidate.epoch, DefaultVisibilityQueueEpoch)
		}
		assertPriorityVisibilityQueueAckTokenCandidateState(t, production, candidate)
	})

	t.Run("remove first middle and last expiry entries", func(t *testing.T) {
		for _, targetIndex := range []int{0, 3, 6} {
			t.Run(map[int]string{0: "first", 3: "middle", 6: "last"}[targetIndex], func(t *testing.T) {
				build := func(t *testing.T) (*PriorityVisibilityQueue[int], PriorityVisibilityQueueLeaseToken) {
					t.Helper()
					queue := NewPriorityVisibilityQueueWithEpoch[int](0, time.Minute, 23)
					for value := 0; value < 7; value++ {
						if !queue.Enqueue(int64(value), value) {
							t.Fatal("Enqueue returned false")
						}
					}
					for value := 0; value < 7; value++ {
						if _, ok := queue.LeaseFor(now, time.Duration(value+1)*time.Second); !ok {
							t.Fatalf("LeaseFor returned no item at position %d", value)
						}
					}
					if len(queue.expirations.items) != 7 {
						t.Fatalf("expiry heap size = %d, want 7", len(queue.expirations.items))
					}
					expiry := queue.expirations.items[targetIndex]
					return queue, PriorityVisibilityQueueLeaseToken{Epoch: queue.Epoch(), ID: expiry.id}
				}
				action := ackStep
				action.name = "remove target expiry entry"
				runPair(t, build, action)
			})
		}
	})
}

func assertPriorityVisibilityQueueAckTokenCandidateState(t *testing.T, production, candidate *PriorityVisibilityQueue[int]) {
	t.Helper()
	if !reflect.DeepEqual(production, candidate) {
		t.Fatalf("internal queue states differ:\nproduction=%#v\ncandidate=%#v", production, candidate)
	}
	if production == nil {
		return
	}
	if production.Len() != candidate.Len() || production.PendingLen() != candidate.PendingLen() || production.LeaseLen() != candidate.LeaseLen() {
		t.Fatalf("counts differ: production=%d/%d/%d candidate=%d/%d/%d", production.Len(), production.PendingLen(), production.LeaseLen(), candidate.Len(), candidate.PendingLen(), candidate.LeaseLen())
	}
	productionSnapshot := production.Snapshot()
	candidateSnapshot := candidate.Snapshot()
	if !reflect.DeepEqual(productionSnapshot, candidateSnapshot) {
		t.Fatalf("snapshots differ:\nproduction=%#v\ncandidate=%#v", productionSnapshot, candidateSnapshot)
	}
	if !reflect.DeepEqual(production, candidate) {
		t.Fatalf("queue states differ after snapshots:\nproduction=%#v\ncandidate=%#v", production, candidate)
	}
	assertPriorityVisibilityQueueAckTokenExpiryIndexes(t, production)
	assertPriorityVisibilityQueueAckTokenExpiryIndexes(t, candidate)
}

func assertPriorityVisibilityQueueAckTokenExpiryIndexes(t *testing.T, queue *PriorityVisibilityQueue[int]) {
	t.Helper()
	if len(queue.expirations.items) != len(queue.leases) {
		t.Fatalf("expiry heap size=%d lease count=%d", len(queue.expirations.items), len(queue.leases))
	}
	for index, expiry := range queue.expirations.items {
		lease, ok := queue.leases[expiry.id]
		if !ok || lease.expiryIndex != index || !lease.until.Equal(expiry.until) {
			t.Fatalf("expiry index %d does not match lease %d: lease=%+v exists=%t expiry=%+v", index, expiry.id, lease, ok, expiry)
		}
	}
}
