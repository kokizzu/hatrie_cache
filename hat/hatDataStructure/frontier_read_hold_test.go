package hatDataStructure

import (
	"errors"
	"sync"
	"testing"
)

func TestFrontierReadHoldPinsCompactionAndAdvances(t *testing.T) {
	holds := NewFrontierReadHoldSet()
	if got := holds.SafeSince(10); got != 10 {
		t.Fatalf("SafeSince without holds = %d, want 10", got)
	}
	if !holds.CanCompactThrough(10) {
		t.Fatal("empty hold set should allow compaction")
	}

	first, err := holds.Acquire(3, 7)
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	if first.Since() != 3 || first.Upper() != 7 {
		t.Fatalf("first bounds = %d..%d, want 3..7", first.Since(), first.Upper())
	}
	if got := holds.SafeSince(10); got != 3 {
		t.Fatalf("SafeSince with first hold = %d, want 3", got)
	}
	if holds.CanCompactThrough(3) {
		t.Fatal("compaction through a held since frontier must be rejected")
	}
	if !holds.CanCompactThrough(2) {
		t.Fatal("compaction before a held since frontier should be allowed")
	}
	if !first.Allows(3) || !first.Allows(7) || first.Allows(2) || first.Allows(8) {
		t.Fatal("read hold bounds are not inclusive and stable")
	}

	second, err := holds.Acquire(5, 9)
	if err != nil {
		t.Fatalf("second Acquire() error = %v", err)
	}
	if got := holds.SafeSince(10); got != 3 {
		t.Fatalf("SafeSince with two holds = %d, want 3", got)
	}
	if got := holds.Active(); got != 2 {
		t.Fatalf("Active() = %d, want 2", got)
	}
	if err := first.Advance(6, 11); err != nil {
		t.Fatalf("Advance() error = %v", err)
	}
	if got := holds.SafeSince(10); got != 5 {
		t.Fatalf("SafeSince after first advance = %d, want 5", got)
	}
	if first.Since() != 6 || first.Upper() != 11 || !first.Allows(10) {
		t.Fatalf("advanced first bounds = %d..%d", first.Since(), first.Upper())
	}
	if err := second.Release(); err != nil {
		t.Fatalf("second Release() error = %v", err)
	}
	if err := second.Release(); err != nil {
		t.Fatalf("second Release() should be idempotent: %v", err)
	}
	if got := holds.Active(); got != 1 {
		t.Fatalf("Active() after second release = %d, want 1", got)
	}
	if err := first.Release(); err != nil {
		t.Fatalf("first Release() error = %v", err)
	}
	if got := holds.SafeSince(10); got != 10 {
		t.Fatalf("SafeSince after release = %d, want 10", got)
	}
	if got := holds.Active(); got != 0 {
		t.Fatalf("Active() after release = %d, want 0", got)
	}
}

func TestFrontierReadHoldRejectsInvalidTransitions(t *testing.T) {
	holds := NewFrontierReadHoldSet()
	if _, err := holds.Acquire(8, 7); !errors.Is(err, ErrFrontierReadHoldInvalidBounds) {
		t.Fatalf("invalid Acquire() error = %v", err)
	}
	hold, err := holds.Acquire(2, 4)
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	if err := hold.Advance(1, 4); !errors.Is(err, ErrFrontierReadHoldRegression) {
		t.Fatalf("regressing since Advance() error = %v", err)
	}
	if err := hold.Advance(2, 3); !errors.Is(err, ErrFrontierReadHoldRegression) {
		t.Fatalf("regressing upper Advance() error = %v", err)
	}
	if err := hold.Advance(4, 6); err != nil {
		t.Fatalf("valid Advance() error = %v", err)
	}
	if err := hold.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	if err := hold.Advance(5, 7); !errors.Is(err, ErrFrontierReadHoldReleased) {
		t.Fatalf("released Advance() error = %v", err)
	}
	if hold.Allows(5) {
		t.Fatal("released hold must not allow reads")
	}
}

func TestFrontierReadHoldConcurrentAcquireAdvanceRelease(t *testing.T) {
	holds := NewFrontierReadHoldSet()
	const workers = 32
	const iterations = 100
	var group sync.WaitGroup
	group.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer group.Done()
			for iteration := 0; iteration < iterations; iteration++ {
				since := uint64(worker + iteration)
				hold, err := holds.Acquire(since, since+1)
				if err != nil {
					t.Errorf("Acquire() error = %v", err)
					return
				}
				if err := hold.Advance(since+1, since+2); err != nil {
					t.Errorf("Advance() error = %v", err)
				}
				if err := hold.Release(); err != nil {
					t.Errorf("Release() error = %v", err)
				}
			}
		}(worker)
	}
	group.Wait()
	if got := holds.Active(); got != 0 {
		t.Fatalf("Active() after concurrent operations = %d, want 0", got)
	}
}

func TestFrontierReadHoldSafeSinceMinimumTransitions(t *testing.T) {
	holds := NewFrontierReadHoldSet()
	first, err := holds.Acquire(2, 20)
	if err != nil {
		t.Fatalf("Acquire(first) error = %v", err)
	}
	second, err := holds.Acquire(2, 21)
	if err != nil {
		t.Fatalf("Acquire(second) error = %v", err)
	}
	third, err := holds.Acquire(8, 22)
	if err != nil {
		t.Fatalf("Acquire(third) error = %v", err)
	}

	if got := holds.SafeSince(1); got != 1 {
		t.Fatalf("SafeSince below minimum = %d, want fallback 1", got)
	}
	if got := holds.SafeSince(30); got != 2 {
		t.Fatalf("SafeSince tied minimum = %d, want 2", got)
	}
	if err := first.Advance(5, 25); err != nil {
		t.Fatalf("Advance(first) error = %v", err)
	}
	if got := holds.SafeSince(30); got != 2 {
		t.Fatalf("SafeSince after one tied minimum advanced = %d, want 2", got)
	}
	if err := second.Advance(7, 27); err != nil {
		t.Fatalf("Advance(second) error = %v", err)
	}
	if got := holds.SafeSince(30); got != 5 {
		t.Fatalf("SafeSince after tied minima advanced = %d, want 5", got)
	}

	if err := first.Advance(9, 29); err != nil {
		t.Fatalf("Advance(first again) error = %v", err)
	}
	fourth, err := holds.Acquire(4, 30)
	if err != nil {
		t.Fatalf("Acquire(fourth while minimum cache may be dirty) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 4 {
		t.Fatalf("SafeSince after lower acquire = %d, want 4", got)
	}
	if err := fourth.Release(); err != nil {
		t.Fatalf("Release(fourth) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 7 {
		t.Fatalf("SafeSince after releasing lower minimum = %d, want 7", got)
	}
	if err := second.Release(); err != nil {
		t.Fatalf("Release(second) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 8 {
		t.Fatalf("SafeSince after releasing next minimum = %d, want 8", got)
	}
	if err := first.Release(); err != nil {
		t.Fatalf("Release(first) = %v", err)
	}
	if err := third.Advance(10, 30); err != nil {
		t.Fatalf("Advance(sole hold) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 10 {
		t.Fatalf("SafeSince after advancing sole hold = %d, want 10", got)
	}
	if err := third.Release(); err != nil {
		t.Fatalf("Release(last hold) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 40 {
		t.Fatalf("SafeSince after releasing last hold = %d, want fallback 40", got)
	}
	last, err := holds.Acquire(3, 33)
	if err != nil {
		t.Fatalf("Acquire(after empty set) error = %v", err)
	}
	if got := holds.SafeSince(40); got != 3 {
		t.Fatalf("SafeSince after reacquiring empty set = %d, want 3", got)
	}
	if err := last.Release(); err != nil {
		t.Fatalf("Release(last) error = %v", err)
	}
}
