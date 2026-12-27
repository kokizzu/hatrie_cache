package hatRate

import (
	"testing"
	"time"
)

func TestRateLimiterRefillBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rate  int
		steps []time.Duration
		want  int
	}{
		{"sub_tick", 100, []time.Duration{10 * time.Millisecond}, 1},
		{"full_tick", 100, []time.Duration{50 * time.Millisecond}, 5},
		{"fraction", 10, []time.Duration{50 * time.Millisecond, 50 * time.Millisecond}, 1},
		{"idle_cap", 10, []time.Duration{3 * time.Second}, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			limiter := NewRateLimiter(tc.rate, time.Second)
			limiter.now = func() time.Time { return now }
			for _, key := range []string{"single", "batch"} {
				if !limiter.AllowN(key, tc.rate) {
					t.Fatal("initial bucket should be full")
				}
			}
			for i, step := range tc.steps {
				now = now.Add(step)
				if i < len(tc.steps)-1 {
					if limiter.Allow("single") || limiter.AllowN("batch", 1) {
						t.Fatal("fractional credit admitted a request too early")
					}
				}
			}
			for i := range tc.want {
				if !limiter.Allow("single") {
					t.Fatalf("allowed %d single requests, want %d", i, tc.want)
				}
			}
			if !limiter.AllowN("batch", tc.want) {
				t.Fatalf("rejected batch of %d", tc.want)
			}
			if limiter.Allow("single") || limiter.AllowN("batch", 1) {
				t.Fatal("unexpected credit after draining both buckets")
			}
		})
	}
}

func TestRateLimiterAllowNIsAtomic(t *testing.T) {
	now := time.Unix(100, 0)
	limiter := NewRateLimiter(4, time.Second)
	limiter.now = func() time.Time { return now }

	if !limiter.AllowN("client", 3) {
		t.Fatal("AllowN(client, 3) = false, want true")
	}
	if limiter.AllowN("client", 2) {
		t.Fatal("AllowN(client, 2) = true, want false without partial consumption")
	}
	if !limiter.Allow("client") {
		t.Fatal("Allow(client) = false, want the one remaining token")
	}
	if limiter.Allow("client") {
		t.Fatal("Allow(client) = true, want false after the batch and single request")
	}
}

func TestRateLimiterAllowNRefillsAndHandlesBounds(t *testing.T) {
	now := time.Unix(100, 0)
	limiter := NewRateLimiter(4, time.Second)
	limiter.now = func() time.Time { return now }

	if limiter.AllowN("client", 5) {
		t.Fatal("AllowN(client, 5) = true, want false when request exceeds burst")
	}
	if !limiter.AllowN("client", 0) {
		t.Fatal("AllowN(client, 0) = false, want true")
	}
	if !limiter.AllowN("client", 2) {
		t.Fatal("AllowN(client, 2) = false, want true")
	}
	now = now.Add(500 * time.Millisecond)
	if !limiter.AllowN("client", 2) {
		t.Fatal("AllowN(client, 2) after refill = false, want true")
	}
}
