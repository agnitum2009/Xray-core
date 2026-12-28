package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLabSpeedCold(t *testing.T) {
	const rounds, workers = 100, 32
	extraRounds, maxGrants := 0, 0
	for round := range rounds {
		email := fmt.Sprintf("cold-%d@example.test", round)
		key := speedLimitKey(email, "down")
		var ready, done sync.WaitGroup
		start := make(chan struct{})
		var got [workers]*speedLimitWriter
		ready.Add(workers)
		for i := range got {
			slot := &got[i]
			done.Go(func() {
				ready.Done()
				<-start
				*slot = newSpeedLimitWriter(context.Background(), nil, email, "down", 1<<20).(*speedLimitWriter)
			})
		}
		ready.Wait()
		close(start)
		done.Wait()
		now := time.Now()
		grants := 0
		for _, writer := range got {
			if writer.limiter.AllowN(now, 1<<20) {
				grants++
			}
		}
		warm := newSpeedLimitWriter(context.Background(), nil, email, "down", 1<<20).(*speedLimitWriter)
		speedLimiters.Delete(key)
		if warm.limiter.AllowN(now, 1) {
			t.Fatalf("round %d: a later link got fresh tokens after all first-use buckets were drained", round)
		}
		if grants == 0 {
			t.Fatalf("round %d: no full grant", round)
		}
		if grants > 1 {
			extraRounds++
			t.Logf("round %d: %d full grants", round, grants)
		}
		maxGrants = max(maxGrants, grants)
	}
	t.Logf("rounds with extra grants: %d/%d; max grants: %d", extraRounds, rounds, maxGrants)
}
