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
	for round := range rounds {
		email := fmt.Sprintf("cold-%d@example.test", round)
		key := speedLimitKey(email, "down")
		speedLimiters.Delete(key)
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
			if writer.state != got[0].state || writer.state.current() == nil {
				t.Fatalf("round %d: concurrent writers do not share one limiter state", round)
			}
			if writer.state.current().AllowN(now, 1<<20) {
				grants++
			}
		}
		warm := newSpeedLimitWriter(context.Background(), nil, email, "down", 1<<20).(*speedLimitWriter)
		speedLimiters.Delete(key)
		if warm.state.current().AllowN(now, 1) {
			t.Fatalf("round %d: canonical limiter has unspent burst after drain", round)
		}
		if grants != 1 {
			t.Fatalf("round %d: got %d full grants across concurrent first-use links, want exactly 1", round, grants)
		}
	}
}
