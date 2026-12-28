package dispatcher

import (
	"context"
	"strings"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func TestLabSpeedHot(t *testing.T) {
	const email = "lab-speed-hot@example.invalid"
	const other = "lab-speed-other@example.invalid"
	for _, customer := range []string{email, other} {
		for _, direction := range []string{"up", "down"} {
			t.Cleanup(func() { speedLimiters.Delete(speedLimitKey(customer, direction)) })
		}
	}

	ctx := context.Background()
	for _, direction := range []string{"up", "down"} {
		t.Run(direction, func(t *testing.T) {
			var state *userSpeedLimiter
			if direction == "up" {
				state = newSpeedLimitReader(ctx, nil, email, direction, 10<<20).(*speedLimitReader).state
			} else {
				state = newSpeedLimitWriter(ctx, nil, email, direction, 10<<20).(*speedLimitWriter).state
			}
			setDirection := func(rateBps uint64) {
				if direction == "up" {
					SyncUserSpeedLimits(email, rateBps, 10<<20)
				} else {
					SyncUserSpeedLimits(email, 10<<20, rateBps)
				}
			}

			setDirection(2 << 20)
			lim := state.current()
			if lim == nil || lim.Limit() != rate.Limit(2<<20) {
				t.Fatalf("existing link did not adopt 2 MiB/s: %+v", lim)
			}
			now := time.Now()
			lim.AllowN(now, lim.Burst())
			if lim.AllowN(now, 1) {
				t.Fatal("limiter granted beyond shared burst")
			}

			SyncUserSpeedLimits(strings.ToUpper(email), 3<<20, 3<<20)
			if lim := state.current(); lim == nil || lim.Limit() != rate.Limit(3<<20) {
				t.Fatalf("case-insensitive email sync did not update existing link: %+v", lim)
			}

			setDirection(0)
			if lim := state.current(); lim != nil {
				t.Fatalf("existing link still limited after clear: %v", lim.Limit())
			}
			setDirection(2 << 20)
			if lim := state.current(); lim == nil || lim.Limit() != rate.Limit(2<<20) {
				t.Fatalf("existing link did not resume 2 MiB/s after clear: %+v", lim)
			}
		})
	}

	SyncUserSpeedLimits(other, 1<<20, 1<<20)
	if lim := lookupSpeedState(other, "down", 1<<20).current(); lim == nil || lim.Limit() != rate.Limit(1<<20) {
		t.Fatal("other customer limiter was not isolated")
	}
}
