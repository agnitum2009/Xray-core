package dispatcher

import (
	"context"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func TestLabSpeedHot(t *testing.T) {
	const email = "lab-speed-hot@example.invalid"
	const other = "lab-speed-other@example.invalid"
	for _, customer := range []string{email, other} {
		for _, direction := range []string{"up", "down"} {
			defer speedLimiters.Delete(speedLimitKey(customer, direction))
		}
	}

	ctx := context.Background()
	acquire := func(customer, direction string, speed uint64) *rate.Limiter {
		if direction == "up" {
			wrapped := newSpeedLimitReader(ctx, nil, customer, direction, speed)
			if wrapped == nil {
				return nil
			}
			return wrapped.(*speedLimitReader).limiter
		}
		wrapped := newSpeedLimitWriter(ctx, nil, customer, direction, speed)
		if wrapped == nil {
			return nil
		}
		return wrapped.(*speedLimitWriter).limiter
	}

	for _, direction := range []string{"up", "down"} {
		t.Run(direction, func(t *testing.T) {
			old := acquire(email, direction, 10<<20)
			if old == nil || old.Limit() != 10<<20 {
				t.Fatal("initial link did not get 10 MiB/s")
			}
			updated := acquire(email, direction, 2<<20)
			if updated == nil || updated.Limit() != 2<<20 {
				t.Fatal("new link did not get 2 MiB/s")
			}

			now := time.Now()
			burstAllowed := updated.AllowN(now, updated.Burst())
			oldAllowed := old.AllowN(now, 1)
			if !burstAllowed {
				t.Fatal("could not establish a depleted new bucket for the probe")
			}
			// Characterize the baseline without making a stale bucket a required behavior.
			t.Logf("%s old_Bps=%.0f new_Bps=%.0f shared=%t extra_grant=%t quota_ok=%t",
				direction, old.Limit(), updated.Limit(), old == updated, oldAllowed,
				old.Limit() == updated.Limit() && !oldAllowed)

			if got := acquire(email, direction, 0); got != nil {
				t.Fatalf("%s zero-speed limiter = %v, want nil", direction, got)
			}
			rateDuringClear := updated.Limit()
			reloaded := acquire(email, direction, 2<<20)
			if reloaded == nil || reloaded.Limit() != 2<<20 {
				t.Fatal("re-enabled link did not get 2 MiB/s")
			}
			t.Logf("%s cleared_new_link=true existing_after_clear_Bps=%.0f reused_on_enable=%t",
				direction, rateDuringClear, reloaded == updated)

			oppositeDirection := "down"
			if direction == "down" {
				oppositeDirection = "up"
			}
			if opposite := acquire(email, oppositeDirection, 2<<20); opposite == nil || opposite == reloaded {
				t.Errorf("%s and %s limiters are not independent", direction, oppositeDirection)
			}
			if otherLimiter := acquire(other, direction, 2<<20); otherLimiter == nil || otherLimiter == reloaded {
				t.Errorf("%s limiters are shared across customers", direction)
			}
		})
	}
}
