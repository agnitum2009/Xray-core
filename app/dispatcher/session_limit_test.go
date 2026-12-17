package dispatcher

import (
	"context"
	"testing"

	"github.com/xtls/xray-core/app/stats"
	feature_stats "github.com/xtls/xray-core/features/stats"
)

func newTestStatsManager(t *testing.T) feature_stats.Manager {
	t.Helper()
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func sessionCounterValue(t *testing.T, sm feature_stats.Manager, name string) int64 {
	t.Helper()
	c := sm.GetCounter(name)
	if c == nil {
		t.Fatalf("counter %q not found", name)
	}
	return c.Value()
}

func TestBeginSessionLimitsAndReleasesByEmail(t *testing.T) {
	const email = "session@example.com"
	sessionLimitUsers.Delete(email)
	sessionCountersByMail.Delete(email)
	t.Cleanup(func() {
		sessionLimitUsers.Delete(email)
		sessionCountersByMail.Delete(email)
	})
	sm := newTestStatsManager(t)
	initSessionStats(sm)

	release, ok := beginSession(sm, email, 1)
	if !ok {
		t.Fatal("first session should be allowed")
	}
	if _, ok := beginSession(sm, email, 1); ok {
		t.Fatal("second session should be rejected")
	}
	if got := sessionCounterValue(t, sm, "sessions>>>active>>>"+email); got != 1 {
		t.Fatalf("active after rejection = %d, want 1", got)
	}
	if got := sessionCounterValue(t, sm, "sessions>>>peak>>>"+email); got != 1 {
		t.Fatalf("peak after rejection = %d, want 1", got)
	}

	release()
	if releaseAgain, ok := beginSession(sm, email, 1); !ok {
		t.Fatal("session slot was not released")
	} else {
		releaseAgain()
	}
	if got := sessionCounterValue(t, sm, "sessions>>>active>>>"+email); got != 0 {
		t.Fatalf("active after release = %d, want 0", got)
	}
	if got := sessionCounterValue(t, sm, "sessions>>>peak>>>"+email); got != 1 {
		t.Fatalf("peak after release = %d, want 1", got)
	}
}

func TestSessionCountersTrackUnlimitedClientsAndPeak(t *testing.T) {
	const email = "unlimited@example.com"
	sessionCountersByMail.Delete(email)
	t.Cleanup(func() { sessionCountersByMail.Delete(email) })
	sm := newTestStatsManager(t)
	initSessionStats(sm)

	if got := sessionCounterValue(t, sm, "sessions>>>version"); got != 1 {
		t.Fatalf("version counter = %d, want 1", got)
	}

	release1, ok := beginSession(sm, email, 0)
	if !ok {
		t.Fatal("first unlimited session should be allowed")
	}
	release2, ok := beginSession(sm, email, 0)
	if !ok {
		t.Fatal("second unlimited session should be allowed")
	}
	if got := sessionCounterValue(t, sm, "sessions>>>active>>>"+email); got != 2 {
		t.Fatalf("active = %d, want 2", got)
	}
	if got := sessionCounterValue(t, sm, "sessions>>>peak>>>"+email); got != 2 {
		t.Fatalf("peak = %d, want 2", got)
	}
	release1()
	release2()
	release2() // release is idempotent
	if got := sessionCounterValue(t, sm, "sessions>>>active>>>"+email); got != 0 {
		t.Fatalf("active after release = %d, want 0", got)
	}
	if got := sessionCounterValue(t, sm, "sessions>>>peak>>>"+email); got != 2 {
		t.Fatalf("peak after release = %d, want 2", got)
	}
}
