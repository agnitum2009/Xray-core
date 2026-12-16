package dispatcher

import (
	"testing"

	"github.com/xtls/xray-core/features/stats"
)

func TestBeginSessionLimitsAndReleasesByEmail(t *testing.T) {
	var sessions stats.SessionTracker

	release, ok := sessions.Begin("session@example.com", 1)
	if !ok {
		t.Fatal("first session should be allowed")
	}
	if _, ok := sessions.Begin("session@example.com", 1); ok {
		t.Fatal("second session should be rejected")
	}

	release()
	if releaseAgain, ok := sessions.Begin("session@example.com", 1); !ok {
		t.Fatal("session slot was not released")
	} else {
		releaseAgain()
	}
}
