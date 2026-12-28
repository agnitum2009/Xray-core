package stats_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/xtls/xray-core/features/stats"
)

func TestSessionTrackerZeroValueAndConcurrentDoubleRelease(t *testing.T) {
	t.Parallel()
	var tracker stats.SessionTracker
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("zero-value snapshot = %v", got)
	}
	empty, ok := tracker.Begin("", 1)
	if !ok {
		t.Fatal("empty email rejected")
	}
	empty()
	empty()
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("empty email was tracked: %v", got)
	}

	free1, ok := tracker.Begin("unlimited", 0)
	if !ok {
		t.Fatal("unlimited session rejected")
	}
	free2, ok := tracker.Begin("unlimited", 0)
	if !ok {
		t.Fatal("second unlimited session rejected")
	}
	release, ok := tracker.Begin("shared", 1)
	if !ok {
		t.Fatal("session rejected")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release()
		}()
	}
	wg.Wait()
	got := tracker.Snapshot(false)
	if got["shared"] != (stats.SessionCounts{Active: 0, Peak: 1}) {
		t.Fatalf("concurrent release changed counts incorrectly: %v", got["shared"])
	}
	if got["unlimited"] != (stats.SessionCounts{Active: 2, Peak: 2}) {
		t.Fatalf("unlimited counts = %v", got["unlimited"])
	}
	free1()
	free2()
	got = tracker.Snapshot(true)
	if got["unlimited"] != (stats.SessionCounts{Active: 0, Peak: 2}) {
		t.Fatalf("reset counts = %v", got["unlimited"])
	}
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("idle users retained: %v", got)
	}
}

func TestSessionTrackerWindowSemantics(t *testing.T) {
	t.Parallel()
	var tracker stats.SessionTracker
	releases := make([]func(), 0, 7)
	for range 7 {
		release, ok := tracker.Begin("user", 7)
		if !ok {
			t.Fatal("session below limit rejected")
		}
		releases = append(releases, release)
	}
	for _, release := range releases[:5] {
		release()
	}
	if got := tracker.Snapshot(true)["user"]; got != (stats.SessionCounts{Active: 2, Peak: 7}) {
		t.Fatalf("first window = %v", got)
	}
	releases[5]()
	releases[6]()
	if got := tracker.Snapshot(true)["user"]; got != (stats.SessionCounts{Active: 0, Peak: 2}) {
		t.Fatalf("second window = %v", got)
	}
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("idle user retained: %v", got)
	}
}

func TestSessionTrackerConcurrentPerUserCap(t *testing.T) {
	t.Parallel()
	var tracker stats.SessionTracker
	const users = 32
	const workers = 32
	start := make(chan struct{})
	releaseHeld := make(chan struct{})
	initialDone := make(chan struct{}, users*workers)
	var wg sync.WaitGroup
	for user := range users {
		email := fmt.Sprintf("user-%d", user)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for iteration := range 32 {
					release, ok := tracker.Begin(email, 5)
					if iteration == 0 {
						initialDone <- struct{}{}
					}
					if !ok {
						continue
					}
					if iteration == 0 {
						<-releaseHeld
					}
					release()
				}
			}()
		}
	}
	close(start)
	for range users * workers {
		<-initialDone
	}
	for email, counts := range tracker.Snapshot(false) {
		if counts.Active > 5 || counts.Peak > 5 {
			t.Fatalf("%s exceeded cap: %v", email, counts)
		}
	}
	close(releaseHeld)
	wg.Wait()
	got := tracker.Snapshot(true)
	if len(got) != users {
		t.Fatalf("snapshotted %d users, want %d", len(got), users)
	}
	for email, counts := range got {
		if counts.Active != 0 || counts.Peak > 5 {
			t.Fatalf("%s final counts = %v", email, counts)
		}
	}
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("idle users retained: %v", got)
	}
}

func TestSessionTrackerABAStress(t *testing.T) {
	t.Parallel()
	var tracker stats.SessionTracker
	start := make(chan struct{})
	var workers sync.WaitGroup
	for range 16 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for range 2000 {
				release, ok := tracker.Begin("hot", 100)
				if ok {
					release()
				}
			}
		}()
	}
	var snapshots sync.WaitGroup
	snapshots.Add(1)
	go func() {
		defer snapshots.Done()
		<-start
		for iteration := range 2000 {
			tracker.Snapshot(iteration%2 == 0)
		}
	}()
	close(start)
	workers.Wait()
	snapshots.Wait()
	if got := tracker.Snapshot(true); len(got) != 1 || got["hot"].Active != 0 {
		t.Fatalf("final window = %v", got)
	}
	if got := tracker.Snapshot(false); len(got) != 0 {
		t.Fatalf("phantom or leaked entries: %v", got)
	}
}
