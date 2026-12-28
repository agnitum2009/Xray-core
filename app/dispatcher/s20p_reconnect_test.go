package dispatcher

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
)

type s2rCloseWriter struct {
	buf.Writer
	closeCalls atomic.Int32
}

func (w *s2rCloseWriter) Close() error {
	w.closeCalls.Add(1)
	return nil
}

type s2rLive struct {
	cancel context.CancelFunc
	link   *transport.Link
	writer *s2rCloseWriter
}

type s2rRequest struct {
	email string
	limit uint32
}

func s2rUserCtx(parent context.Context, email string, limit uint32) (context.Context, context.CancelFunc) {
	base, cancel := context.WithCancel(parent)
	ctx := session.ContextWithInbound(base, &session.Inbound{
		User: &protocol.MemoryUser{Email: email, SessionLimit: limit},
	})
	return ctx, cancel
}

func s2rAdmitAll(root context.Context, tracker *stats.SessionTracker, requests []s2rRequest) []s2rAttempt {
	start := make(chan struct{})
	results := make(chan s2rAttempt, len(requests))
	for _, request := range requests {
		go func(req s2rRequest) {
			<-start
			ctx, cancel := s2rUserCtx(root, req.email, req.limit)
			link := newTestLink()
			writer := &s2rCloseWriter{Writer: link.Writer}
			link.Writer = writer
			ok := admitSessionForLink(ctx, tracker, link)
			if !ok {
				cancel()
			}
			results <- s2rAttempt{
				email: req.email,
				live:  s2rLive{cancel: cancel, link: link, writer: writer},
				ok:    ok,
			}
		}(request)
	}
	close(start)
	attempts := make([]s2rAttempt, 0, len(requests))
	for range requests {
		attempts = append(attempts, <-results)
	}
	return attempts
}

type s2rAttempt struct {
	email string
	live  s2rLive
	ok    bool
}

func TestS20PRadioDropReconnectNeverLocksOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker := new(stats.SessionTracker)
		root, rootCancel := context.WithCancel(context.Background())
		defer rootCancel()

		requests := make([]s2rRequest, 16)
		for i := range requests {
			requests[i] = s2rRequest{email: fmt.Sprintf("radio-%02d@s20p", i), limit: 1}
		}
		attempts := s2rAdmitAll(root, tracker, requests)
		live := make([]s2rLive, 0, 16)
		for _, attempt := range attempts {
			if !attempt.ok {
				t.Fatalf("initial admission rejected for %s", attempt.email)
			}
			live = append(live, attempt.live)
		}

		for round := range 300 {
			for _, connection := range live {
				connection.cancel()
			}
			synctest.Wait()
			for _, connection := range live {
				if got := connection.writer.closeCalls.Load(); got != 0 {
					t.Fatalf("round %d: radio-drop writer Close calls = %d", round, got)
				}
			}

			attempts = s2rAdmitAll(root, tracker, requests)
			live = live[:0]
			for _, attempt := range attempts {
				if !attempt.ok {
					t.Fatalf("round %d: first reconnect rejected for %s", round, attempt.email)
				}
				live = append(live, attempt.live)
			}
			snapshot := tracker.Snapshot(false)
			for _, request := range requests {
				if got := snapshot[request.email].Active; got != 1 {
					t.Fatalf("round %d: Active(%s) = %d, want 1", round, request.email, got)
				}
			}
		}

		for _, connection := range live {
			connection.cancel()
		}
		synctest.Wait()
		snapshot := tracker.Snapshot(false)
		for _, request := range requests {
			if got := snapshot[request.email].Active; got != 0 {
				t.Fatalf("final Active(%s) = %d, want 0", request.email, got)
			}
		}
		for _, connection := range live {
			if got := connection.writer.closeCalls.Load(); got != 0 {
				t.Fatalf("final radio-drop writer Close calls = %d", got)
			}
		}
	})
}

func TestS20PBurstReconnectMixedPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker := new(stats.SessionTracker)
		root, rootCancel := context.WithCancel(context.Background())
		defer rootCancel()

		emails := make([]string, 8)
		for i := range emails {
			emails[i] = fmt.Sprintf("mixed-%02d@s20p", i)
		}
		live := make(map[string][]s2rLive, len(emails))
		for round := range 100 {
			for emailIndex, email := range emails {
				for slot, connection := range live[email] {
					if (round+emailIndex+slot)%2 == 0 {
						_ = common.Close(connection.link.Writer)
					} else {
						connection.cancel()
					}
				}
			}
			synctest.Wait()

			requests := make([]s2rRequest, 0, 16)
			for _, email := range emails {
				for range 2 {
					requests = append(requests, s2rRequest{email: email, limit: 2})
				}
			}
			attempts := s2rAdmitAll(root, tracker, requests)
			next := make(map[string][]s2rLive, len(emails))
			for _, attempt := range attempts {
				if !attempt.ok {
					t.Fatalf("round %d: first reconnect rejected for %s", round, attempt.email)
				}
				next[attempt.email] = append(next[attempt.email], attempt.live)
			}
			live = next
			snapshot := tracker.Snapshot(false)
			for _, email := range emails {
				counts := snapshot[email]
				if len(live[email]) != 2 || counts.Active != 2 || counts.Peak > 2 {
					t.Fatalf("round %d: %s connections=%d Active=%d Peak=%d", round, email, len(live[email]), counts.Active, counts.Peak)
				}
			}
		}

		for _, connections := range live {
			for _, connection := range connections {
				connection.cancel()
				_ = common.Close(connection.link.Writer)
			}
		}
		synctest.Wait()
		snapshot := tracker.Snapshot(false)
		for _, email := range emails {
			if got := snapshot[email].Active; got != 0 {
				t.Fatalf("final Active(%s) = %d, want 0", email, got)
			}
		}
	})
}

func TestS20PConcurrentContentionNoCounterCorruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker := new(stats.SessionTracker)
		root, rootCancel := context.WithCancel(context.Background())
		defer rootCancel()
		const email = "contended@s20p"

		stopMonitor := make(chan struct{})
		monitorDone := make(chan struct{})
		monitorFailure := make(chan string, 1)
		go func() {
			defer close(monitorDone)
			for {
				select {
				case <-stopMonitor:
					return
				default:
				}
				counts := tracker.Snapshot(false)[email]
				if counts.Active > 4 || counts.Peak > 4 {
					select {
					case monitorFailure <- fmt.Sprintf("counter corruption: Active=%d Peak=%d", counts.Active, counts.Peak):
					default:
					}
					return
				}
				runtime.Gosched()
			}
		}()

		start := make(chan struct{})
		var workers sync.WaitGroup
		for worker := range 32 {
			workers.Add(1)
			go func() {
				defer workers.Done()
				<-start
				for iteration := range 500 {
					ctx, cancel := s2rUserCtx(root, email, 4)
					link := newTestLink()
					link.Writer = &s2rCloseWriter{Writer: link.Writer}
					if !admitSessionForLink(ctx, tracker, link) {
						cancel()
						continue
					}
					runtime.Gosched()
					if (worker+iteration)%2 == 0 {
						_ = common.Close(link.Writer)
						cancel()
					} else {
						cancel()
						_ = common.Close(link.Writer)
					}
					if worker%2 == 0 {
						_ = common.Close(link.Writer)
					}
				}
			}()
		}
		close(start)
		workers.Wait()
		close(stopMonitor)
		<-monitorDone
		synctest.Wait()

		select {
		case failure := <-monitorFailure:
			t.Error(failure)
		default:
		}
		counts := tracker.Snapshot(false)[email]
		if counts.Active != 0 || counts.Peak > 4 {
			t.Fatalf("final counts: Active=%d Peak=%d, want Active=0 Peak<=4", counts.Active, counts.Peak)
		}
	})
}
