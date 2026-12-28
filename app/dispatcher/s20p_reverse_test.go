package dispatcher

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/stats"
)

type s2vWriter struct {
	closed atomic.Int32
}

func (w *s2vWriter) WriteMultiBuffer(b buf.MultiBuffer) error {
	return nil
}

func (w *s2vWriter) Close() error {
	w.closed.Add(1)
	return nil
}

func (w *s2vWriter) Interrupt() {}

type s2vSM struct {
	stats.NoopManager
	tr *stats.SessionTracker
}

func (s *s2vSM) Sessions() *stats.SessionTracker { return s.tr }

type s2vWorkerRec struct {
	ctx    context.Context
	cancel context.CancelFunc
	writer *s2vWriter
}

func s2vCtx(email string, dl, sl uint32, ip string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	ctx = session.ContextWithInbound(ctx, &session.Inbound{
		Source: net.TCPDestination(net.ParseAddress(ip), 1234),
		User: &protocol.MemoryUser{
			Email:        email,
			DeviceLimit:  dl,
			SessionLimit: sl,
		},
	})
	return ctx, cancel
}

func s2vOpen(ctx context.Context, sm stats.Manager) (*s2vWriter, bool) {
	w := &s2vWriter{}
	l := newTestLink()
	l.Writer = w
	_, ok := WrapLinkChecked(ctx, testPolicyManager{}, sm, l)
	return w, ok
}

func s2vActiveWorkers(ws []*s2vWorkerRec) int {
	n := 0
	for _, w := range ws {
		if w.ctx.Err() == nil {
			n++
		}
	}
	return n
}

func TestS20PReversePickerNeverPollutesAndRetriesRecover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := new(stats.SessionTracker)
		sm := &s2vSM{tr: tr}
		const email = "bridge-s20p"
		var workers []*s2vWorkerRec
		var cancels []context.CancelFunc

		openTunnel := func() (*s2vWorkerRec, bool, *s2vWriter) {
			ctx, cancel := s2vCtx(email, 0, 2, "10.0.0.1")
			w, ok := s2vOpen(ctx, sm)
			cancels = append(cancels, cancel)
			if ok {
				rec := &s2vWorkerRec{ctx: ctx, cancel: cancel, writer: w}
				workers = append(workers, rec)
				return rec, true, w
			}
			cancel()
			synctest.Wait()
			return nil, false, w
		}

		admitted := 0
		for range 4 {
			_, ok, w := openTunnel()
			if ok {
				admitted++
				if w.closed.Load() != 0 {
					t.Fatal("admitted tunnel closed")
				}
			} else if w.closed.Load() != 1 {
				t.Fatalf("rejected tunnel close count = %d, want 1", w.closed.Load())
			}
		}
		if admitted != 2 || len(workers) != 2 || tr.Snapshot(false)[email].Active != 2 {
			t.Fatalf("admitted=%d workers=%d active=%d", admitted, len(workers), tr.Snapshot(false)[email].Active)
		}
		for _, w := range workers {
			if w.writer.closed.Load() != 0 {
				t.Fatal("picker worker was closed")
			}
		}

		// Bridge periodic retry while full is rejected and never enters picker.
		_, ok, wRetry := openTunnel()
		if ok || wRetry.closed.Load() != 1 || len(workers) != 2 {
			t.Fatalf("retry ok=%v closed=%d workers=%d", ok, wRetry.closed.Load(), len(workers))
		}
		for _, rec := range workers {
			if rec.writer.closed.Load() != 0 || rec.ctx.Err() != nil {
				t.Fatal("existing tunnel blackholed")
			}
		}

		// WAN/radio drop cancels ctx without closing tunnel writer.
		workers[0].cancel()
		synctest.Wait()
		if tr.Snapshot(false)[email].Active != 1 {
			t.Fatalf("active after drop = %d, want 1", tr.Snapshot(false)[email].Active)
		}
		_, ok, _ = openTunnel()
		if !ok || len(workers) != 3 || s2vActiveWorkers(workers) != 2 {
			t.Fatalf("ok=%v raw=%d activeWorkers=%d", ok, len(workers), s2vActiveWorkers(workers))
		}
		for _, rec := range workers {
			if rec.ctx.Err() == nil && rec.writer.closed.Load() != 0 {
				t.Fatal("active replacement tunnel closed")
			}
		}
		for _, cancel := range cancels {
			cancel()
		}
		synctest.Wait()
		if tr.Snapshot(false)[email].Active != 0 {
			t.Fatal("sessions leaked")
		}
	})
}

func TestS20PReverseDeviceAndSessionQuotaIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := new(stats.SessionTracker)
		sm := &s2vSM{tr: tr}
		const email = "user-quota-isolation"
		ctx1, cancel1 := s2vCtx(email, 2, 2, "1.1.1.1")
		ctx2, cancel2 := s2vCtx(email, 2, 2, "2.2.2.2")
		w1, ok1 := s2vOpen(ctx1, sm)
		w2, ok2 := s2vOpen(ctx2, sm)
		if !ok1 || !ok2 || w1.closed.Load() != 0 || w2.closed.Load() != 0 || tr.Snapshot(false)[email].Active != 2 {
			t.Fatal("initial admissions failed")
		}

		ctx3, cancel3 := s2vCtx(email, 2, 2, "3.3.3.3")
		_, ok3 := s2vOpen(ctx3, sm)
		if ok3 || tr.Snapshot(false)[email].Active != 2 {
			t.Fatal("third device admitted or changed Active")
		}
		cancel3()
		synctest.Wait()
		ips, devices := loadDeviceQuota(t, email)
		if devices != 2 || len(ips) != 2 || ips["3.3.3.3"] != 0 {
			t.Fatalf("device rejection leaked IP ref: devices=%d ips=%v", devices, ips)
		}

		// Same already-registered IP passes allowDevice, then hits session quota.
		ctx4, cancel4 := s2vCtx(email, 2, 2, "1.1.1.1")
		w4, ok4 := s2vOpen(ctx4, sm)
		if ok4 || w4.closed.Load() != 1 {
			t.Fatalf("session rejection did not close exactly once: ok=%v closed=%d", ok4, w4.closed.Load())
		}
		cancel4()
		synctest.Wait()
		if tr.Snapshot(false)[email].Active != 2 {
			t.Fatal("session rejection changed active count")
		}
		ips, devices = loadDeviceQuota(t, email)
		if devices != 2 || ips["1.1.1.1"] != 1 || ips["2.2.2.2"] != 1 {
			t.Fatalf("session rejection left temporary IP ref: devices=%d ips=%v, want refs 1 each", devices, ips)
		}

		cancel1()
		cancel2()
		synctest.Wait()
		if _, loaded := deviceLimitUsers.Load(email); loaded {
			t.Fatal("device/IP refcounts leaked")
		}
		if tr.Snapshot(false)[email].Active != 0 {
			t.Fatal("session tracker leaked")
		}
	})
}

func TestS20PReverseNonSessionProviderFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := struct{ stats.Manager }{stats.NoopManager{}}
		ctxA, cancelA := s2vCtx("no-provider", 1, 5, "5.5.5.5")
		ctxB, cancelB := s2vCtx("no-provider", 1, 5, "6.6.6.6")
		defer cancelA()
		defer cancelB()
		wA, okA := s2vOpen(ctxA, sm)
		if !okA || wA.closed.Load() != 0 {
			t.Fatal("fallback first link rejected")
		}
		wB, okB := s2vOpen(ctxB, sm)
		if okB || wB.closed.Load() != 1 {
			t.Fatalf("DeviceLimit not enforced without SessionProvider: ok=%v closed=%d", okB, wB.closed.Load())
		}
		cancelB()
		cancelA()
		synctest.Wait()
	})
}
