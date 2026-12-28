package dispatcher

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/stats"
)

func mxWrappedBySessionLimit(w buf.Writer) bool {
	if w == nil {
		return false
	}
	_, ok := w.(*sessionLimitWriter)
	return ok
}

func mxInboundCtx(ctx context.Context, source net.Destination, user *protocol.MemoryUser) context.Context {
	return session.ContextWithInbound(ctx, &session.Inbound{
		Source: source,
		User:   user,
	})
}

func TestSessionPoolUntrackedAndNilGuards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := net.TCPDestination(net.ParseAddress("192.0.2.20"), 30001)

		link := newTestLink()
		if !admitSessionForLink(context.Background(), nil, link) {
			t.Fatal("nil tracker admission must succeed")
		}
		if mxWrappedBySessionLimit(link.Writer) {
			t.Fatal("nil tracker admission must not wrap writer")
		}

		tracker := new(stats.SessionTracker)
		link = newTestLink()
		if !admitSessionForLink(context.Background(), tracker, link) {
			t.Fatal("missing inbound admission must succeed")
		}
		if mxWrappedBySessionLimit(link.Writer) {
			t.Fatal("missing inbound admission must not wrap writer")
		}
		if snap := tracker.Snapshot(false); len(snap) != 0 {
			t.Fatalf("missing inbound added tracker entries: %+v", snap)
		}

		ctx := mxInboundCtx(context.Background(), src, &protocol.MemoryUser{Email: "", SessionLimit: 1})
		link = newTestLink()
		if !admitSessionForLink(ctx, tracker, link) {
			t.Fatal("empty email admission must succeed")
		}
		if mxWrappedBySessionLimit(link.Writer) {
			t.Fatal("empty email admission must not wrap writer")
		}
		if snap := tracker.Snapshot(false); len(snap) != 0 {
			t.Fatalf("empty email added tracker entries: %+v", snap)
		}

		ctx = mxInboundCtx(context.Background(), src, nil)
		link = newTestLink()
		if !admitSessionForLink(ctx, tracker, link) {
			t.Fatal("nil user admission must succeed")
		}
		if mxWrappedBySessionLimit(link.Writer) {
			t.Fatal("nil user admission must not wrap writer")
		}
		if snap := tracker.Snapshot(false); len(snap) != 0 {
			t.Fatalf("nil user added tracker entries: %+v", snap)
		}

		unlimited := new(stats.SessionTracker)
		const unlimitedEmail = "mx-unlimited@bench.invalid"
		base, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx = mxInboundCtx(base, src, &protocol.MemoryUser{Email: unlimitedEmail, SessionLimit: 0})
		link = newTestLink()
		if !admitSessionForLink(ctx, unlimited, link) {
			t.Fatal("unlimited admission must succeed")
		}
		counts := unlimited.Snapshot(false)[unlimitedEmail]
		if counts.Active != 1 || counts.Peak != 1 {
			t.Fatalf("unlimited user should be tracked: Active=%d Peak=%d", counts.Active, counts.Peak)
		}
		cancel()
		synctest.Wait()
		counts = unlimited.Snapshot(false)[unlimitedEmail]
		if counts.Active != 0 {
			t.Fatalf("unlimited user not released on ctx cancel: Active=%d", counts.Active)
		}
		_ = common.Close(link.Writer)
	})
}

func TestSessionPoolMuxInnerStreamLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "mx-pool@bench.invalid"
		d := &DefaultDispatcher{
			sessions: new(stats.SessionTracker),
			policy:   testPolicyManager{},
		}
		base, cancel := context.WithCancel(context.Background())
		defer cancel()
		src := net.TCPDestination(net.ParseAddress("192.0.2.31"), 41001)
		inb := &session.Inbound{
			Source: src,
			User: &protocol.MemoryUser{
				Email:        email,
				SessionLimit: 2,
				DeviceLimit:  2,
			},
		}
		tunnelCtx := session.ContextWithInbound(base, inb)

		_, out0, rej0 := d.getLink(tunnelCtx)
		_, _, rej1 := d.getLink(tunnelCtx)
		if rej0 || rej1 {
			t.Fatal("first two getLink rejected")
		}
		counts := d.sessions.Snapshot(false)[email]
		if counts.Active != 2 || counts.Peak != 2 {
			t.Fatalf("expected Active=2 Peak=2, got Active=%d Peak=%d", counts.Active, counts.Peak)
		}

		_, _, rej2 := d.getLink(tunnelCtx)
		if !rej2 {
			t.Fatal("third getLink should be rejected by session limit")
		}
		if d.sessions.Snapshot(false)[email].Active != 2 {
			t.Fatal("rejected getLink changed Active")
		}
		ips, _ := loadDeviceQuota(t, email)
		if len(ips) != 1 {
			t.Fatalf("device quota should have exactly one IP entry, got %d (%v)", len(ips), ips)
		}

		if err := common.Close(out0.Writer); err != nil {
			t.Fatalf("close inner stream writer: %v", err)
		}
		if counts = d.sessions.Snapshot(false)[email]; counts.Active != 1 {
			t.Fatalf("closing inner stream writer should release immediately: Active=%d", counts.Active)
		}

		_, _, rejR := d.getLink(tunnelCtx)
		if rejR {
			t.Fatal("replacement getLink rejected")
		}
		if d.sessions.Snapshot(false)[email].Active != 2 {
			t.Fatal("replacement stream should restore Active=2")
		}

		cancel()
		synctest.Wait()
		if counts = d.sessions.Snapshot(false)[email]; counts.Active != 0 {
			t.Fatalf("tunnel cancel left Active=%d", counts.Active)
		}
		if _, ok := deviceLimitUsers.Load(email); ok {
			t.Fatal("device quota entry remained after tunnel cancel")
		}
	})
}

func TestSessionPoolMuxInnerStreamEndToEndPipes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "mx-pipes@bench.invalid"
		d := &DefaultDispatcher{
			sessions: new(stats.SessionTracker),
			policy:   testPolicyManager{},
		}
		base, cancel := context.WithCancel(context.Background())
		defer cancel()
		src := net.TCPDestination(net.ParseAddress("192.0.2.32"), 41002)
		ctx := session.ContextWithInbound(base, &session.Inbound{
			Source: src,
			User: &protocol.MemoryUser{
				Email:        email,
				SessionLimit: 1,
				DeviceLimit:  8,
			},
		})

		in1, out1, rej1 := d.getLink(ctx)
		if rej1 || in1 == nil || out1 == nil {
			t.Fatalf("first getLink rejected=%v", rej1)
		}
		if counts := d.sessions.Snapshot(false)[email]; counts.Active != 1 {
			t.Fatalf("expected Active=1, got %d", counts.Active)
		}
		common.Close(out1.Writer)
		common.Interrupt(in1.Reader)
		if counts := d.sessions.Snapshot(false)[email]; counts.Active != 0 {
			t.Fatalf("closing outbound writer should release immediately: Active=%d", counts.Active)
		}

		_, _, rej2 := d.getLink(ctx)
		if rej2 {
			t.Fatal("second getLink rejected after release")
		}

		_, out3, rej3 := d.getLink(ctx)
		if !rej3 {
			t.Fatal("third getLink should be rejected at session limit")
		}
		// Closed pipe WriteMultiBuffer takes ownership of and releases mb on failure;
		// caller must NOT release mb again.
		b := buf.New()
		_, _ = b.Write([]byte("x"))
		mb := buf.MultiBuffer{b}
		if err := out3.Writer.WriteMultiBuffer(mb); err == nil {
			t.Fatal("rejected outbound writer accepted WriteMultiBuffer")
		}

		cancel()
		synctest.Wait()
		if counts := d.sessions.Snapshot(false)[email]; counts.Active != 0 {
			t.Fatalf("final cancel left Active=%d", counts.Active)
		}
		if _, ok := deviceLimitUsers.Load(email); ok {
			t.Fatal("device quota entry remained after final cancel")
		}
	})
}

func TestSessionPoolStressMixedTriggers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			workerCount = 32
			rounds      = 500
			emailCount  = 16
			limit       = 3
		)
		tr := new(stats.SessionTracker)
		tunnelCtx, tunnelCancel := context.WithCancel(context.Background())
		defer tunnelCancel()
		src := net.TCPDestination(net.ParseAddress("192.0.2.40"), 42000)

		emails := make([]string, emailCount)
		inbounds := make([]*session.Inbound, emailCount)
		for i := 0; i < emailCount; i++ {
			email := fmt.Sprintf("mx-stress-%02d@bench.invalid", i)
			emails[i] = email
			inbounds[i] = &session.Inbound{
				Source: src,
				User: &protocol.MemoryUser{
					Email:        email,
					SessionLimit: limit,
					DeviceLimit:  limit,
				},
			}
		}

		stopMonitor := make(chan struct{})
		monitorDone := make(chan struct{})
		go func() {
			defer close(monitorDone)
			for {
				select {
				case <-stopMonitor:
					return
				default:
				}
				for email, counts := range tr.Snapshot(false) {
					if counts.Active > limit || counts.Peak > limit {
						t.Errorf("email %s exceeds limit: %+v", email, counts)
						return
					}
				}
				runtime.Gosched()
			}
		}()

		var wg sync.WaitGroup
		wg.Add(workerCount)
		for w := range workerCount {
			go func(worker int) {
				defer wg.Done()
				for round := range rounds {
					idx := (worker + round) % emailCount
					ctx, cancel := context.WithCancel(session.ContextWithInbound(tunnelCtx, inbounds[idx]))
					link := newTestLink()
					if !admitSessionForLink(ctx, tr, link) {
						cancel()
						continue
					}
					switch round % 4 {
					case 0:
						_ = common.Close(link.Writer)
						_ = common.Close(link.Writer)
						cancel()
					case 1:
						cancel()
						_ = common.Close(link.Writer)
					case 2:
						var race sync.WaitGroup
						race.Add(2)
						go func() {
							defer race.Done()
							_ = common.Close(link.Writer)
							_ = common.Close(link.Writer)
						}()
						go func() {
							defer race.Done()
							cancel()
						}()
						race.Wait()
					default:
						cancel()
					}
				}
			}(w)
		}

		wg.Wait()
		close(stopMonitor)
		<-monitorDone
		tunnelCancel()
		synctest.Wait()

		snap := tr.Snapshot(false)
		for email, c := range snap {
			if c.Active != 0 {
				t.Fatalf("email %s left Active=%d", email, c.Active)
			}
			if c.Peak > limit {
				t.Fatalf("email %s Peak=%d exceeds limit %d", email, c.Peak, limit)
			}
		}
	})
}
