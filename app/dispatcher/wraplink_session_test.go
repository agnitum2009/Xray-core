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
	"github.com/xtls/xray-core/transport"
)

type wlProviderSM struct {
	stats.NoopManager
	tr *stats.SessionTracker
}

func (w wlProviderSM) Sessions() *stats.SessionTracker { return w.tr }

type wlCloseWriter struct {
	closes atomic.Int32
}

func (w *wlCloseWriter) WriteMultiBuffer(b buf.MultiBuffer) error {
	buf.ReleaseMulti(b)
	return nil
}

func (w *wlCloseWriter) Close() error {
	w.closes.Add(1)
	return nil
}

func wlSessionCtx(parent context.Context, email string, limit uint32, ip string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	in := &session.Inbound{
		Source: net.TCPDestination(net.ParseAddress(ip), 1000),
		User:   &protocol.MemoryUser{Email: email, SessionLimit: limit},
	}
	return session.ContextWithInbound(ctx, in), cancel
}

func wlRawLink(w *wlCloseWriter) *transport.Link {
	return &transport.Link{Writer: w}
}

func TestWrapLinkSessionCheckedEnforcesLimitAndSharesTracker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := new(stats.SessionTracker)
		sm := wlProviderSM{tr: tr}
		email := "wl-session@example.com"

		ctx1, cancel1 := wlSessionCtx(context.Background(), email, 2, "1.2.3.4")
		defer cancel1()
		ctx2, cancel2 := wlSessionCtx(context.Background(), email, 2, "1.2.3.5")
		defer cancel2()
		w1 := new(wlCloseWriter)
		w2 := new(wlCloseWriter)
		if _, ok := WrapLinkChecked(ctx1, testPolicyManager{}, sm, wlRawLink(w1)); !ok {
			t.Fatal("first link unexpectedly rejected")
		}
		if _, ok := WrapLinkChecked(ctx2, testPolicyManager{}, sm, wlRawLink(w2)); !ok {
			t.Fatal("second link unexpectedly rejected")
		}
		if got := tr.Snapshot(false)[email].Active; got != 2 {
			t.Fatalf("Active = %d, want 2", got)
		}

		ctx3, cancel3 := wlSessionCtx(context.Background(), email, 2, "1.2.3.6")
		defer cancel3()
		w3 := new(wlCloseWriter)
		if _, ok := WrapLinkChecked(ctx3, testPolicyManager{}, sm, wlRawLink(w3)); ok {
			t.Fatal("third link unexpectedly admitted")
		}
		if w3.closes.Load() == 0 {
			t.Fatal("rejected link was not closed")
		}
		if got := tr.Snapshot(false)[email].Active; got != 2 {
			t.Fatalf("Active after rejection = %d, want 2", got)
		}

		cancel1()
		synctest.Wait()
		if w1.closes.Load() != 0 {
			t.Fatal("writer1 closed despite ctx-driven release")
		}
		if got := tr.Snapshot(false)[email].Active; got != 1 {
			t.Fatalf("Active after cancel1 = %d, want 1", got)
		}

		ctx4, cancel4 := wlSessionCtx(context.Background(), email, 2, "1.2.3.7")
		defer cancel4()
		w4 := new(wlCloseWriter)
		if _, ok := WrapLinkChecked(ctx4, testPolicyManager{}, sm, wlRawLink(w4)); !ok {
			t.Fatal("fourth link unexpectedly rejected after release")
		}

		cancel2()
		cancel3()
		cancel4()
		synctest.Wait()
		if got := tr.Snapshot(false)[email].Active; got != 0 {
			t.Fatalf("final Active = %d, want 0", got)
		}
	})
}

func TestWrapLinkSessionLegacyWrapLinkEnforcesLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := new(stats.SessionTracker)
		sm := wlProviderSM{tr: tr}
		email := "wl-legacy@example.com"

		ctx1, cancel1 := wlSessionCtx(context.Background(), email, 1, "1.2.3.4")
		defer cancel1()
		w1 := new(wlCloseWriter)
		if got := WrapLink(ctx1, testPolicyManager{}, sm, wlRawLink(w1)); got == nil {
			t.Fatal("WrapLink returned nil")
		}
		if w1.closes.Load() != 0 || tr.Snapshot(false)[email].Active != 1 {
			t.Fatal("first WrapLink session not active and open")
		}

		ctx2, cancel2 := wlSessionCtx(context.Background(), email, 1, "1.2.3.5")
		defer cancel2()
		w2 := new(wlCloseWriter)
		WrapLink(ctx2, testPolicyManager{}, sm, wlRawLink(w2))
		if w2.closes.Load() == 0 {
			t.Fatal("second WrapLink session was not closed on rejection")
		}
		if got := tr.Snapshot(false)[email].Active; got != 1 {
			t.Fatalf("Active = %d, want 1", got)
		}

		cancel1()
		cancel2()
		synctest.Wait()
		if got := tr.Snapshot(false)[email].Active; got != 0 {
			t.Fatalf("final Active = %d, want 0", got)
		}
	})
}

func TestWrapLinkSessionSharedPoolWithDispatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := new(stats.SessionTracker)
		sm := wlProviderSM{tr: tr}
		d := &DefaultDispatcher{sessions: tr, policy: testPolicyManager{}}
		email := "wl-shared@example.com"

		ctx1, cancel1 := wlSessionCtx(context.Background(), email, 1, "1.2.3.4")
		defer cancel1()
		if _, ok := WrapLinkChecked(ctx1, testPolicyManager{}, sm, wlRawLink(new(wlCloseWriter))); !ok {
			t.Fatal("reverse tunnel unexpectedly rejected")
		}
		if got := tr.Snapshot(false)[email].Active; got != 1 {
			t.Fatalf("Active = %d, want 1", got)
		}
		if _, ok := tr.Begin(email, 1); ok {
			t.Fatal("tr.Begin admitted beyond shared SessionLimit")
		}
		ctx2, cancel2 := wlSessionCtx(context.Background(), email, 1, "1.2.3.9")
		defer cancel2()
		if admitSessionForLink(ctx2, d.sessions, wlRawLink(new(wlCloseWriter))) {
			t.Fatal("admitSessionForLink bypassed shared pool")
		}

		cancel1()
		cancel2()
		synctest.Wait()
		if got := tr.Snapshot(false)[email].Active; got != 0 {
			t.Fatalf("final Active = %d, want 0", got)
		}
	})
}
