package dispatcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
)

type srWriter struct {
	writeErr   error
	closeCalls atomic.Int32
}

func (w *srWriter) WriteMultiBuffer(buf.MultiBuffer) error {
	return w.writeErr
}

func (w *srWriter) Close() error {
	w.closeCalls.Add(1)
	return nil
}

func srUserContext(user *protocol.MemoryUser) context.Context {
	return session.ContextWithInbound(context.Background(), &session.Inbound{User: user})
}

type srPolicy struct {
	policy.Manager
}

func (srPolicy) ForLevel(uint32) policy.Session {
	return policy.Session{}
}

func TestSessionReleaseContextTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "sr-context@bench.invalid"
		tracker := new(stats.SessionTracker)
		ctx1, cancel1 := context.WithCancel(srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 1}))
		writer1 := new(srWriter)
		link1 := &transport.Link{Writer: writer1}
		if !admitSessionForLink(ctx1, tracker, link1) {
			t.Fatal("first admission rejected")
		}
		if active := tracker.Snapshot(false)[email].Active; active != 1 {
			t.Fatalf("active after first admission = %d, want 1", active)
		}

		ctx2, cancel2 := context.WithCancel(srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 1}))
		defer cancel2()
		writer2 := new(srWriter)
		link2 := &transport.Link{Writer: writer2}
		if admitSessionForLink(ctx2, tracker, link2) {
			t.Fatal("second admission succeeded while first context remained active")
		}
		if link2.Writer != writer2 {
			t.Fatal("rejected link writer was wrapped")
		}

		cancel1()
		synctest.Wait()
		if active := tracker.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("active after context cancellation = %d, want 0", active)
		}
		if closes := writer1.closeCalls.Load(); closes != 0 {
			t.Fatalf("first writer Close calls = %d, want 0", closes)
		}

		ctx3, cancel3 := context.WithCancel(srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 1}))
		link3 := &transport.Link{Writer: new(srWriter)}
		if !admitSessionForLink(ctx3, tracker, link3) {
			t.Fatal("admission after context release rejected")
		}
		if err := common.Close(link3.Writer); err != nil {
			t.Fatal(err)
		}
		cancel3()
		synctest.Wait()
		if active := tracker.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("active after final release = %d, want 0", active)
		}
	})
}

func TestSessionReleaseWriterTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "sr-writer@bench.invalid"
		tracker := new(stats.SessionTracker)
		ctx, cancel := context.WithCancel(srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 2}))
		link1 := &transport.Link{Writer: new(srWriter)}
		link2 := &transport.Link{Writer: &srWriter{writeErr: errors.New("broken")}}
		if !admitSessionForLink(ctx, tracker, link1) || !admitSessionForLink(ctx, tracker, link2) {
			t.Fatal("initial admissions rejected")
		}
		if active := tracker.Snapshot(false)[email].Active; active != 2 {
			t.Fatalf("active after admissions = %d, want 2", active)
		}

		if err := common.Close(link1.Writer); err != nil {
			t.Fatal(err)
		}
		if active := tracker.Snapshot(false)[email].Active; active != 1 {
			t.Fatalf("active immediately after writer close = %d, want 1", active)
		}
		if err := link2.Writer.WriteMultiBuffer(nil); err == nil {
			t.Fatal("write error was not propagated")
		}
		if active := tracker.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("active immediately after write error = %d, want 0", active)
		}

		cancel()
		synctest.Wait()
		if active := tracker.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("active after duplicate context releases = %d, want 0", active)
		}

		newContext := func() context.Context {
			return srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 1})
		}
		ctx3, cancel3 := context.WithCancel(newContext())
		link3 := &transport.Link{Writer: new(srWriter)}
		if !admitSessionForLink(ctx3, tracker, link3) {
			t.Fatal("first admission at replacement limit rejected")
		}
		ctx4, cancel4 := context.WithCancel(newContext())
		defer cancel4()
		if admitSessionForLink(ctx4, tracker, &transport.Link{Writer: new(srWriter)}) {
			t.Fatal("second admission at replacement limit succeeded")
		}
		if err := common.Close(link3.Writer); err != nil {
			t.Fatal(err)
		}
		cancel3()
		synctest.Wait()
	})
}

func TestSessionReleaseGetLinkMux(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "sr-mux@bench.invalid"
		d := &DefaultDispatcher{sessions: new(stats.SessionTracker), policy: srPolicy{}}
		ctx, cancel := context.WithCancel(session.ContextWithInbound(context.Background(), &session.Inbound{
			Source: net.TCPDestination(net.ParseAddress("1.2.3.4"), 1234),
			User:   &protocol.MemoryUser{Email: email, SessionLimit: 3},
		}))

		in1, out1, rej1 := d.getLink(ctx)
		in2, out2, rej2 := d.getLink(ctx)
		in3, out3, rej3 := d.getLink(ctx)
		if rej1 || rej2 || rej3 {
			t.Fatal("one of the first three getLink calls was rejected")
		}
		if active := d.sessions.Snapshot(false)[email].Active; active != 3 {
			t.Fatalf("active after three getLink calls = %d, want 3", active)
		}

		in4, out4, rej4 := d.getLink(ctx)
		if !rej4 {
			t.Fatal("fourth getLink call was not rejected")
		}
		if _, err := in4.Reader.ReadMultiBuffer(); err == nil {
			t.Fatal("rejected inbound pipe reader remained open")
		}
		if _, err := out4.Reader.ReadMultiBuffer(); err == nil {
			t.Fatal("rejected outbound pipe reader remained open")
		}
		if active := d.sessions.Snapshot(false)[email].Active; active != 3 {
			t.Fatalf("active after rejected getLink = %d, want 3", active)
		}

		if err := common.Close(in1.Writer); err != nil {
			t.Fatal(err)
		}
		if err := common.Close(out1.Writer); err != nil {
			t.Fatal(err)
		}
		if active := d.sessions.Snapshot(false)[email].Active; active != 2 {
			t.Fatalf("active after inner stream close = %d, want 2", active)
		}

		in5, out5, rej5 := d.getLink(ctx)
		if rej5 {
			t.Fatal("replacement inner stream was rejected")
		}
		if active := d.sessions.Snapshot(false)[email].Active; active != 3 {
			t.Fatalf("active after replacement stream = %d, want 3", active)
		}

		writers := []buf.Writer{in2.Writer, out2.Writer, in3.Writer, out3.Writer, in5.Writer, out5.Writer}
		for range 2 {
			for _, writer := range writers {
				_ = common.Close(writer)
			}
		}
		cancel()
		synctest.Wait()
		if active := d.sessions.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("final active = %d, want 0", active)
		}
	})
}

func TestSessionReleaseMixedTriggerRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const email = "sr-hot@bench.invalid"
		tracker := new(stats.SessionTracker)
		var workers sync.WaitGroup
		for worker := range 32 {
			workers.Add(1)
			go func(worker int) {
				defer workers.Done()
				for iteration := range 200 {
					ctx, cancel := context.WithCancel(srUserContext(&protocol.MemoryUser{Email: email, SessionLimit: 8}))
					link := &transport.Link{Writer: new(srWriter)}
					if admitSessionForLink(ctx, tracker, link) && (worker+iteration)%2 == 1 {
						_ = common.Close(link.Writer)
					}
					cancel()
				}
			}(worker)
		}
		workers.Wait()
		synctest.Wait()
		if active := tracker.Snapshot(false)[email].Active; active != 0 {
			t.Fatalf("active after mixed concurrent releases = %d, want 0", active)
		}
	})
}
