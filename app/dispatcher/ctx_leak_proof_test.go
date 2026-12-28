package dispatcher

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/stats"
)

type leakProofPolicy struct{ policy.Manager }

func (leakProofPolicy) ForLevel(uint32) policy.Session { return policy.Session{} }

func TestCtxCancelWithoutWriterCloseReleasesSession(t *testing.T) {
	tracker := new(stats.SessionTracker)
	d := &DefaultDispatcher{sessions: tracker, policy: leakProofPolicy{}}
	const email = "ctx-leak-proof@s20p.invalid"
	ctx, cancel := context.WithCancel(session.ContextWithInbound(context.Background(), &session.Inbound{
		Source: net.TCPDestination(net.ParseAddress("10.44.0.1"), 4567),
		User:   &protocol.MemoryUser{Email: email, SessionLimit: 2},
	}))

	in1, out1, rej1 := d.getLink(ctx)
	in2, out2, rej2 := d.getLink(ctx)
	defer func() {
		_ = common.Close(in1.Writer)
		_ = common.Close(out1.Writer)
		_ = common.Close(in2.Writer)
		_ = common.Close(out2.Writer)
	}()
	if rej1 || rej2 {
		t.Fatal("initial admissions rejected")
	}
	if got := tracker.Snapshot(false)[email].Active; got != 2 {
		t.Fatalf("initial Active = %d, want 2", got)
	}

	cancel()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if tracker.Snapshot(false)[email].Active == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("after 2s Active = %d, want 0 (session leaked when ctx canceled without writer Close)", tracker.Snapshot(false)[email].Active)
}
