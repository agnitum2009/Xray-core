package dispatcher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

func labSLTCollect(mb buf.MultiBuffer) []byte {
	var out []byte
	for _, b := range mb {
		if b != nil && !b.IsEmpty() {
			out = append(out, b.Bytes()...)
		}
	}
	buf.ReleaseMulti(mb)
	return out
}

// Verify that wrapLink's returned Reader always satisfies buf.TimeoutReader even
// when speedLimitReader wraps it, so DispatchLink's sniffing branch cannot panic.
func TestLabSLTWrapLinkReaderImplementsTimeoutReader(t *testing.T) {
	email := fmt.Sprintf("slt-wrap-%d@example.test", time.Now().UnixNano())
	t.Cleanup(func() {
		speedLimiters.Delete(speedLimitKey(email, "up"))
		speedLimiters.Delete(speedLimitKey(email, "down"))
	})

	for _, upLimit := range []uint64{0, 5 * 1024 * 1024} {
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{
			Source: net.TCPDestination(net.ParseAddress("10.0.0.2"), 12345),
			User: &protocol.MemoryUser{
				Email:        email,
				UpSpeedLimit: upLimit,
			},
		})
		rPipe, _ := pipe.New(pipe.OptionsFromContext(ctx)...)
		link := &transport.Link{Reader: rPipe, Writer: &wlCloseWriter{}}
		out, ok := wrapLink(ctx, testPolicyManager{}, stats.NoopManager{}, link)
		if !ok {
			t.Fatalf("wrapLink rejected unexpectedly (upLimit=%d)", upLimit)
		}
		if _, ok := out.Reader.(buf.TimeoutReader); !ok {
			t.Fatalf("wrapLink reader type %T does not implement buf.TimeoutReader (upLimit=%d); DispatchLink sniffing would panic", out.Reader, upLimit)
		}
	}
}

func TestLabSLTSpeedLimitReaderTimeoutSemanticsAndRateLimit(t *testing.T) {
	email := fmt.Sprintf("slt-sem-%d@example.test", time.Now().UnixNano())
	t.Cleanup(func() {
		speedLimiters.Delete(speedLimitKey(email, "up"))
		speedLimiters.Delete(speedLimitKey(email, "down"))
	})
	SyncUserSpeedLimits(email, 0, 0)

	innerR, innerW := pipe.New(pipe.OptionsFromContext(context.Background())...)
	inner := &buf.TimeoutWrapperReader{Reader: innerR}
	sr := newSpeedLimitReader(context.Background(), inner, email, "up", 0)
	tr, ok := sr.(buf.TimeoutReader)
	if !ok {
		t.Fatalf("speedLimitReader %T does not implement buf.TimeoutReader", sr)
	}

	// 1. Timeout with no data must mirror TimeoutWrapperReader semantics: (nil, nil).
	start := time.Now()
	mb, err := tr.ReadMultiBufferTimeout(40 * time.Millisecond)
	if err != nil || mb != nil {
		t.Fatalf("expected (nil, nil) on timeout, got mb=%v err=%v", mb, err)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("timeout returned too early: %v", elapsed)
	}

	// 2. Data written after timeout start must be delivered by a subsequent read (no loss).
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = innerW.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("hello-sniff"))})
	}()
	mb2, err := tr.ReadMultiBufferTimeout(500 * time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected read error: %v", err)
	}
	if got := string(labSLTCollect(mb2)); got != "hello-sniff" {
		t.Fatalf("read bytes = %q, want %q", got, "hello-sniff")
	}

	// 3. Timeout reads must still pass through the rate limiter (cannot bypass).
	SyncUserSpeedLimits(email, 512*1024, 0)
	lim := sr.(*speedLimitReader).state.current()
	if lim == nil {
		t.Fatal("expected non-nil limiter after SyncUserSpeedLimits")
	}
	// Drain initial burst tokens so timing reflects sustained token rate.
	_ = lim.AllowN(time.Now(), lim.Burst())
	time.Sleep(20 * time.Millisecond)

	go func() {
		for range 16 {
			_ = innerW.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 32*1024))})
		}
	}()
	readBytes := 0
	t0 := time.Now()
	deadline := time.Now().Add(5 * time.Second)
	for readBytes < 256*1024 && time.Now().Before(deadline) {
		mb, err := tr.ReadMultiBufferTimeout(200 * time.Millisecond)
		if err != nil {
			t.Fatalf("read error during rate-limit check: %v", err)
		}
		readBytes += len(labSLTCollect(mb))
	}
	elapsed := time.Since(t0)
	// 256 KiB at 512 KiB/s takes >= ~0.35s once burst is drained; generous bound to avoid CI flake.
	if readBytes < 256*1024 {
		t.Fatalf("read too few bytes (%d) before deadline", readBytes)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("rate limit bypassed on ReadMultiBufferTimeout: read %d bytes in %v (limit 512 KiB/s)", readBytes, elapsed)
	}

	// 4. Hot reset to unlimited restores immediate reads on the same wrapper instance.
	SyncUserSpeedLimits(email, 0, 0)
	go func() {
		_ = innerW.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("after-unlimited"))})
	}()
	// Drain any remaining queued blocks from step 3 in FIFO order until marker arrives.
	acc := ""
	tReset := time.Now()
	for time.Since(tReset) < 2*time.Second {
		mb3, err := tr.ReadMultiBufferTimeout(200 * time.Millisecond)
		if err != nil {
			t.Fatalf("read after hot reset failed: err=%v", err)
		}
		acc += string(labSLTCollect(mb3))
		if strings.Contains(acc, "after-unlimited") {
			break
		}
	}
	if !strings.Contains(acc, "after-unlimited") {
		t.Fatalf("marker not received after hot reset")
	}
	innerR.Interrupt()
	_ = innerW.Close()
}
