package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

type fixedFakeWriter struct {
	buf.Writer
	mu      sync.Mutex
	calls   int
	lastLen int32
}

func (w *fixedFakeWriter) WriteMultiBuffer(m buf.MultiBuffer) error {
	n := m.Len()
	buf.ReleaseMulti(m)
	w.mu.Lock()
	w.calls++
	w.lastLen = n
	w.mu.Unlock()
	return nil
}

func (w *fixedFakeWriter) lastWriteLen() int32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastLen
}

func (w *fixedFakeWriter) writeCalls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls
}

type fixedFakeReader struct {
	buf.Reader
}

func (r *fixedFakeReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return buf.MultiBuffer{buf.FromBytes([]byte("payload"))}, nil
}

func TestFixedSpeedColdConcurrentSingleBucket(t *testing.T) {
	const (
		rounds     = 60
		goroutines = 32
		limit      = 2 << 20
	)

	for round := range rounds {
		email := fmt.Sprintf("fix-cold-%d@example.test", round)
		key := speedLimitKey(email, "down")
		speedLimiters.Delete(key)

		var ready, done sync.WaitGroup
		start := make(chan struct{})
		var got [goroutines]*speedLimitWriter

		ready.Add(goroutines)
		for i := range goroutines {
			slot := &got[i]
			done.Go(func() {
				ready.Done()
				<-start
				*slot = newSpeedLimitWriter(context.Background(), nil, email, "down", limit).(*speedLimitWriter)
			})
		}

		ready.Wait()
		close(start)
		done.Wait()

		if got[0] == nil || got[0].state == nil {
			t.Fatalf("round %d: first cold writer has nil state", round)
		}
		baseState := got[0].state
		baseLimiter := baseState.current()
		if baseLimiter == nil {
			t.Fatalf("round %d: first cold writer has nil limiter", round)
		}

		for i, w := range got {
			if w == nil || w.state != baseState {
				t.Fatalf("round %d: writer %d does not share canonical state", round, i)
			}
			if w.state.current() != baseLimiter {
				t.Fatalf("round %d: writer %d does not share canonical limiter", round, i)
			}
		}

		now := time.Now()
		granted := 0
		for _, w := range got {
			if w.state.current().AllowN(now, limit) {
				granted++
			}
		}
		if granted != 1 {
			t.Fatalf("round %d: expected exactly 1 granted request, got %d", round, granted)
		}
		speedLimiters.Delete(key)
	}
}

func TestFixedSpeedHotUpdateExistingAndNew(t *testing.T) {
	ctx := context.Background()
	email := "fix-hot@example.test"
	other := "fix-hot-other@example.test"

	t.Cleanup(func() {
		speedLimiters.Delete(speedLimitKey(email, "down"))
		speedLimiters.Delete(speedLimitKey(email, "up"))
		speedLimiters.Delete(speedLimitKey(other, "down"))
		speedLimiters.Delete(speedLimitKey(other, "up"))
	})

	fw1 := &fixedFakeWriter{}
	fw2 := &fixedFakeWriter{}
	fwDuringClear := &fixedFakeWriter{}
	fwStale := &fixedFakeWriter{}
	fwEmpty := &fixedFakeWriter{}
	frUp := &fixedFakeReader{}

	wOld := newSpeedLimitWriter(ctx, fw1, email, "down", 10<<20).(*speedLimitWriter)
	wUp := newSpeedLimitReader(ctx, frUp, email, "up", 10<<20).(*speedLimitReader)

	SyncUserSpeedLimits(email, 8<<20, 2<<20)

	downLim := wOld.state.current()
	if downLim == nil || downLim.Limit() != 2<<20 {
		t.Fatalf("existing down writer limit = %v, want %d", downLim, 2<<20)
	}
	upLim := wUp.state.current()
	if upLim == nil || upLim.Limit() != 8<<20 {
		t.Fatalf("existing up reader limit = %v, want %d", upLim, 8<<20)
	}

	wNew := newSpeedLimitWriter(ctx, fw2, email, "down", 2<<20).(*speedLimitWriter)
	if wNew.state.current() != wOld.state.current() {
		t.Fatal("new down writer does not share existing limiter")
	}

	now := time.Now()
	lim := wOld.state.current()
	burst := lim.Burst()
	if !lim.AllowN(now, burst) {
		t.Fatalf("first AllowN(%d) was denied", burst)
	}
	if wOld.state.current().AllowN(now, 1) || wNew.state.current().AllowN(now, 1) {
		t.Fatal("got extra quota from a shared pool")
	}

	SyncUserSpeedLimits(email, 0, 0)
	if wOld.state.current() != nil || wNew.state.current() != nil || wUp.state.current() != nil {
		t.Fatal("limiter was not cleared to unlimited after sync")
	}

	wDuringClear := newSpeedLimitWriter(ctx, fwDuringClear, email, "down", 0).(*speedLimitWriter)
	if wDuringClear == nil || wDuringClear.state == nil || wDuringClear.state.current() != nil {
		t.Fatal("writer created while unlimited has wrong state")
	}

	if err := wOld.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("ok"))}); err != nil {
		t.Fatalf("pass-through write while unlimited failed: %v", err)
	}
	if got := fw1.lastWriteLen(); got != 2 || fw1.writeCalls() != 1 {
		t.Fatalf("pass-through write = (calls=%d, len=%d), want (1, 2)", fw1.writeCalls(), fw1.lastWriteLen())
	}

	SyncUserSpeedLimits(email, 4<<20, 3<<20)

	sharedDown := wOld.state.current()
	if sharedDown == nil {
		t.Fatal("wOld limiter nil after re-enable")
	}
	for _, tc := range []struct {
		name string
		w    *speedLimitWriter
	}{{"wOld", wOld}, {"wNew", wNew}, {"wDuringClear", wDuringClear}} {
		lim := tc.w.state.current()
		if lim == nil || lim.Limit() != 3<<20 || lim != sharedDown {
			t.Fatalf("%s does not share the re-enabled 3 MiB/s down limiter", tc.name)
		}
	}

	upAfter := wUp.state.current()
	if upAfter == nil || upAfter.Limit() != 4<<20 {
		t.Fatal("wUp did not adopt re-enabled 4 MiB/s up limit")
	}

	wStale := newSpeedLimitWriter(ctx, fwStale, email, "down", 10<<20).(*speedLimitWriter)
	if wStale.state.current() != wOld.state.current() || wOld.state.current().Limit() != 3<<20 {
		t.Fatalf("stale snapshot overwrote authoritative down limit: got %v, want %d", wOld.state.current().Limit(), 3<<20)
	}

	SyncUserSpeedLimits(other, 1<<20, 1<<20)
	if wOld.state.current().Limit() != 3<<20 || wUp.state.current().Limit() != 4<<20 {
		t.Fatal("other customer sync changed email limiters")
	}

	fwUnwrapped := newSpeedLimitWriter(ctx, fwEmpty, "", "down", 5<<20)
	if fwUnwrapped != fwEmpty {
		t.Fatal("empty email writer was wrapped instead of returned unchanged")
	}
}

func TestFixedSpeedReaderUnlimitedPassThrough(t *testing.T) {
	ctx := context.Background()
	email := "fix-reader@example.test"
	t.Cleanup(func() {
		speedLimiters.Delete(speedLimitKey(email, "up"))
		speedLimiters.Delete(speedLimitKey(email, "down"))
	})

	r1 := newSpeedLimitReader(ctx, &fixedFakeReader{}, email, "up", 1<<20).(*speedLimitReader)
	for round := range 2 {
		if round == 1 {
			SyncUserSpeedLimits(email, 0, 0)
			if r1.state.current() != nil {
				t.Fatal("reader limiter not cleared after unlimited sync")
			}
		}
		mb, err := r1.ReadMultiBuffer()
		if err != nil || mb.Len() != 7 {
			buf.ReleaseMulti(mb)
			t.Fatalf("round %d read = (%d bytes, %v), want (7, nil)", round, mb.Len(), err)
		}
		buf.ReleaseMulti(mb)
	}
}
