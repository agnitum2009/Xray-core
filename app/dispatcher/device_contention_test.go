package dispatcher

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
)

func loadDeviceQuota(t *testing.T, email string) (map[string]uint32, uint32) {
	t.Helper()
	raw, ok := deviceLimitUsers.Load(email)
	if !ok {
		t.Fatalf("deviceLimitUsers missing entry for %q", email)
	}
	q := raw.(*deviceQuota)
	q.mu.Lock()
	defer q.mu.Unlock()
	ips := make(map[string]uint32, len(q.ips))
	for ip, refs := range q.ips {
		ips[ip] = refs
	}
	return ips, q.devices
}

func assertNoDeviceQuota(t *testing.T, email string) {
	t.Helper()
	if _, ok := deviceLimitUsers.Load(email); ok {
		t.Fatalf("deviceLimitUsers still has an entry for %q", email)
	}
}

type testPolicyManager struct{ policy.Manager }

func (testPolicyManager) ForLevel(uint32) policy.Session {
	return policy.Session{}
}

type testBufReader struct{}

func (testBufReader) ReadMultiBuffer() (buf.MultiBuffer, error) { return nil, nil }
func (testBufReader) Close() error                              { return nil }

type testBufWriter struct{}

func (testBufWriter) WriteMultiBuffer(buf.MultiBuffer) error { return nil }
func (testBufWriter) Close() error                           { return nil }

func newTestLink() *transport.Link {
	return &transport.Link{Reader: testBufReader{}, Writer: testBufWriter{}}
}

func TestDeviceQuotaBarrier40(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			email = "lab-device-barrier-40-20261228@example.invalid"
			limit = 5
			n     = 40
		)
		type outcome struct {
			allowed bool
			cancel  context.CancelFunc
		}
		start := make(chan struct{})
		results := make(chan outcome, n)
		for i := 0; i < n; i++ {
			go func(i int) {
				<-start
				ctx, cancel := context.WithCancel(context.Background())
				ok := allowDevice(ctx, email, limit, fmt.Sprintf("198.51.100.%d", i+1))
				results <- outcome{allowed: ok, cancel: cancel}
			}(i)
		}
		close(start)
		allowed := 0
		cancels := make([]context.CancelFunc, 0, limit)
		for i := 0; i < n; i++ {
			r := <-results
			if r.allowed {
				allowed++
				cancels = append(cancels, r.cancel)
			} else {
				r.cancel()
			}
		}
		if allowed != limit {
			t.Fatalf("allowed = %d, want %d", allowed, limit)
		}
		ips, devices := loadDeviceQuota(t, email)
		if devices != limit || len(ips) != limit {
			t.Fatalf("active quota = devices:%d ips:%d, want %d", devices, len(ips), limit)
		}
		for ip, refs := range ips {
			if refs != 1 {
				t.Fatalf("refs[%s] = %d, want 1", ip, refs)
			}
		}
		for _, cancel := range cancels {
			cancel()
		}
		synctest.Wait()
		assertNoDeviceQuota(t, email)
	})
}

func TestDeviceQuotaSameIPAndLimitLowering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			email = "lab-device-same-ip-20261228@example.invalid"
			ip1   = "192.0.2.31"
			ip2   = "192.0.2.32"
			ip3   = "192.0.2.33"
		)
		probe := func(limit uint32, ip string) bool {
			ctx, cancel := context.WithCancel(context.Background())
			ok := allowDevice(ctx, email, limit, ip)
			cancel()
			synctest.Wait()
			return ok
		}
		ctx1, cancel1 := context.WithCancel(context.Background())
		ctx1b, cancel1b := context.WithCancel(context.Background())
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel1()
		defer cancel1b()
		defer cancel2()

		if !allowDevice(ctx1, email, 2, ip1) || !allowDevice(ctx1b, email, 2, ip1) {
			t.Fatal("ip1 links denied under quota 2")
		}
		if !allowDevice(ctx2, email, 2, ip2) {
			t.Fatal("second distinct IP ip2 denied at quota 2, want allowed")
		}
		if probe(2, ip3) {
			t.Fatal("third distinct IP ip3 allowed when 2 IPs occupy quota 2, want denied")
		}

		ctxExtra, cancelExtra := context.WithCancel(context.Background())
		defer cancelExtra()
		if !allowDevice(ctxExtra, email, 1, ip1) {
			t.Fatal("existing ip1 denied after limit lowered to 1, want allowed")
		}
		if probe(1, ip3) {
			t.Fatal("new IP ip3 allowed after limit lowered to 1 with 2 IPs active, want denied")
		}
		ips, devices := loadDeviceQuota(t, email)
		if devices != 2 || ips[ip1] != 3 || ips[ip2] != 1 {
			t.Fatalf("quota before closes = devices:%d ips:%v, want devices:2 ip1:3 ip2:1", devices, ips)
		}

		cancel1()
		synctest.Wait()
		ips, devices = loadDeviceQuota(t, email)
		if devices != 2 || ips[ip1] != 2 {
			t.Fatalf("after closing 1 ip1 link = devices:%d ips:%v, want devices:2 ip1:2", devices, ips)
		}
		cancel1b()
		synctest.Wait()
		ips, _ = loadDeviceQuota(t, email)
		if ips[ip1] != 1 {
			t.Fatalf("after closing 2 ip1 links ip1 refs = %d, want 1", ips[ip1])
		}
		cancelExtra()
		synctest.Wait()
		ips, devices = loadDeviceQuota(t, email)
		if devices != 1 || len(ips) != 1 || ips[ip2] != 1 {
			t.Fatalf("after closing all ip1 links = devices:%d ips:%v, want only ip2", devices, ips)
		}
		cancel2()
		synctest.Wait()
		assertNoDeviceQuota(t, email)
	})
}

func TestDeviceQuotaHighChurnABA(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			workers = 16
			iters   = 2000
			limit   = 4
		)
		emails := make([]string, 4)
		for i := range emails {
			emails[i] = fmt.Sprintf("lab-device-churn-%d-20261228@example.invalid", i)
		}
		ips := make([]string, 8)
		for i := range ips {
			ips[i] = fmt.Sprintf("203.0.113.%d", i+1)
		}
		stop := make(chan struct{})
		var readerWG sync.WaitGroup
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for _, email := range emails {
						deviceLimitUsers.Load(email)
					}
					runtime.Gosched()
				}
			}
		}()
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(w int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					email := emails[(w+i)%len(emails)]
					ip := ips[(w*3+i)%len(ips)]
					ctx, cancel := context.WithCancel(context.Background())
					allowDevice(ctx, email, limit, ip)
					cancel()
				}
			}(w)
		}
		wg.Wait()
		close(stop)
		readerWG.Wait()
		synctest.Wait()
		for _, email := range emails {
			assertNoDeviceQuota(t, email)
		}
	})
}

func TestWrapLinkSingleAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			email = "lab-wrap-link-single-20261228@example.invalid"
			ip    = "192.0.2.41"
		)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx = session.ContextWithInbound(ctx, &session.Inbound{
			Source: net.TCPDestination(net.ParseAddress(ip), 1234),
			User: &protocol.MemoryUser{
				Email:        email,
				DeviceLimit:  3,
				SessionLimit: 5,
			},
		})
		link, allowed := wrapLink(ctx, testPolicyManager{}, nil, newTestLink())
		if !allowed {
			t.Fatal("wrapLink denied admission, want allowed")
		}
		if link == nil {
			t.Fatal("wrapLink returned nil link")
		}
		ips, devices := loadDeviceQuota(t, email)
		if devices != 1 || len(ips) != 1 || ips[ip] != 1 {
			t.Fatalf("quota after wrapLink = devices:%d ips:%v, want devices:1 ip[%s]:1", devices, ips, ip)
		}
		cancel()
		synctest.Wait()
		assertNoDeviceQuota(t, email)
	})
}

func TestDispatchLinkDeviceRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			email    = "lab-dispatch-reject-20261228@example.invalid"
			occupied = "192.0.2.50"
			source   = "192.0.2.51"
		)
		preCtx, preCancel := context.WithCancel(context.Background())
		defer preCancel()
		if !allowDevice(preCtx, email, 1, occupied) {
			t.Fatal("failed to occupy device quota")
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx = session.ContextWithInbound(ctx, &session.Inbound{
			Source: net.TCPDestination(net.ParseAddress(source), 2345),
			User: &protocol.MemoryUser{
				Email:        email,
				DeviceLimit:  1,
				SessionLimit: 5,
			},
		})
		d := &DefaultDispatcher{
			policy:   testPolicyManager{},
			sessions: new(stats.SessionTracker),
		}
		err := d.DispatchLink(ctx, net.TCPDestination(net.ParseAddress("1.1.1.1"), 443), newTestLink())
		if err == nil {
			t.Fatal("DispatchLink succeeded with full device quota, want error")
		}
		if snap := d.sessions.Snapshot(false); len(snap) != 0 {
			t.Fatalf("session tracker snapshot = %v, want empty", snap)
		}
		preCancel()
		cancel()
		synctest.Wait()
		assertNoDeviceQuota(t, email)
	})
}
