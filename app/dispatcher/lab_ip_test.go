package dispatcher

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestLabIPQuota(t *testing.T) {
	assertNoEntry := func(t *testing.T, email string) {
		t.Helper()
		if _, ok := deviceLimitUsers.Load(email); ok {
			t.Fatalf("deviceLimitUsers still has an entry for %q", email)
		}
	}

	t.Run("two links on ipA plus ipB", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				limit      = 2
				emailA     = "lab-ip-quota-a-20261228@example.invalid"
				emailOther = "lab-ip-quota-other-20261228@example.invalid"
				ipA        = "192.0.2.10"
				ipB        = "192.0.2.11"
				ipC        = "192.0.2.12"
			)

			ctxA1, cancelA1 := context.WithCancel(context.Background())
			defer cancelA1()
			ctxA2, cancelA2 := context.WithCancel(context.Background())
			defer cancelA2()
			ctxB, cancelB := context.WithCancel(context.Background())
			defer cancelB()
			ctxOther, cancelOther := context.WithCancel(context.Background())
			defer cancelOther()

			probeC := func() bool {
				ctx, cancel := context.WithCancel(context.Background())
				allowed := allowDevice(ctx, emailA, limit, ipC)
				cancel()
				synctest.Wait()
				return allowed
			}

			if !allowDevice(ctxA1, emailA, limit, ipA) {
				t.Fatal("first link on ipA was denied, want allowed")
			}
			if !allowDevice(ctxA2, emailA, limit, ipA) {
				t.Fatal("second simultaneous link on ipA was denied, want allowed")
			}
			if !allowDevice(ctxB, emailA, limit, ipB) {
				t.Fatal("link on ipB was denied, want allowed at quota 2")
			}
			if probeC() {
				t.Fatal("link on ipC was allowed at quota 2, want denied")
			}
			if !allowDevice(ctxOther, emailOther, limit, ipC) {
				t.Fatal("other account link on ipC was denied, want allowed")
			}

			cancelA1()
			synctest.Wait()
			if probeC() {
				t.Fatal("link on ipC was allowed after canceling one of two ipA links, want denied")
			}

			cancelA2()
			synctest.Wait()
			ctxC, cancelC := context.WithCancel(context.Background())
			defer cancelC()
			if !allowDevice(ctxC, emailA, limit, ipC) {
				t.Fatal("link on ipC was denied after canceling the final ipA link, want allowed")
			}

			cancelB()
			cancelC()
			cancelOther()
			synctest.Wait()

			assertNoEntry(t, emailA)
			assertNoEntry(t, emailOther)
		})
	})

	t.Run("zero limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				email = "lab-ip-quota-zero-20261228@example.invalid"
				ip1   = "192.0.2.20"
				ip2   = "192.0.2.21"
			)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if !allowDevice(ctx, email, 0, ip1) {
				t.Fatal("allowDevice with zero limit denied ip1, want allowed")
			}
			if !allowDevice(ctx, email, 0, ip2) {
				t.Fatal("allowDevice with zero limit denied ip2, want allowed")
			}
			assertNoEntry(t, email)

			cancel()
			synctest.Wait()
			assertNoEntry(t, email)
		})
	})

	t.Run("concurrent distinct IPs under quota 2", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				email = "lab-ip-quota-race-20261228@example.invalid"
				limit = 2
			)
			ips := [...]string{"198.51.100.21", "198.51.100.22", "198.51.100.23"}

			start := make(chan struct{})
			ready := make(chan struct{}, len(ips))
			type outcome struct {
				allowed bool
				cancel  context.CancelFunc
			}
			results := make(chan outcome, len(ips))

			for _, ip := range ips {
				go func(ip string) {
					ctx, cancel := context.WithCancel(context.Background())
					ready <- struct{}{}
					<-start
					results <- outcome{
						allowed: allowDevice(ctx, email, limit, ip),
						cancel:  cancel,
					}
				}(ip)
			}

			for range ips {
				<-ready
			}
			close(start)

			outcomes := make([]outcome, 0, len(ips))
			allowed := 0
			for range ips {
				result := <-results
				outcomes = append(outcomes, result)
				if result.allowed {
					allowed++
				}
			}
			for _, result := range outcomes {
				result.cancel()
			}
			synctest.Wait()

			if allowed != 2 {
				t.Fatalf("concurrently allowed %d distinct IPs under quota 2, want 2", allowed)
			}
			assertNoEntry(t, email)
		})
	})
}
