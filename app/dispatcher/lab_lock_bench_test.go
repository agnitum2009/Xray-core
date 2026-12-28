package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/features/stats"
)

func labBenchEmail(i int) string {
	return fmt.Sprintf("user-%d@bench.invalid", i&255)
}

func BenchmarkLabAllowDeviceParallel(b *testing.B) {
	for _, mode := range []string{"pooled_ip", "churn_ip"} {
		b.Run(mode, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				worker := 0
				for pb.Next() {
					ctx, cancel := context.WithCancel(context.Background())
					ip := fmt.Sprintf("10.1.1.%d", 1+(worker&7))
					if mode == "churn_ip" {
						ip = fmt.Sprintf("10.%d.%d.%d", worker&255, (worker>>8)&255, 1+(worker%120))
					}
					allowDevice(ctx, labBenchEmail(worker), 64, ip)
					cancel()
					worker++
				}
			})
		})
	}
}

func BenchmarkLabSessionParallel(b *testing.B) {
	for _, withSnapshot := range []bool{false, true} {
		name := "plain"
		if withSnapshot {
			name = "with_snapshot"
		}
		b.Run(name, func(b *testing.B) {
			var tracker stats.SessionTracker
			stop := make(chan struct{})
			var done sync.WaitGroup
			if withSnapshot {
				done.Add(1)
				go func() {
					defer done.Done()
					ticker := time.NewTicker(250 * time.Microsecond)
					defer ticker.Stop()
					for {
						select {
						case <-stop:
							return
						case <-ticker.C:
							tracker.Snapshot(true)
						}
					}
				}()
			}
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					rel, ok := tracker.Begin(labBenchEmail(i), 1000000)
					i++
					if ok {
						rel()
					}
				}
			})
			close(stop)
			done.Wait()
		})
	}
}

var labBenchSM = func() *appstats.Manager {
	sm, err := appstats.NewManager(context.Background(), &appstats.Config{})
	if err != nil {
		panic(err)
	}
	for i := 0; i < 256; i++ {
		_, _ = sm.GetOrRegisterCounter("user>>>" + labBenchEmail(i) + ">>>traffic>>>uplink")
		_, _ = sm.GetOrRegisterOnlineMap("user>>>" + labBenchEmail(i) + ">>>online")
	}
	return sm
}()

func BenchmarkLabStatsRegistryParallel(b *testing.B) {
	for _, kind := range []string{"counter", "online"} {
		b.Run(kind, func(b *testing.B) {
			sm := labBenchSM
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					name := "user>>>" + labBenchEmail(i) + ">>>online"
					if kind == "counter" {
						_, _ = sm.GetOrRegisterCounter("user>>>" + labBenchEmail(i) + ">>>traffic>>>uplink")
					} else {
						_, _ = sm.GetOrRegisterOnlineMap(name)
					}
					i++
				}
			})
		})
	}
}
