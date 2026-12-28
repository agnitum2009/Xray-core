package stats_test

import (
	"context"
	"sync"
	"testing"

	statsapp "github.com/xtls/xray-core/app/stats"
	featurestats "github.com/xtls/xray-core/features/stats"
)

func newManager(t *testing.T) *statsapp.Manager {
	t.Helper()
	m, err := statsapp.NewManager(context.Background(), &statsapp.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestConcurrentGetOrRegisterHitReturnsSameInstance(t *testing.T) {
	m := newManager(t)
	c, err := m.RegisterCounter("hit-counter")
	if err != nil {
		t.Fatal(err)
	}
	om, err := m.RegisterOnlineMap("hit-map")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 2000; j++ {
				gotC, err := m.GetOrRegisterCounter("hit-counter")
				if err != nil || gotC != c {
					t.Errorf("counter mismatch: %v %v", gotC, err)
					return
				}
				gotOM, err := m.GetOrRegisterOnlineMap("hit-map")
				if err != nil || gotOM != om {
					t.Errorf("online map mismatch: %v %v", gotOM, err)
					return
				}
				if m.GetCounter("hit-counter") != c || m.GetOnlineMap("hit-map") != om {
					t.Error("lookup mismatch")
					return
				}
				m.VisitCounters(func(_ string, counter featurestats.Counter) bool { return true })
				m.VisitOnlineMaps(func(_ string, cur featurestats.OnlineMap) bool { return true })
				m.GetAllOnlineUsers()
				ip := string(rune('a' + (id % 8)))
				om.AddIP(ip)
				om.Count()
				om.ForEach(func(string, int64) bool { return true })
				if j%100 == 0 {
					om.RemoveIP(ip)
				}
			}
		}(i)
	}
	wg.Wait()

	count := 0
	om.ForEach(func(string, int64) bool { count++; return true })
	if int(om.Count()) != count {
		t.Fatalf("Count=%d, ForEach=%d", om.Count(), count)
	}
}

func TestConcurrentGetOrRegisterMissRaceSingleInstance(t *testing.T) {
	m := newManager(t)
	start := make(chan struct{})
	cs := make(chan interface{}, 64)
	oms := make(chan interface{}, 64)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			c, err := m.GetOrRegisterCounter("miss-counter")
			if err != nil {
				t.Error(err)
			}
			cs <- c
			om, err := m.GetOrRegisterOnlineMap("miss-map")
			if err != nil {
				t.Error(err)
			}
			oms <- om
		}()
	}
	close(start)
	wg.Wait()
	close(cs)
	close(oms)

	var firstC interface{}
	for c := range cs {
		if firstC == nil {
			firstC = c
		} else if c != firstC {
			t.Fatal("different counter instances")
		}
	}
	var firstOM interface{}
	for om := range oms {
		if firstOM == nil {
			firstOM = om
		} else if om != firstOM {
			t.Fatal("different online map instances")
		}
	}
	if m.GetCounter("miss-counter") != firstC || m.GetOnlineMap("miss-map") != firstOM {
		t.Fatal("registry lookup does not match created instance")
	}
}

func TestUnregisterThenGetOrRegisterCreatesFreshInstance(t *testing.T) {
	m := newManager(t)
	c1, err := m.GetOrRegisterCounter("recreate-counter")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.UnregisterCounter("recreate-counter"); err != nil {
		t.Fatal(err)
	}
	c2, err := m.GetOrRegisterCounter("recreate-counter")
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		t.Fatal("counter was not recreated")
	}

	om1, err := m.GetOrRegisterOnlineMap("recreate-map")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.UnregisterOnlineMap("recreate-map"); err != nil {
		t.Fatal(err)
	}
	om2, err := m.GetOrRegisterOnlineMap("recreate-map")
	if err != nil {
		t.Fatal(err)
	}
	if om1 == om2 {
		t.Fatal("online map was not recreated")
	}
}
