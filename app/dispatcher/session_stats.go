package dispatcher

import (
	"sync"

	"github.com/xtls/xray-core/features/stats"
)

// Session gauge counters sampled by 3x-ui (pattern "sessions>>>"):
//
//	sessions>>>version          = 1 (protocol sentinel)
//	sessions>>>active>>>email   = current admitted proxied links
//	sessions>>>peak>>>email     = high-water mark since core start
//
// Rejected over-limit links are never counted. Counters are created lazily per
// email and persisted for the lifetime of the core so the peak stays readable
// after active returns to zero.
const (
	sessionStatsPrefix  = "sessions>>>"
	sessionStatsVersion = sessionStatsPrefix + "version"
)

type sessionCounters struct {
	active stats.Counter
	peak   stats.Counter
}

var (
	sessionStatsMu        sync.Mutex
	sessionCountersByMail sync.Map // email -> *sessionCounters
)

func initSessionStats(sm stats.Manager) {
	if sm == nil {
		return
	}
	if c, _ := sm.GetOrRegisterCounter(sessionStatsVersion); c != nil && c.Value() != 1 {
		c.Set(1)
	}
}

// pairForEmailLocked requires sessionStatsMu.
func pairForEmailLocked(sm stats.Manager, email string) *sessionCounters {
	if raw, ok := sessionCountersByMail.Load(email); ok {
		return raw.(*sessionCounters)
	}
	active, _ := sm.GetOrRegisterCounter(sessionStatsPrefix + "active>>>" + email)
	peak, _ := sm.GetOrRegisterCounter(sessionStatsPrefix + "peak>>>" + email)
	if active == nil || peak == nil {
		return nil
	}
	pair := &sessionCounters{active: active, peak: peak}
	sessionCountersByMail.Store(email, pair)
	return pair
}

func trackSessionStart(sm stats.Manager, email string) {
	if sm == nil || email == "" {
		return
	}
	sessionStatsMu.Lock()
	defer sessionStatsMu.Unlock()
	pair := pairForEmailLocked(sm, email)
	if pair == nil {
		return
	}
	active := pair.active.Value() + 1
	pair.active.Set(active)
	if active > pair.peak.Value() {
		pair.peak.Set(active)
	}
}

func trackSessionEnd(sm stats.Manager, email string) {
	if sm == nil || email == "" {
		return
	}
	sessionStatsMu.Lock()
	defer sessionStatsMu.Unlock()
	pair := pairForEmailLocked(sm, email)
	if pair == nil {
		return
	}
	if active := pair.active.Value(); active > 0 {
		pair.active.Set(active - 1)
	}
}
