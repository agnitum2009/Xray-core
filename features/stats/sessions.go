package stats

import (
	"sync"
	"sync/atomic"
)

const SessionStatsPattern = "sessions>>>"

type SessionProvider interface {
	Sessions() *SessionTracker
}

type SessionCounts struct {
	Active uint32
	Peak   uint32
}

type sessionUser struct {
	mu     sync.Mutex
	active uint32
	peak   uint32
}

type SessionTracker struct {
	users sync.Map
}

func (s *SessionTracker) Begin(email string, limit uint32) (func(), bool) {
	if email == "" {
		return func() {}, true
	}
	for {
		value, ok := s.users.Load(email)
		if !ok {
			value, _ = s.users.LoadOrStore(email, &sessionUser{})
		}
		u := value.(*sessionUser)
		u.mu.Lock()
		current, ok := s.users.Load(email)
		if !ok || current != u {
			u.mu.Unlock()
			continue
		}
		if limit != 0 && u.active >= limit {
			u.mu.Unlock()
			return nil, false
		}
		u.active++
		u.peak = max(u.peak, u.active)
		u.mu.Unlock()

		var released atomic.Bool
		return func() {
			if !released.CompareAndSwap(false, true) {
				return
			}
			u.mu.Lock()
			u.active--
			u.mu.Unlock()
		}, true
	}
}

func (s *SessionTracker) Snapshot(reset bool) map[string]SessionCounts {
	result := make(map[string]SessionCounts)
	s.users.Range(func(key, value any) bool {
		email := key.(string)
		u := value.(*sessionUser)
		u.mu.Lock()
		counts := SessionCounts{Active: u.active, Peak: u.peak}
		result[email] = counts
		if reset {
			keep := u.active != 0
			if keep {
				u.peak = u.active
			} else {
				s.users.CompareAndDelete(email, u)
			}
		}
		u.mu.Unlock()
		return true
	})
	return result
}
