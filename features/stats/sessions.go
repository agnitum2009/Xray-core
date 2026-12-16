package stats

import (
	"maps"
	"sync"
)

const SessionStatsPattern = "sessions>>>"

type SessionProvider interface {
	Sessions() *SessionTracker
}

type SessionCounts struct {
	Active uint32
	Peak   uint32
}

type SessionTracker struct {
	mu    sync.Mutex
	users map[string]SessionCounts
}

func (s *SessionTracker) Begin(email string, limit uint32) (func(), bool) {
	if email == "" {
		return func() {}, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := s.users[email]
	if limit != 0 && counts.Active >= limit {
		return nil, false
	}
	if s.users == nil {
		s.users = make(map[string]SessionCounts)
	}
	counts.Active++
	counts.Peak = max(counts.Peak, counts.Active)
	s.users[email] = counts

	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		counts := s.users[email]
		counts.Active--
		s.users[email] = counts
	}), true
}

func (s *SessionTracker) Snapshot(reset bool) map[string]SessionCounts {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !reset {
		return maps.Clone(s.users)
	}
	/* Rotate the high-water window, never the live admission count. */
	previous := s.users
	s.users = nil
	for email, counts := range previous {
		if counts.Active != 0 {
			if s.users == nil {
				s.users = make(map[string]SessionCounts)
			}
			s.users[email] = SessionCounts{Active: counts.Active, Peak: counts.Active}
		}
	}
	return previous
}
