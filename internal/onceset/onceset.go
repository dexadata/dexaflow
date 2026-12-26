// Package onceset remembers ids until they expire, so each is accepted once
// per process: a token id, a consent or a sign-in state that must not be
// replayed while it is still valid.
package onceset

import (
	"sync"
	"time"
)

// Max caps a Set. Entries leave it when they expire; a full set refuses new
// entries rather than forgetting live ones, since forgetting one would let it
// be replayed. Every entry is a verified credential, so filling the set takes
// that many of them within their lifetime.
const Max = 100_000

// Set is a bounded set of ids with expiry. The zero value is ready to use and
// safe for concurrent use.
type Set struct {
	mu  sync.Mutex
	exp map[string]time.Time
}

// Claim records id until exp and reports whether it was not already there,
// live, at now. When the set is full it drops the expired entries first, and
// refuses when it is still full.
func (s *Set) Claim(id string, exp, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.exp == nil {
		s.exp = make(map[string]time.Time)
	}
	if until, seen := s.exp[id]; seen && now.Before(until) {
		return false
	}
	if len(s.exp) >= Max {
		for k, until := range s.exp {
			if !now.Before(until) {
				delete(s.exp, k)
			}
		}
		if len(s.exp) >= Max {
			return false
		}
	}
	s.exp[id] = exp
	return true
}

// Len is the number of entries the set holds, expired ones included until a
// full set prunes them.
func (s *Set) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.exp)
}
