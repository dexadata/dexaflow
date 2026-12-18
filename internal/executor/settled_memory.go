package executor

import (
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// settledPods is the reconciler's memory of the terminal pods it settled or
// found already settled, by pod UID (ADR 0115 section 5, #1610). A later
// sweep skips the settle of a remembered pod, and only the settle: the second
// one was an attempt- and epoch-guarded no-op, one or two round trips per pod
// and sweep for the ten minutes a finished pod is kept. A UID names one pod,
// so the pod of a cleared and redispatched attempt, or a legacy reschedule
// poke with epoch 0, is never taken for an earlier one.
//
// The sweep and the pod event settles run concurrently, so the map is behind
// a lock. It belongs to one leadership: every access first compares the
// leadership stamp with the one the entries were recorded under and starts
// empty when they differ, so a process that lost leadership holds nothing and
// a new leader starts with an empty memory. ForgetSettledPods empties it on a
// failover the scheduler detects, since the settles it remembers may be among
// the commits the failover lost. Nothing detects one with incremental_tick
// off, so the memory never decides a delete: a remembered pod is settled
// once more right before the sweep deletes it (lastSettles).
type settledPods struct {
	mu          sync.Mutex
	uids        map[types.UID]struct{}
	term        time.Time
	leaderSince func() time.Time
}

// sync drops the entries of another leadership. Callers hold mu.
func (s *settledPods) sync() {
	if s.leaderSince == nil {
		return
	}
	if now := s.leaderSince(); !now.Equal(s.term) {
		s.uids = nil
		s.term = now
	}
}

// has reports whether the pod was settled under this leadership.
func (s *settledPods) has(pod *corev1.Pod) bool {
	if pod.UID == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sync()
	_, ok := s.uids[pod.UID]
	return ok
}

// remember records a settled pod. A pod without a UID (an object no
// apiserver stored) is never remembered.
func (s *settledPods) remember(pod *corev1.Pod) {
	if pod.UID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sync()
	if s.term.IsZero() && s.leaderSince != nil {
		// Not leading: nothing this process settles now belongs to a term.
		return
	}
	if s.uids == nil {
		s.uids = map[types.UID]struct{}{}
	}
	s.uids[pod.UID] = struct{}{}
}

// retain forgets the pods a complete sweep no longer saw: they are gone.
func (s *settledPods) retain(pods []*corev1.Pod) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sync()
	if len(s.uids) == 0 {
		return
	}
	seen := make(map[types.UID]struct{}, len(pods))
	for _, pod := range pods {
		seen[pod.UID] = struct{}{}
	}
	for uid := range s.uids {
		if _, ok := seen[uid]; !ok {
			delete(s.uids, uid)
		}
	}
}

// clear empties the memory.
func (s *settledPods) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uids = nil
}

// size is the number of remembered pods of the current leadership.
func (s *settledPods) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sync()
	return len(s.uids)
}

// SetLeaderSince ties the reconciler's memory of settled pods to one
// leadership: fn reports when this process last acquired leadership, or the
// zero time while it does not lead (Scheduler.LeaderSince). Unset, the
// memory lives as long as the reconciler.
func (r *Reconciler) SetLeaderSince(fn func() time.Time) {
	r.settled.mu.Lock()
	defer r.settled.mu.Unlock()
	r.settled.leaderSince = fn
	r.settled.uids = nil
	r.settled.term = time.Time{}
	if fn != nil {
		r.settled.term = fn()
	}
}

// ForgetSettledPods empties the reconciler's memory of settled pods, so the
// next sweep settles every terminal pod again. The scheduler calls it on a
// failover it detects (ADR 0115 section 2): the settles the memory holds may
// be among the commits the failover lost.
func (r *Reconciler) ForgetSettledPods() { r.settled.clear() }
