package executor

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
)

// Finished pod collection within a budget (ADR 0115 section 6). The deletes
// the sweep makes take their tokens from the client's token bucket, the
// maintenance client's by default; the per-sweep budget is a share of what
// that bucket refills in one sweep interval, so the rest stays for the pod
// list, the reapers and the other maintenance loops. The age based deletes
// run on a small worker pool, oldest pods first, and the one by one deletes
// of the settled-run collection's 403 fallback count against the same
// budget. What is left waits for the next sweep.

// FinishedPodsRecorder receives the number of finished task pods each sweep
// saw, collected or not (dexaflow_executor_finished_pods).
type FinishedPodsRecorder interface {
	SetExecutorFinishedPods(n int)
}

// SetPodGC bounds the deletes of one sweep to budget (zero or negative: no
// bound, as before) and runs the age based deletes on workers goroutines
// (fewer than one: one).
func (r *Reconciler) SetPodGC(budget, workers int) {
	r.gcBudget = budget
	r.gcWorkers = max(workers, 1)
}

// SetFinishedPodsRecorder wires the finished pods metric; nil records
// nothing.
func (r *Reconciler) SetFinishedPodsRecorder(rec FinishedPodsRecorder) { r.finishedPods = rec }

// gcBudget counts the deletes one sweep may still make.
type gcBudget struct {
	bounded bool
	left    atomic.Int64
}

// newGCBudget starts a sweep's budget.
func (r *Reconciler) newGCBudget() *gcBudget {
	b := &gcBudget{bounded: r.gcBudget > 0}
	b.left.Store(int64(r.gcBudget))
	return b
}

// take spends one delete, reporting false once the budget is spent.
func (b *gcBudget) take() bool {
	if b == nil || !b.bounded {
		return true
	}
	return b.left.Add(-1) >= 0
}

// collectAged deletes the finished pods past the grace period, oldest first,
// on the worker pool, until the budget is spent or ctx ends. A pod whose
// settle the memory skipped is settled once more first, and kept when that
// fails (lastSettles).
func (r *Reconciler) collectAged(ctx context.Context, pods []*corev1.Pod, budget *gcBudget, last lastSettles) {
	if len(pods) == 0 {
		return
	}
	sort.SliceStable(pods, func(i, j int) bool {
		return pods[i].CreationTimestamp.Before(&pods[j].CreationTimestamp)
	})
	work := make(chan *corev1.Pod)
	var wg sync.WaitGroup
	for range min(max(r.gcWorkers, 1), len(pods)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for pod := range work {
				if ctx.Err() == nil && r.settleBeforeDelete(ctx, pod, last) {
					r.collect(ctx, pod)
				}
			}
		}()
	}
	defer func() {
		close(work)
		wg.Wait()
	}()
	for _, pod := range pods {
		if ctx.Err() != nil || !budget.take() {
			return
		}
		select {
		case work <- pod:
		case <-ctx.Done():
			return
		}
	}
}

// recordFinished reports the finished pods the sweep saw.
func (r *Reconciler) recordFinished(n int) {
	if r.finishedPods != nil {
		r.finishedPods.SetExecutorFinishedPods(n)
	}
}
