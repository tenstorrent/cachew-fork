package git

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/alecthomas/errors"
	"golang.org/x/sync/semaphore"
)

// packThreadBudget caps pack.threads summed across all concurrent pack-objects processes.
//
// Each thread can hold pack.windowMemory, so this bounds memory: excess requests queue instead of
// pushing the pod past its memory limit.
type packThreadBudget struct {
	sem        *semaphore.Weighted
	size       int64
	maxPerPack int64
	inUse      atomic.Int64
	waiting    atomic.Int64
}

func newPackThreadBudget(size, maxPerPack int) *packThreadBudget {
	if size <= 0 {
		return nil
	}
	return &packThreadBudget{
		sem:        semaphore.NewWeighted(int64(size)),
		size:       int64(size),
		maxPerPack: int64(max(1, maxPerPack)),
	}
}

// acquire takes up to a pack's thread limit, waiting for at least one when none are free.
//
// Grants are reserved without blocking so concurrent callers cannot size against the same free
// count and leave threads idle while one of them queues.
func (b *packThreadBudget) acquire(ctx context.Context) (int64, func(), error) { //nolint:privatedoc // explains the non-blocking reservation
	limit := min(b.maxPerPack, b.size)
	k := b.tryAcquireUpTo(limit)
	if k == 0 {
		b.waiting.Add(1)
		err := b.sem.Acquire(ctx, 1)
		b.waiting.Add(-1)
		if err != nil {
			return 0, nil, errors.Wrap(err, "acquire pack threads")
		}
		k = 1 + b.tryAcquireUpTo(limit-1)
	}
	b.inUse.Add(k)
	return k, func() {
		b.inUse.Add(-k)
		b.sem.Release(k)
	}, nil
}

// TryAcquire refuses while requests are queued, so a later caller cannot overtake them.
func (b *packThreadBudget) tryAcquireUpTo(n int64) int64 { //nolint:privatedoc // documents the no-overtaking guarantee
	for k := n; k > 0; k-- {
		if b.sem.TryAcquire(k) {
			return k
		}
	}
	return 0
}

func (s *Strategy) acquirePackThreads(ctx context.Context) (int64, func(), error) {
	if s.packThreads == nil {
		return 0, func() {}, nil
	}
	start := time.Now()
	k, release, err := s.packThreads.acquire(ctx)
	s.metrics.recordPackThreadWait(ctx, err == nil, time.Since(start))
	return k, release, err
}
