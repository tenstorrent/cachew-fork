package git

import (
	"context"
	"hash/fnv"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/alecthomas/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/logging"
)

// repackJobID and pruneJobID run on the repository's own queue so they never overlap each other or a snapshot.
//
// They are deliberately unordered: a repack after prune has nothing to undo, and a prune after a geometric
// repack still sees every unreachable object because the roll-up carries them forward.
const (
	repackJobID = "repack-periodic"
	pruneJobID  = "prune-periodic"
	// startupMaintenanceJobID is one-shot, so it is absent from maintenanceJobIDs.
	//
	// It may still be queued when eviction runs, so cancelMaintenanceJobs cancels it via pendingStartupMaintenance.
	startupMaintenanceJobID = "startup-maintenance"
)

// Triggers recording which schedule drove an operation, on cachew_git_operations_total and the spans.
//
// "incremental" is recorded by the request path in git.go.
const (
	triggerBackground = "background"
	triggerStartup    = "startup"
	// triggerRequest marks work done inline for a client request, such as a commit-graph repair.
	triggerRequest = "request"
)

func (s *Strategy) scheduleRepackJobs(repo *gitclone.Repository) {
	if _, loaded := s.repackJobsScheduled.LoadOrStore(repo.UpstreamURL(), true); loaded {
		return
	}
	s.scheduler.SubmitPeriodicJob(repo.UpstreamURL(), repackJobID, s.config.RepackInterval, func(ctx context.Context) error {
		return s.repack(ctx, repo, triggerBackground)
	})
}

func (s *Strategy) repack(ctx context.Context, repo *gitclone.Repository, trigger string) (returnErr error) {
	upstream := repo.UpstreamURL()
	ctx, span := tracer.Start(ctx, "git.repack",
		trace.WithAttributes(
			attribute.String("cachew.operation", "repack"),
			attribute.String("cachew.upstream", upstream),
			attribute.String("cachew.trigger", trigger),
		),
	)
	defer func() {
		if returnErr != nil {
			span.RecordError(returnErr)
			span.SetStatus(codes.Error, returnErr.Error())
		}
		span.End()
	}()

	// Pack counts before and after show how much the geometric repack consolidated.
	//
	// A flat before/after ratio over time means fragmentation is outpacing the schedule.
	if before, err := countPackFiles(repo.Path()); err == nil {
		s.metrics.recordRepackPackCount(ctx, upstream, "before", before)
		span.SetAttributes(attribute.Int("cachew.pack_count_before", before))
	}

	start := time.Now()
	err := repo.Repack(ctx)
	status := statusSuccess
	if err != nil {
		status = statusError
	}
	s.metrics.recordOperation(ctx, "repack", status, trigger, time.Since(start))

	if after, countErr := countPackFiles(repo.Path()); countErr == nil {
		s.metrics.recordRepackPackCount(ctx, upstream, "after", after)
		span.SetAttributes(attribute.Int("cachew.pack_count_after", after))
	}

	return errors.Wrap(err, "repack")
}

// schedulePruneJobs is separate from repack because prune is far costlier and holds the fetch exclusion.
//
// The first run is staggered, or enabling pruning would rewrite every mirror's packs at once, each holding its
// fetch exclusion.
func (s *Strategy) schedulePruneJobs(repo *gitclone.Repository) { //nolint:privatedoc // explains the separate, staggered schedule
	upstream := repo.UpstreamURL()
	firstRun := firstPruneDelay(upstream, s.config.PruneInterval)
	s.scheduler.SubmitPeriodicJobAfter(upstream, pruneJobID, firstRun, s.config.PruneInterval, func(ctx context.Context) error {
		return s.prune(ctx, repo, triggerBackground)
	})
}

func (s *Strategy) prune(ctx context.Context, repo *gitclone.Repository, trigger string) (returnErr error) {
	upstream := repo.UpstreamURL()
	ctx, span := tracer.Start(ctx, "git.prune",
		trace.WithAttributes(
			attribute.String("cachew.operation", "prune"),
			attribute.String("cachew.upstream", upstream),
			attribute.String("cachew.trigger", trigger),
		),
	)
	defer func() {
		if returnErr != nil {
			span.RecordError(returnErr)
			span.SetStatus(codes.Error, returnErr.Error())
		}
		span.End()
	}()

	logger := logging.FromContext(ctx)
	logger.InfoContext(ctx, "Prune started", "upstream", upstream, "trigger", trigger)

	start := time.Now()
	reclaimed, err := repo.PruneUnreachable(ctx)
	status := statusSuccess
	if err != nil {
		status = statusError
	}
	s.metrics.recordOperation(ctx, "prune", status, trigger, time.Since(start))

	if err == nil {
		logger.InfoContext(ctx, "Prune completed", "upstream", upstream, "trigger", trigger, "reclaimed_bytes", reclaimed)
		s.metrics.recordPruneReclaimed(ctx, upstream, reclaimed)
		span.SetAttributes(attribute.Int64("cachew.prune_reclaimed_bytes", reclaimed))
	}

	return errors.Wrap(err, "prune")
}

// scheduleStartupMaintenance queues one prune then repack on a mirror discovered at startup.
//
// Queued, not inline, since warmExistingRepos gates /_readiness and the shared queue avoids overlapping periodics.
// The pending mark lets cancelMaintenanceJobs cancel a still-queued pass before eviction deletes the mirror.
func (s *Strategy) scheduleStartupMaintenance(repo *gitclone.Repository) {
	if !s.config.StartupMaintenance {
		return
	}
	prune, repack := s.config.PruneInterval > 0, s.config.RepackInterval > 0
	if !prune && !repack {
		return
	}
	upstream := repo.UpstreamURL()
	s.pendingStartupMaintenance.Store(upstream, struct{}{})
	s.scheduler.Submit(upstream, startupMaintenanceJobID, func(ctx context.Context) error {
		s.pendingStartupMaintenance.Delete(upstream)
		var pruneErr, repackErr error
		if prune {
			pruneErr = s.prune(ctx, repo, triggerStartup)
		}
		if repack {
			repackErr = s.repack(ctx, repo, triggerStartup)
		}
		return errors.WithStack(errors.Join(pruneErr, repackErr))
	})
}

// firstPruneDelay hashes the URL so a mirror keeps its slot across restarts instead of drifting to the front.
func firstPruneDelay(upstream string, interval time.Duration) time.Duration { //nolint:privatedoc // explains why the delay is hashed
	if interval <= 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(upstream))
	// #nosec G115 -- interval > 0 here, so uint64(interval) <= math.MaxInt64 and
	// the modulo result is always < interval, which can never overflow back to int64.
	return time.Duration(h.Sum64() % uint64(interval))
}

func countPackFiles(repoPath string) (int, error) {
	entries, err := os.ReadDir(filepath.Join(repoPath, "objects", "pack"))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, errors.Wrap(err, "read pack dir")
	}
	count := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".pack") {
			count++
		}
	}
	return count, nil
}
