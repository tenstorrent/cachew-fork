// Package git implements a protocol-aware Git caching proxy strategy.
package git

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alecthomas/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/mod/semver"

	"github.com/tenstorrent/internal-cachew/internal/cache"
	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/githubapp"
	"github.com/tenstorrent/internal-cachew/internal/gitobject"
	cachewhttputil "github.com/tenstorrent/internal-cachew/internal/httputil"
	"github.com/tenstorrent/internal-cachew/internal/jobscheduler"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/metadatadb"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
	"github.com/tenstorrent/internal-cachew/internal/snapshot"
	"github.com/tenstorrent/internal-cachew/internal/spool"
	"github.com/tenstorrent/internal-cachew/internal/strategy"
	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

//nolint:gochecknoglobals // OTel tracer instances are package-scoped by convention
var tracer = otel.Tracer("github.com/tenstorrent/internal-cachew/internal/strategy/git")

const minimumGitLFSVersion = "v3.8.1"

//nolint:gochecknoglobals // The executable and its version are process-wide.
var gitLFSVersionCheck = sync.OnceValue(checkGitLFSVersion)

// Register registers the git strategy.
func Register(r *strategy.Registry, scheduler jobscheduler.Provider, cloneManagerProvider gitclone.ManagerProvider, tokenManagerProvider githubapp.TokenManagerProvider, spools spool.Provider, authz *repoauthz.Authorizer) {
	strategy.Register(r, "git", "Caches Git repositories, including tarball snapshots.", func(ctx context.Context, config Config, cache cache.Cache, mux strategy.Mux) (*Strategy, error) {
		registry, err := spools()
		if err != nil {
			return nil, errors.Wrap(err, "create spool registry")
		}
		return New(ctx, config, scheduler, cache, mux, cloneManagerProvider, tokenManagerProvider, registry, authz)
	})
}

// Config configures snapshot, repack, compression, and request size behaviour of the git strategy.
type Config struct {
	SnapshotInterval       time.Duration `hcl:"snapshot-interval,optional" help:"How often to generate tar.zstd workstation snapshots. 0 disables snapshots." default:"0"`
	SnapshotMaxAge         time.Duration `hcl:"snapshot-max-age,optional" help:"How long an unchanged snapshot (same HEAD commit) may be served before regeneration. Requires shared metadata; keep well below the cache max-ttl. 0 regenerates every interval." default:"24h"`
	MirrorSnapshotInterval time.Duration `hcl:"mirror-snapshot-interval,optional" help:"How often to generate mirror snapshots for pod bootstrap. 0 uses snapshot-interval. Defaults to 2h." default:"2h"`
	RepackInterval         time.Duration `hcl:"repack-interval,optional" help:"How often to run full repack. 0 disables." default:"0"`
	PruneInterval          time.Duration `hcl:"prune-interval,optional" help:"How often to reclaim objects no ref points at any more, which git fetch --prune orphans but never deletes. Unlike repack-interval's geometric roll-up this rewrites every pack, so it is far more expensive and belongs on a much longer interval. Runs while holding the fetch exclusion, so a mirror is not fetched or snapshotted during it. 0 disables pruning, and mirrors then grow monotonically with upstream ref churn." default:"0"`
	StartupMaintenance     bool          `hcl:"startup-maintenance,optional" help:"Run one prune and repack over every mirror discovered at startup, immediately after its startup fetch, instead of waiting out prune-interval's per-mirror stagger. Each enabled operation still obeys its own interval switch, so this only moves the first run earlier and never enables an operation that is otherwise off. Intended for observing a change to the prune or repack path on a real mirror set: the periodic stagger exists to keep a restart from queueing a full-pack rewrite for every mirror at once, and this deliberately gives that up, so a large mirror set pays every mirror's rewrite in one window. Readiness is unaffected because the pass is queued rather than run inline, but it competes with client traffic for the same scheduler pool and holds each mirror's fetch exclusion while pruning it." default:"false"`
	ZstdThreads            int           `hcl:"zstd-threads,optional" help:"Threads for zstd compression/decompression. 0 = all CPU cores; useful for short-lived CLI invocations but risky on a long-running server where multiple snapshot/restore operations can run concurrently." default:"4"`
	BundleCacheTTL         time.Duration `hcl:"bundle-cache-ttl,optional" help:"TTL of cached server-side git bundles." default:"2h"`
	MaxRequestBodyMB       int           `hcl:"max-request-body-mb,optional" help:"Maximum size in megabytes of git request bodies that are buffered in memory (upload-pack negotiation and ensure-refs). Pushes and other requests streamed to upstream are not limited. 0 disables the limit." default:"100"`

	SnapshotFilters map[string]string `hcl:"snapshot-filters,optional" help:"Per-repository git partial-clone filter applied to workstation snapshots, keyed by host/org/repo (e.g. {\"github.com/org/repo\": \"blob:none\"}). Filtered snapshots contain full history metadata but only the blobs needed for the HEAD checkout; clients lazily fetch historical blobs through cachew on demand."`

	IncrementalPullthrough  bool          `hcl:"incremental-pullthrough,optional" help:"Serve partially-cached upload-pack requests by fetching only missing objects into the local mirror instead of proxying the full response from upstream. When enabled, upload-pack bodies are capped at 8 MiB (2× the parse limit); larger bodies receive 413." default:"true"`
	IncrementalFetchTimeout time.Duration `hcl:"incremental-fetch-timeout,optional" help:"Upper bound on the synchronous request-path fetch performed by incremental pull-through. The coalescing and verified attempts share this budget, and the coalescing attempt is capped at half so a verified retry still has room. On timeout the request falls back to upstream. Each underlying git fetch also honors fetch-timeout, and the preceding ref-staleness check is bounded separately by ls-remote-timeout." default:"2m"`

	StorageScanInterval time.Duration `hcl:"storage-scan-interval,optional" help:"How often to measure on-disk storage usage for the cachew_storage_* metrics. Each scan walks every mirror directory, so raise it if the mirror set is large. 0 or negative disables storage measurement." default:"15m"`

	StorageLimitMB    int `hcl:"storage-limit-mb,optional" help:"Total on-disk budget in megabytes shared by the git mirrors and the object cache on the same volume. Mirrors take priority: the object cache gets what the mirrors are not using, down to storage-min-cache-mb, and its LRU eviction reclaims the difference. Mirrors are reclaimed, least recently served first, only when they alone do not fit. Enforced on the storage-scan-interval, so storage measurement must be enabled. 0 disables the shared budget and leaves each component its own limit." default:"0"`
	StorageMinCacheMB int `hcl:"storage-min-cache-mb,optional" help:"Floor in megabytes on the object cache's share of storage-limit-mb, so growing mirrors cannot squeeze the cache to nothing and make every request a cold miss. Ignored when storage-limit-mb is 0." default:"5120"`

	PackThreadBudget int `hcl:"pack-thread-budget,optional" help:"Total pack.threads shared by every upload-pack served from local mirrors at once. Each serve gets up to the clone manager's pack-threads, fewer when the budget is partly used, and waits when it is exhausted. Memory is then bounded by roughly budget x pack.windowMemory plus pack.deltaCacheSize per running pack-objects. 0 disables the budget, so each serve uses pack-threads and concurrency is unbounded." default:"0"`

	DisableUpstreamAuthz bool `hcl:"disable-upstream-authz,optional" help:"Disable all upstream authorization probing: per-request client authorization and the skip of proactive background refresh for auth-required repos. Unsafe: any client that can reach cachew can then read any mirrored private repo." default:"false"`
}

// clonedDefaultTransport returns a private copy of a plain http.DefaultTransport.
//
// A wrapped default, such as cachewd's 429 backoff, is shared as is so git observes the same upstream cooldowns.
func clonedDefaultTransport() http.RoundTripper {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		return t.Clone()
	}
	return http.DefaultTransport
}

// Option customises a Strategy during New, before it issues any upstream
// request.
type Option func(*Strategy)

// WithHTTPTransport sets the transport backing the strategy's own HTTP client.
// Unlike SetHTTPTransport it takes effect before New starts the background
// warm-up, so a test can observe the warm-up's upstream requests.
func WithHTTPTransport(t http.RoundTripper) Option {
	return func(s *Strategy) { s.transport.set(t) }
}

// swappableTransport delegates to a RoundTripper that can be replaced while
// requests are in flight. The strategy's HTTP client and reverse proxy both
// hold one, so SetHTTPTransport can redirect upstream traffic without racing
// the warm-up goroutine New starts.
type swappableTransport struct {
	delegate atomic.Pointer[http.RoundTripper]
}

func newSwappableTransport(rt http.RoundTripper) *swappableTransport {
	s := &swappableTransport{}
	s.set(rt)
	return s
}

func (s *swappableTransport) set(rt http.RoundTripper) { s.delegate.Store(&rt) }

func (s *swappableTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := (*s.delegate.Load()).RoundTrip(req)
	return resp, errors.Wrap(err, "github app token")
}

// Strategy serves Git smart HTTP and snapshot requests under /git/ from local mirrors of upstream repositories.
type Strategy struct {
	config                    Config
	cache                     cache.Cache
	cloneManager              *gitclone.Manager
	transport                 *swappableTransport
	proxy                     *httputil.ReverseProxy
	ctx                       context.Context
	scheduler                 jobscheduler.Scheduler
	spoolsMu                  sync.Mutex
	spoolRegistry             *spool.Registry
	spools                    map[string]*spool.Group                                                         // upload-pack responses per upstream URL, kept until its clone ends
	serviceToken              func(ctx context.Context, org string) (token, installationID string, err error) // nil when no GitHub App is configured
	snapshotMu                sync.Map                                                                        // keyed by upstream URL, values are *sync.Mutex
	snapshotSpools            *spool.Group                                                                    // keyed by upstream URL
	coldSnapshotMu            sync.Map                                                                        // keyed by upstream URL, values are *coldSnapshotEntry
	deferredRestoreOnce       sync.Map                                                                        // keyed by upstream URL, ensures at most one deferred restore per repo
	forcedFetches             sync.Map                                                                        // keyed by upstream URL, ensures at most one cooldown-bypassing fetch is queued per repo
	pendingFetches            sync.Map                                                                        // keyed by upstream URL, ensures at most one ordinary background fetch is queued per repo
	pendingStartupMaintenance sync.Map                                                                        // keyed by upstream URL, present while a startup-maintenance pass is queued but not yet started
	commitGraphRepairs        sync.Map                                                                        // keyed by upstream URL, ensures at most one inline commit-graph repair runs per repo
	bundleBuilds              sync.Map
	snapshotJobsScheduled     sync.Map
	repackJobsScheduled       sync.Map
	mirrorPreparations        sync.Map
	coldPreparationDelay      func() time.Duration
	metrics                   *gitMetrics
	storage                   *storageMetrics
	// Set by SetMetadataStore after New returns, while goroutines may already read them.
	repoCounts    atomic.Pointer[RepoCounts]
	snapshotCoord atomic.Pointer[SnapshotCoordinator]
	metadataWired chan struct{} // closed by SetMetadataStore; gates warm-up
	wiredOnce     sync.Once
	ready         atomic.Bool
	warmed        chan struct{} // closed once warm-up has discovered the existing mirrors
	authz         *repoauthz.Authorizer
	packThreads   *packThreadBudget // nil when pack-thread-budget is disabled
}

// validateAndDefaultConfig applies defaults and validates prerequisites (git,
// and tar/pzstd when snapshots are enabled) that don't depend on any of New's
// other dependencies.
func validateAndDefaultConfig(config Config) (Config, error) {
	if _, err := exec.LookPath("git"); err != nil {
		return config, errors.New("git is required but not found in PATH")
	}
	if config.BundleCacheTTL == 0 {
		config.BundleCacheTTL = 2 * time.Hour
	}
	if config.IncrementalFetchTimeout == 0 {
		config.IncrementalFetchTimeout = 2 * time.Minute
	}
	if config.IncrementalFetchTimeout < 0 {
		return config, errors.Errorf("incremental-fetch-timeout must be positive, got %v", config.IncrementalFetchTimeout)
	}
	// A negative budget or floor disables both components instead of limiting
	// either: a negative floor lifts the mirror ceiling above the whole budget,
	// and the cache is then given an allowance SetSizeLimit refuses. A budget
	// that is never measured is equally unenforced, because enforcement only
	// runs on the storage scan.
	if config.StorageLimitMB < 0 {
		return config, errors.Errorf("storage-limit-mb must not be negative, got %d", config.StorageLimitMB)
	}
	if config.PackThreadBudget < 0 {
		return config, errors.Errorf("pack-thread-budget must not be negative, got %d", config.PackThreadBudget)
	}
	if config.StorageMinCacheMB < 0 {
		return config, errors.Errorf("storage-min-cache-mb must not be negative, got %d", config.StorageMinCacheMB)
	}
	if config.StorageLimitMB > 0 && config.StorageScanInterval <= 0 {
		return config, errors.Errorf("storage-limit-mb requires storage measurement, but storage-scan-interval is %v",
			config.StorageScanInterval)
	}
	if config.SnapshotInterval > 0 {
		for _, bin := range []string{"tar", "pzstd"} {
			if _, err := exec.LookPath(bin); err != nil {
				return config, errors.Errorf("%s is required for snapshots (snapshot-interval > 0) but not found in PATH", bin)
			}
		}
	}
	return config, nil
}

// New creates the git strategy and registers its /git/ routes, failing if required binaries are missing.
func New(
	ctx context.Context,
	config Config,
	schedulerProvider jobscheduler.Provider,
	cache cache.Cache,
	mux strategy.Mux,
	cloneManagerProvider gitclone.ManagerProvider,
	tokenManagerProvider githubapp.TokenManagerProvider,
	spools *spool.Registry,
	authz *repoauthz.Authorizer,
	opts ...Option,
) (*Strategy, error) {
	config, err := validateAndDefaultConfig(config)
	if err != nil {
		return nil, err
	}

	logger := logging.FromContext(ctx)

	if err := gitLFSVersionCheck(); err != nil {
		return nil, err
	}

	// Get GitHub App token manager if configured
	tokenManager, err := tokenManagerProvider()
	if err != nil {
		return nil, errors.Wrap(err, "create token manager")
	}
	if tokenManager != nil {
		logger.InfoContext(ctx, "Using GitHub App authentication for git strategy")
	} else {
		logger.WarnContext(ctx, "GitHub App not configured, using system git credentials")
	}

	cloneManager, err := cloneManagerProvider()
	if err != nil {
		return nil, errors.Wrap(err, "failed to create clone manager")
	}
	for _, dir := range []string{".spools", ".snapshots", ".snapshot-spools"} {
		if err := os.RemoveAll(filepath.Join(cloneManager.Config().MirrorRoot, dir)); err != nil {
			return nil, errors.Wrapf(err, "clean up stale %s", dir)
		}
	}

	scheduler, err := schedulerProvider()
	if err != nil {
		return nil, errors.Wrap(err, "failed to create scheduler")
	}

	m := newGitMetrics(ctx, config, logger)

	// The strategy owns its transport rather than sharing http.DefaultClient's,
	// so swapping it cannot leak onto every other user of the process-wide
	// default. When the strategy also owns its Authorizer, the probes go through
	// the same transport, so redirecting it redirects them too. cachewd instead
	// passes one Authorizer to every strategy that authorizes repository reads,
	// so a repository reached through the git routes, the object API and the
	// module proxy is probed for visibility once, not once per entry point.
	transport := newSwappableTransport(clonedDefaultTransport())
	if authz == nil {
		authz = repoauthz.NewAuthorizer(&http.Client{Transport: transfer.NewTransport(transport, "git")}, 0)
	}

	s := &Strategy{
		config:         config,
		cache:          cache,
		cloneManager:   cloneManager,
		transport:      transport,
		authz:          authz,
		ctx:            ctx,
		scheduler:      scheduler.WithQueuePrefix("git"),
		spoolRegistry:  spools,
		spools:         make(map[string]*spool.Group),
		snapshotSpools: spools.NewGroup(spool.ReleaseCompleted),
		metrics:        m,
		storage:        newStorageMetrics(),
		packThreads:    registerPackThreadBudget(newPackThreadBudget(config.PackThreadBudget, cloneManager.Config().PackThreads)),
		metadataWired:  make(chan struct{}),
		warmed:         make(chan struct{}),
		coldPreparationDelay: func() time.Duration {
			return rand.N(coldPreparationSpread) //nolint:gosec // The delay does not protect sensitive data.
		},
	}
	if tokenManager != nil {
		s.serviceToken = func(ctx context.Context, org string) (string, string, error) {
			token, installation, err := tokenManager.GetTokenForOrgWithInstallation(ctx, org)
			return token, installation.ID, errors.Wrap(err, "github app token")
		}
	}
	for _, opt := range opts {
		opt(s)
	}
	// Started here, not after warm-up: warm-up (mirror discovery, one
	// `git config` per mirror) can take a while on a large mirror set, and
	// cachew_storage_* should not be absent from Prometheus for that whole
	// window. Its first scan undercounts, because warm-up has not yet
	// populated cloneManager, so the sampler scans again as soon as warm-up
	// closes s.warmed rather than reporting no mirrors until its next tick.
	s.scheduleStorageSampler()
	// Warm up in the background so the HTTP listener and /_liveness come up immediately.
	//
	// /_readiness gates on Ready(), so the load balancer holds traffic until warming completes.
	go func() {
		warmCtx := context.WithoutCancel(ctx)
		// Only snapshot jobs need coordination, so with snapshots disabled, warm immediately.
		if s.config.SnapshotInterval > 0 {
			// Wait for SetMetadataStore so snapshot jobs never run before cross-replica coordination exists.
			//
			// config.Load wires every MetadataConsumer immediately after construction.
			select {
			case <-s.metadataWired:
			case <-ctx.Done():
				return
			}
			// Sync coordination state first so early claim decisions don't see an empty local view.
			//
			// Bounded and fail-open (coordination is advisory) so a slow metadata backend can't wedge readiness.
			primeCtx, cancel := context.WithTimeout(warmCtx, time.Minute)
			if err := s.snapshotCoord.Load().Prime(primeCtx); err != nil {
				logger.WarnContext(warmCtx, "Failed to prime snapshot coordination state", "error", err)
			}
			cancel()
		}
		if err := s.warmExistingRepos(warmCtx); err != nil {
			logger.WarnContext(warmCtx, "Failed to warm existing repos", "error", err)
		}
		// After warm-up so the evictor sees every discovered mirror rather
		// than an empty map.
		s.scheduleIdleMirrorEvictor()
		s.ready.Store(true)
		close(s.warmed)
		logger.InfoContext(warmCtx, "Git strategy ready")
	}()

	s.proxy = s.newUpstreamProxy(transport)

	mux.Handle("GET /git/{host}/{path...}", http.HandlerFunc(s.handleRequest))
	mux.Handle("POST /git/{host}/{path...}", http.HandlerFunc(s.handleRequest))

	logger.InfoContext(ctx, "Git strategy initialized", "snapshot_interval", config.SnapshotInterval,
		"incremental_pullthrough", config.IncrementalPullthrough,
		"incremental_fetch_timeout", config.IncrementalFetchTimeout, "pack_thread_budget", config.PackThreadBudget)

	return s, nil
}

func gitLFSVersionSupported(output []byte) bool {
	_, versionText, ok := strings.Cut(string(output), "git-lfs/")
	if !ok {
		return false
	}
	fields := strings.Fields(versionText)
	if len(fields) == 0 {
		return false
	}
	version := "v" + fields[0]
	return semver.IsValid(version) && semver.Compare(version, minimumGitLFSVersion) >= 0
}

func checkGitLFSVersion() error {
	if _, err := exec.LookPath("git-lfs"); err != nil {
		return errors.New("git-lfs is required but not found in PATH")
	}
	gitLFSVersion, err := exec.CommandContext(context.Background(), "git-lfs", "version").CombinedOutput()
	if err != nil {
		return errors.Wrapf(err, "run git-lfs version: %s", string(gitLFSVersion))
	}
	if !gitLFSVersionSupported(gitLFSVersion) {
		return errors.Errorf("git-lfs %s or newer is required", strings.TrimPrefix(minimumGitLFSVersion, "v"))
	}
	return nil
}

var _ strategy.Strategy = (*Strategy)(nil)
var _ strategy.Readier = (*Strategy)(nil)
var _ strategy.MetadataConsumer = (*Strategy)(nil)

// Ready reports whether startup warm-up has completed.
func (s *Strategy) Ready() bool {
	return s.ready.Load()
}

// SetMetadataStore enables the per-repo clone histogram, its daily reaper, and cross-replica snapshot coordination.
//
// config.Load calls it after building the metadata backend. It also releases the warm-up goroutine, which waits so
// warmed repos are scheduled with coordination in place.
func (s *Strategy) SetMetadataStore(store *metadatadb.Store) {
	defer s.wiredOnce.Do(func() { close(s.metadataWired) })
	if store == nil {
		return
	}
	s.snapshotCoord.Store(NewSnapshotCoordinator(store.Namespace("git")))
	repoCounts := NewRepoCounts(store.Namespace("git"))
	s.repoCounts.Store(repoCounts)
	logging.FromContext(s.ctx).InfoContext(s.ctx, "Per-repo clone histogram enabled",
		"retention_days", repoCounts.retentionDays)
	s.scheduler.SubmitPeriodicJob("repo-counts-reaper", "reap-repo-counts", defaultRepoCountsReapInterval, func(ctx context.Context) error {
		deleted, err := repoCounts.Reap()
		if err != nil {
			return err
		}
		if deleted > 0 {
			logging.FromContext(ctx).InfoContext(ctx, "Reaped stale repo clone counts", "deleted", deleted)
		}
		return nil
	})
}

func (s *Strategy) warmExistingRepos(ctx context.Context) error {
	logger := logging.FromContext(ctx)
	existing, err := s.cloneManager.DiscoverExisting(ctx)
	if err != nil {
		return errors.Wrap(err, "discover existing clones")
	}
	// Warm-up failures are soft and scoped to one mirror: maintenance is local work
	// that a mirror we could not fetch still needs, and a mirror we cannot reach
	// says nothing about the mirrors after it.
	for _, repo := range existing {
		if err := s.startupFetch(ctx, repo); err != nil {
			logger.ErrorContext(ctx, "Startup fetch failed for existing repo", "upstream", repo.UpstreamURL(),
				"error", err)
		}
		s.scheduleMaintenanceJobs(repo)
		s.scheduleStartupMaintenance(repo)
	}
	return nil
}

func (s *Strategy) startupFetch(ctx context.Context, repo *gitclone.Repository) error {
	logger := logging.FromContext(ctx)
	if !s.backgroundFetchAllowed(ctx, repo) {
		logger.InfoContext(ctx, "Skipping startup fetch for existing repo", "upstream", repo.UpstreamURL())
		return nil
	}

	logger.InfoContext(ctx, "Running startup fetch for existing repo", "upstream", repo.UpstreamURL())

	preRefs, err := repo.GetLocalRefs(ctx)
	if err != nil {
		return errors.Wrapf(err, "get pre-fetch refs for %s", repo.UpstreamURL())
	}

	start := time.Now()
	if err := repo.FetchLenient(ctx, s.cloneManager.Config().CloneTimeout); err != nil {
		return errors.Wrapf(err, "fetch %s after %s", repo.UpstreamURL(), time.Since(start))
	}
	logger.InfoContext(ctx, "Startup fetch completed for existing repo", "upstream", repo.UpstreamURL(),
		"duration", time.Since(start))

	postRefs, err := repo.GetLocalRefs(ctx)
	if err != nil {
		return errors.Wrapf(err, "get post-fetch refs for %s", repo.UpstreamURL())
	}
	maps.DeleteFunc(postRefs, func(k, v string) bool { return preRefs[k] == v })
	logger.InfoContext(ctx, "Post-fetch changed refs for existing repo", "upstream", repo.UpstreamURL(), "refs", postRefs)

	return nil
}

func (s *Strategy) scheduleMaintenanceJobs(repo *gitclone.Repository) {
	if s.config.SnapshotInterval > 0 {
		s.scheduleSnapshotJobs(repo)
	}
	if s.config.RepackInterval > 0 {
		s.scheduleRepackJobs(repo)
	}
	if s.config.PruneInterval > 0 {
		s.schedulePruneJobs(repo)
	}
}

// maintenanceJobIDs are the periodic jobs scheduleMaintenanceJobs registers per
// repository, and so the set that must be cancelled before its mirror is
// deleted.
//
//nolint:gochecknoglobals // fixed job identifiers, not configuration
var maintenanceJobIDs = []string{
	snapshotJobBase + "-periodic",
	snapshotJobLFS + "-periodic",
	snapshotJobMirror + "-periodic",
	repackJobID,
	pruneJobID,
}

// cancelMaintenanceJobs stops repo's periodic maintenance chains and, if a
// startup-maintenance pass is still queued for it and has not started, cancels
// that too and reports it. Without this a pass queued but not yet running
// survives eviction's own cancellation (it is not one of maintenanceJobIDs, and
// QueueActive only reports work that is executing, not merely queued), so a
// constrained worker pool can leave it pending on a queue eviction judges idle
// and let it later run against the mirror's now-deleted path. A pass already
// running is left alone: eviction checks QueueActive right after this call and
// backs off while it is still in flight.
//
// Callers that back off from evicting the repo after calling this must
// reschedule the startup pass (via scheduleStartupMaintenance) when this
// returns true, or the cancelled pass is lost rather than merely deferred.
func (s *Strategy) cancelMaintenanceJobs(repo *gitclone.Repository) bool {
	upstream := repo.UpstreamURL()
	s.snapshotJobsScheduled.Delete(upstream)
	s.repackJobsScheduled.Delete(upstream)
	for _, id := range maintenanceJobIDs {
		s.scheduler.CancelPeriodicJob(upstream, id)
	}
	if _, pending := s.pendingStartupMaintenance.LoadAndDelete(upstream); pending {
		s.scheduler.CancelPeriodicJob(upstream, startupMaintenanceJobID)
		return true
	}
	return false
}

// scheduleIdleMirrorEvictor registers the single process-wide job that deletes
// mirrors nothing has requested for mirror-ttl. It is one job rather than one
// per repository so that evicting a repository cannot leave its own evictor
// chain behind.
func (s *Strategy) scheduleIdleMirrorEvictor() {
	cfg := s.cloneManager.Config()
	if cfg.MirrorTTL <= 0 {
		return
	}
	logging.FromContext(s.ctx).InfoContext(s.ctx, "Idle mirror eviction enabled",
		"mirror_ttl", cfg.MirrorTTL, "scan_interval", cfg.MirrorEvictScan)
	s.scheduler.SubmitPeriodicJob("mirror-evictor", "evict-idle-mirrors", cfg.MirrorEvictScan, func(ctx context.Context) error {
		return s.evictIdleMirrors(ctx, cfg.MirrorTTL)
	})
}

func (s *Strategy) evictIdleMirrors(ctx context.Context, ttl time.Duration) error {
	logger := logging.FromContext(ctx)
	for _, repo := range s.cloneManager.IdleMirrors(ttl) {
		upstream := repo.UpstreamURL()
		if _, preparing := s.mirrorPreparations.Load(upstream); preparing {
			continue
		}
		// Stop the maintenance chains before deleting, so nothing re-arms
		// against a missing directory. If eviction then declines, the next
		// request for this repository reschedules them.
		startupPending := s.cancelMaintenanceJobs(repo)
		if s.scheduler.QueueActive(upstream) {
			logger.InfoContext(ctx, "Skipping eviction, repository busy", "upstream", upstream)
			s.scheduleMaintenanceJobs(repo)
			if startupPending {
				s.scheduleStartupMaintenance(repo)
			}
			continue
		}
		// Measured before eviction, because afterwards the directory is gone. A
		// failure here only costs the byte count on the metric.
		size, sizeErr := dirSizeBytes(repo.Path())
		if sizeErr != nil {
			size = 0
		}
		evicted, err := s.cloneManager.Evict(ctx, repo, ttl)
		if err != nil {
			logger.ErrorContext(ctx, "Failed to evict idle mirror", "upstream", upstream, "error", err)
			continue
		}
		if !evicted {
			s.scheduleMaintenanceJobs(repo)
			if startupPending {
				s.scheduleStartupMaintenance(repo)
			}
			continue
		}
		s.storage.recordMirrorEviction(ctx, mirrorEvictReasonIdle, size)
		logger.InfoContext(ctx, "Evicted idle mirror", "upstream", upstream,
			"idle_for", time.Since(repo.LastServed()).Round(time.Minute))
	}
	return nil
}

// SetHTTPTransport overrides the HTTP transport used for the strategy's own
// upstream requests — the reverse proxy and, when the strategy owns its
// Authorizer, the visibility probes. It touches only this Strategy's client, so
// it cannot disturb other strategies or http.DefaultClient. Intended for
// testing; safe to call while the strategy is serving.
func (s *Strategy) SetHTTPTransport(t http.RoundTripper) {
	s.transport.set(t)
}

func (s *Strategy) String() string { return "git" }

func (s *Strategy) handleRequest(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromContext(ctx)

	host := r.PathValue("host")
	pathValue := r.PathValue("path")

	logger.DebugContext(ctx, "Git request", "method", r.Method, "host", host, "path", pathValue)

	// Both of the checks below run before any dispatch, so no serve path can be
	// added later that silently bypasses either one.
	if err := validateRepoTarget(host, pathValue); err != nil {
		logger.WarnContext(ctx, "Rejecting git request target", "error", err, "host", host, "path", pathValue)
		http.Error(w, "invalid repository path", http.StatusBadRequest)
		return
	}

	if !s.authorizeServe(w, r, host, pathValue) {
		return
	}

	if strings.HasSuffix(pathValue, EnsureRefsPath) {
		s.handleEnsureRefs(w, r, host, pathValue)
		return
	}

	if strings.HasSuffix(pathValue, "/snapshot.tar.zst") {
		s.metrics.recordRequest(ctx, "snapshot")
		s.handleSnapshotRequest(w, r, host, pathValue)
		return
	}

	if strings.HasSuffix(pathValue, "/snapshot.bundle") {
		s.metrics.recordRequest(ctx, "bundle")
		s.handleBundleRequest(w, r, host, pathValue)
		return
	}

	if strings.HasSuffix(pathValue, "/lfs-snapshot.tar.zst") {
		s.metrics.recordRequest(ctx, "lfs-snapshot")
		s.handleLFSSnapshotRequest(w, r, host, pathValue)
		return
	}

	service := r.URL.Query().Get("service")
	isReceivePack := service == "git-receive-pack" || strings.HasSuffix(pathValue, "/git-receive-pack")

	if isReceivePack {
		s.metrics.recordRequest(ctx, "receive-pack")
		logger.DebugContext(ctx, "Forwarding write operation to upstream")
		s.forwardToUpstream(w, r, host, pathValue)
		return
	}

	// Only info/refs and git-upload-pack are handled locally.
	//
	// Everything else, such as LFS API requests, goes upstream so it isn't mistaken for a clone or fetch.
	if isGitRequest(pathValue) {
		s.metrics.recordRequest(ctx, gitRequestType(pathValue))
		s.handleGitRequest(w, r, host, pathValue)
		return
	}

	s.metrics.recordRequest(ctx, "forward")
	logger.DebugContext(ctx, "Forwarding non-git request to upstream", "uri", pathValue)
	s.forwardToUpstream(w, r, host, pathValue)
}

func (s *Strategy) handleGitRequest(w http.ResponseWriter, r *http.Request, host, pathValue string) {
	ctx := r.Context()
	logger := logging.FromContext(ctx)

	if !s.limitRequestBody(w, r) {
		return
	}

	repoPath := ExtractRepoPath(pathValue)
	upstreamURL := "https://" + host + "/" + repoPath

	repo, err := s.cloneManager.GetOrCreate(ctx, upstreamURL)
	if err != nil {
		logger.ErrorContext(ctx, "Failed to get or create clone", "error", err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	// Only incremental pull-through buffers and parses upload-pack bodies, so the
	// body cap belongs behind the same kill switch: with incremental disabled the
	// body streams straight through and a legitimately large one must not start
	// failing with 413.
	if s.config.IncrementalPullthrough && isUploadPackPost(r, pathValue) &&
		r.Body != nil && r.Body != http.NoBody {
		r.Body = http.MaxBytesReader(w, r.Body, 2*uploadPackParseLimit)
	}

	// Increment after GetOrCreate so unvalidated URLs can't bloat the keyspace.
	if isClone, cerr := RequestIsClone(pathValue, r); cerr != nil {
		logger.WarnContext(ctx, "Failed to inspect upload-pack body for clone counting", "error", cerr)
	} else if isClone {
		if err := s.repoCounts.Load().IncrementClone(upstreamURL); err != nil {
			logger.WarnContext(ctx, "Failed to increment repo clone count", "error", err)
		}
	}

	// Hold an admission reservation for the whole request. The upload-pack path
	// below takes no lock, so this is what stops the idle evictor deleting the
	// mirror out from under a clone that is already streaming.
	if !repo.BeginServe() {
		// The mirror is being evicted. Forwarding upstream is always correct,
		// and the next request re-clones.
		s.forwardToUpstream(w, r, host, pathValue)
		return
	}
	defer repo.EndServe()
	if err := s.cloneManager.MarkServed(repo); err != nil {
		logger.WarnContext(ctx, "Failed to record last served time", "upstream", upstreamURL, "error", err)
	}

	state := repo.State()
	isInfoRefs := strings.HasSuffix(pathValue, "/info/refs")

	switch state {
	case gitclone.StateReady:
		if err := s.serveReadyRepo(w, r, repo, host, pathValue, isInfoRefs); requestTooLarge(err) {
			writeRequestTooLarge(w, r)
		} else if err != nil {
			logger.ErrorContext(ctx, "Failed to serve from local mirror", "error", err)
			http.Error(w, "Internal server error", http.StatusInternalServerError)
		}

	case gitclone.StateCloning, gitclone.StateEmpty:
		if state == gitclone.StateEmpty && s.cloneBackingOff(repo) {
			// Nothing will clean up spools without a clone, so forward unspooled.
			logger.DebugContext(ctx, "Clone backing off after auth failures, forwarding to upstream")
			s.forwardToUpstream(w, r, host, pathValue)
			return
		}
		if state == gitclone.StateEmpty {
			logger.DebugContext(ctx, "Starting background clone, forwarding to upstream")
			s.scheduler.Submit(repo.UpstreamURL(), "clone", func(ctx context.Context) error {
				return s.startClone(ctx, repo)
			})
		}
		if err := s.serveWithSpool(w, r, host, pathValue, upstreamURL); requestTooLarge(err) {
			writeRequestTooLarge(w, r)
		} else if err != nil {
			logger.WarnContext(ctx, "Spooled upload-pack response truncated", "error", err)
			// Headers are already sent, so abort the connection.
			//
			// A cleanly ended chunked body would make git mistake a truncated pack for a whole one.
			if ctx.Err() == nil {
				panic(http.ErrAbortHandler)
			}
		}
	}
}

// handleRefDiscovery forwards a request that resolves refs by name to upstream
// when the refs it asks about are behind, and reports whether it did. Requests
// that name no refs are left to the mirror: a protocol v2 info/refs only
// advertises capabilities, and a fetch by object ID is checked against the
// mirror's objects by the incremental path instead.
func (s *Strategy) handleRefDiscovery(w http.ResponseWriter, r *http.Request, repo *gitclone.Repository, host, pathValue string, isInfoRefs bool) (bool, error) {
	ctx := r.Context()
	logger := logging.FromContext(ctx)
	kind, prefixes, err := classifyRefDiscovery(r, pathValue, isInfoRefs)
	if err != nil {
		return false, errors.Wrap(err, "inspect ref discovery request")
	}
	switch kind {
	case refDiscoveryNone:
		return false, nil
	case refDiscoveryCapabilities:
		s.refreshInBackground(ctx, repo)
		return false, nil
	case refDiscoveryRefs:
	}

	stale, err := s.checkRefsStale(ctx, repo, prefixes)
	if err != nil {
		logger.DebugContext(ctx, "Ref staleness check failed, serving mirror",
			"upstream", repo.UpstreamURL(), "error", err)
		return false, nil
	}
	if !stale {
		return false, nil
	}
	logger.InfoContext(ctx, "Refs stale, forwarding to upstream and fetching in background", "upstream", repo.UpstreamURL(),
		"ref_prefixes", prefixes)
	s.submitFetch(repo)
	s.forwardToUpstream(w, r, host, pathValue)
	return true, nil
}

// refreshInBackground schedules a fetch if the mirror's branches are behind
// upstream, without holding up the request. Requests that never resolve a ref
// by name still signal that a repository is in use, and keeping its mirror
// current is what lets later fetches by object ID be served locally.
func (s *Strategy) refreshInBackground(ctx context.Context, repo *gitclone.Repository) {
	ctx = context.WithoutCancel(ctx)
	go func() {
		stale, err := s.checkRefsStale(ctx, repo, nil)
		if err != nil {
			logging.FromContext(ctx).DebugContext(ctx, "Background ref staleness check failed", "upstream", repo.UpstreamURL(),
				"error", err)
			return
		}
		if stale {
			s.submitFetch(repo)
		}
	}()
}

func (s *Strategy) serveReadyRepo(w http.ResponseWriter, r *http.Request, repo *gitclone.Repository, host, pathValue string, isInfoRefs bool) error {
	ctx := r.Context()
	// Started at handler entry so the incremental duration metric covers the whole
	// latency this handler adds on the request path.
	incrementalStart := time.Now()

	if handled, err := s.handleRefDiscovery(w, r, repo, host, pathValue, isInfoRefs); handled || err != nil {
		return err
	}

	bodyBytes, err := bufferRequestBody(r)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			cachewhttputil.ErrorResponse(w, r, http.StatusRequestEntityTooLarge, "request body too large")
			return nil
		}
		return err
	}

	// incrementalParse has no side effects, so wants are computed even when the
	// feature is off. That lets the eligibility metric below cover
	// config-disabled traffic.
	wants, wantRefs := incrementalParse(r, pathValue, bodyBytes)
	// Use host/repoPath (matching sibling git metrics) rather than the full
	// upstream URL so the repository attribute joins across metrics.
	incrementalRepo := host + "/" + ExtractRepoPath(pathValue)
	if isUploadPackPost(r, pathValue) {
		s.metrics.recordIncrementalEligible(ctx, len(wants) > 0, incrementalRepo)
	}
	// Outcome metrics are recorded only once the serve outcome is known: a request
	// the incremental path cleared can still end as a full upstream passthrough on
	// "not our ref", which must not count as a local_hit or fetched success.
	// incrementalOutcome stays empty when incremental did not run.
	var (
		incrementalOutcome  string
		incrementalDuration time.Duration
	)
	recordIncremental := func(outcome string) {
		s.metrics.recordIncrementalServe(ctx, outcome, incrementalRepo)
		s.metrics.recordIncrementalFetchDuration(ctx, outcome, incrementalRepo, incrementalDuration)
	}

	// A want-ref body asks the mirror to resolve ref names locally. Mirrors do not
	// advertise ref-in-want, so their upload-pack cannot serve such a body at all.
	// Forwarding is also safer: local ref-name resolution can serve a stale tip and
	// regress the client's FETCH_HEAD, and nothing on this path proves the mirror's
	// refs are current.
	//
	// Not gated on IncrementalPullthrough: what the mirror advertises comes from
	// its on-disk config, not the flag.
	if wantRefs {
		logging.FromContext(ctx).InfoContext(ctx, "Forwarding want-ref request: mirror does not serve ref-in-want", "path", pathValue)
		s.forwardWithBody(w, r, host, pathValue, bodyBytes)
		return nil
	}

	if s.config.IncrementalPullthrough && len(wants) > 0 {
		outcome, herr := s.ensureWantsAvailable(ctx, repo, wants)
		// The incremental latency ends with the fetch, so capture the duration here
		// even though the outcome is recorded after the local serve.
		incrementalOutcome, incrementalDuration = outcome, time.Since(incrementalStart)
		if herr != nil || outcome == incrementalFallbackMissing {
			logging.FromContext(ctx).InfoContext(ctx, "Incremental pull-through falling back to upstream",
				"outcome", outcome, "error", herr, "path", pathValue)
			// A fetch failure (or a client disconnect before the verified retry)
			// leaves the mirror cold; kick a background catch-up so subsequent
			// requests do not each pay the synchronous timeout. The forced
			// variant is required because the failed attempt itself satisfies
			// NeedsFetch's cooldown.
			if outcome == incrementalFallbackFetchFailed || outcome == incrementalClientGone {
				s.submitFetchForce(repo)
			}
			recordIncremental(outcome)
			s.forwardWithBody(w, r, host, pathValue, bodyBytes)
			return nil
		}
	}

	incremental := strings.HasSuffix(pathValue, "/git-upload-pack") && uploadPackBodyHasHaves(r.Header, bodyBytes)
	fallback := s.serveFromBackend(w, r, repo, incremental)
	served := fallback == backendServed ||
		s.serveAfterBackendRepair(w, r, repo, fallback, pathValue, bodyBytes, incremental)
	if outcome := incrementalOutcomeAfterServe(incrementalOutcome, fallback, served); outcome != "" {
		recordIncremental(outcome)
	}
	if !served {
		s.forwardWithBody(w, r, host, pathValue, bodyBytes)
	}
	return nil
}

// serveAfterBackendRepair repairs the mirror for the reason the local serve fell
// back, then re-serves from it. It reports whether the response reached the
// client; false means the caller must forward upstream.
func (s *Strategy) serveAfterBackendRepair(w http.ResponseWriter, r *http.Request, repo *gitclone.Repository,
	fallback backendFallback, pathValue string, bodyBytes []byte, incremental bool) bool {
	ctx := r.Context()
	logger := logging.FromContext(ctx)

	// A stale commit-graph is an index fault rather than a missing object, so
	// fetching cannot fix it: the fetch leaves the graph naming the commits the
	// prune deleted. Rewrite the graph and re-serve before falling back, since a
	// full upstream passthrough would otherwise be paid on every request until
	// something else happened to rewrite the graph.
	if fallback == backendStaleCommitGraph {
		if err := s.rewriteCommitGraph(ctx, repo); err != nil {
			logger.WarnContext(ctx, "Commit-graph rewrite after serve failure failed, forwarding to upstream",
				"upstream", repo.UpstreamURL(), "error", err)
			return false
		}
		if s.reserveFromBackend(w, r, repo, bodyBytes, incremental) {
			logger.InfoContext(ctx, "Served from mirror after rewriting stale commit-graph", "path", pathValue)
			return true
		}
		logger.WarnContext(ctx, "Serve still failed after rewriting commit-graph, forwarding to upstream",
			"upstream", repo.UpstreamURL(), "path", pathValue)
		return false
	}

	// The missing object is usually a commit the mirror hasn't fetched yet.
	//
	// Fetching it is far cheaper than proxying the whole pack from upstream.
	if _, err := s.doFetchReporting(ctx, repo); err != nil {
		logger.WarnContext(ctx, "Fetch after 'not our ref' failed, forwarding to upstream", "upstream", repo.UpstreamURL(),
			"error", err)
	} else if s.reserveFromBackend(w, r, repo, bodyBytes, incremental) {
		logger.InfoContext(ctx, "Served from mirror after fetching object missing for 'not our ref'", "path", pathValue)
		return true
	}
	logger.InfoContext(ctx, "Falling back to upstream due to 'not our ref'", "path", pathValue)
	return false
}

// reserveFromBackend replays the buffered request body and serves from the
// mirror again, reporting whether the response reached the client.
func (s *Strategy) reserveFromBackend(w http.ResponseWriter, r *http.Request, repo *gitclone.Repository,
	bodyBytes []byte, incremental bool) bool {
	if bodyBytes != nil {
		replayRequestBody(r, bodyBytes)
	}
	return s.serveFromBackend(w, r, repo, incremental) == backendServed
}

func bufferRequestBody(r *http.Request) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, errors.Wrap(err, "read request body")
	}
	replayRequestBody(r, body)
	return body, nil
}

// replayRequestBody replaces r.Body with a fresh reader over bodyBytes so the
// request can be re-served (local backend or upstream forward) after buffering
// consumed the body.
func replayRequestBody(r *http.Request, bodyBytes []byte) {
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	r.ContentLength = int64(len(bodyBytes))
	r.TransferEncoding = nil
}

// forwardWithBody replays bodyBytes onto r (when non-nil) and forwards to upstream.
func (s *Strategy) forwardWithBody(w http.ResponseWriter, r *http.Request, host, pathValue string, bodyBytes []byte) {
	if bodyBytes != nil {
		replayRequestBody(r, bodyBytes)
	}
	s.forwardToUpstream(w, r, host, pathValue)
}

// SpoolKeyForRequest returns the spool key for a request, or "" if the request is not spoolable.
//
// POST bodies are hashed to tell apart protocol v2 commands (e.g. ls-refs, fetch) that share a URL. The body is buffered
// and replaced so the caller can still read it.
func SpoolKeyForRequest(pathValue string, r *http.Request) (string, error) {
	if !strings.HasSuffix(pathValue, "/git-upload-pack") {
		return "", nil
	}
	if r.Method != http.MethodPost || r.Body == nil {
		return "upload-pack", nil
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return "", errors.Wrap(err, "read request body for spool key")
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	h := sha256.Sum256(body)
	return "upload-pack-" + hex.EncodeToString(h[:8]), nil
}

func (s *Strategy) uploadPackSpools(upstreamURL string) *spool.Group {
	s.spoolsMu.Lock()
	defer s.spoolsMu.Unlock()
	group, exists := s.spools[upstreamURL]
	if !exists {
		group = s.spoolRegistry.NewGroup(spool.RetainCompleted)
		s.spools[upstreamURL] = group
	}
	return group
}

// cleanupSpools drops the upload-pack responses kept while upstreamURL was cloning.
//
// Later requests are then served from the mirror or upstream.
func (s *Strategy) cleanupSpools(upstreamURL string) { //nolint:privatedoc // explains why
	s.spoolsMu.Lock()
	group, exists := s.spools[upstreamURL]
	delete(s.spools, upstreamURL)
	s.spoolsMu.Unlock()
	if exists {
		group.Close()
	}
}

// serveWithSpool shares upload-pack responses while the mirror is cloning.
//
// An error other than request-too-large means a truncated response.
func (s *Strategy) serveWithSpool(w http.ResponseWriter, r *http.Request, host, pathValue, upstreamURL string) error {
	ctx := r.Context()
	logger := logging.FromContext(ctx)

	key, err := SpoolKeyForRequest(pathValue, r)
	if err != nil {
		return errors.Wrap(err, "compute spool key")
	}
	if key == "" {
		s.forwardToUpstream(w, r, host, pathValue)
		return nil
	}
	var body []byte
	if r.Body != nil {
		if body, err = io.ReadAll(r.Body); err != nil {
			return errors.Wrap(err, "read request body")
		}
	}

	// The fill may outlive r, so it gets its own copy of the request and body.
	fillReq := r.Clone(context.WithoutCancel(ctx))
	result, err := s.uploadPackSpools(upstreamURL).Serve(w, r, key, func(ctx context.Context, sw *spool.Writer) error {
		upstreamReq := fillReq.WithContext(ctx)
		upstreamReq.Body = io.NopCloser(bytes.NewReader(body))
		logger.DebugContext(ctx, "Spooling upstream response", "key", key, "upstream", upstreamURL)
		s.forwardToUpstream(sw, upstreamReq, host, pathValue)
		return nil
	})
	if errors.Is(err, spool.ErrNotShared) {
		logger.DebugContext(ctx, "Spooled response not shareable, forwarding to upstream", "key", key)
		r.Body = io.NopCloser(bytes.NewReader(body))
		s.forwardToUpstream(w, r, host, pathValue)
		return nil
	}
	if err != nil {
		return errors.Wrapf(err, "spool read failed for key %s", key)
	}
	if !result.Filled {
		logger.DebugContext(ctx, "Served from spool", "key", key, "upstream", upstreamURL)
	}
	return nil
}

func (s *Strategy) limitRequestBody(w http.ResponseWriter, r *http.Request) bool {
	if s.config.MaxRequestBodyMB <= 0 || r.Body == nil || r.Body == http.NoBody {
		return true
	}
	limit := int64(s.config.MaxRequestBodyMB) << 20
	if r.ContentLength > limit {
		writeRequestTooLarge(w, r)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	return true
}

func requestTooLarge(err error) bool {
	var maxErr *http.MaxBytesError
	return errors.As(err, &maxErr)
}

func writeRequestTooLarge(w http.ResponseWriter, r *http.Request) {
	cachewhttputil.ErrorResponse(w, r, http.StatusRequestEntityTooLarge, "request body too large")
}

func isGitRequest(pathValue string) bool {
	return strings.HasSuffix(pathValue, "/info/refs") ||
		strings.HasSuffix(pathValue, "/git-upload-pack")
}

// gitRequestType labels the two smart-HTTP endpoints served locally. Only ever
// called for a path isGitRequest accepted, so anything that is not ref
// discovery is negotiation.
func gitRequestType(pathValue string) string {
	if strings.HasSuffix(pathValue, "/info/refs") {
		return "info-refs"
	}
	return "upload-pack"
}

// ExtractRepoPath strips Git smart HTTP endpoint suffixes and a trailing .git from a request path.
func ExtractRepoPath(pathValue string) string {
	repoPath := pathValue
	repoPath = strings.TrimSuffix(repoPath, "/info/refs")
	repoPath = strings.TrimSuffix(repoPath, "/git-upload-pack")
	repoPath = strings.TrimSuffix(repoPath, "/git-receive-pack")
	repoPath = strings.TrimSuffix(repoPath, ".git")
	return repoPath
}

// ensureCloneReady blocks until the repository mirror is ready.
//
// An empty mirror is cloned synchronously. A clone in progress elsewhere is polled until it finishes or ctx is done.
func (s *Strategy) ensureCloneReady(ctx context.Context, repo *gitclone.Repository) error {
	for {
		switch repo.State() {
		case gitclone.StateReady:
			return nil
		case gitclone.StateEmpty:
			if err := s.startClone(ctx, repo); err != nil {
				return err
			}
		case gitclone.StateCloning:
			t := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return errors.Wrap(ctx.Err(), "cancelled waiting for clone")
			case <-t.C:
			}
		}
	}
}

func (s *Strategy) startClone(ctx context.Context, repo *gitclone.Repository) (returnErr error) {
	// Atomically claim the clone so only one goroutine restores or clones.
	//
	// Otherwise concurrent snapshot requests extract tarballs over the same directory and corrupt git metadata.
	if !repo.TryStartCloning() {
		return nil
	}

	ctx, span := tracer.Start(ctx, "git.start_clone",
		trace.WithAttributes(
			attribute.String("cachew.operation", "clone"),
			attribute.String("cachew.upstream", repo.UpstreamURL()),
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
	upstream := repo.UpstreamURL()

	logger.InfoContext(ctx, "Attempting mirror snapshot restore", "upstream", upstream)

	restoreCtx, cancelRestore := context.WithTimeout(ctx, s.cloneManager.Config().CloneTimeout)
	restoreErr := s.tryRestoreSnapshot(restoreCtx, repo)
	cancelRestore()
	if restoreErr != nil {
		logger.InfoContext(ctx, "Mirror snapshot restore failed, falling back to clone", "upstream", upstream, "error", restoreErr)
	} else {
		logger.InfoContext(ctx, "Mirror snapshot restored, fetching to freshen", "upstream", upstream)

		// Stay StateCloning until the fetch succeeds so ensureCloneReady callers never see a stale mirror.
		//
		// FetchLenient has no low-speed check: an hours-old snapshot's delta can be large, and GitHub's pack
		// computation can stall at near-zero transfer for minutes.
		if err := repo.FetchLenient(ctx, s.cloneManager.Config().CloneTimeout); err != nil {
			logger.WarnContext(ctx, "Post-restore fetch failed, discarding snapshot and falling back to clone",
				"upstream", upstream, "error", err)
			// The snapshot may be corrupt, so clone afresh rather than re-upload bad data.
			if rmErr := os.RemoveAll(repo.Path()); rmErr != nil {
				repo.ResetToEmpty()
				return errors.Wrapf(rmErr, "remove corrupt mirror for %s", upstream)
			}
		} else {
			repo.MarkReady()

			s.cleanupSpools(upstream)

			logger.InfoContext(ctx, "Post-restore fetch completed, serving", "upstream", upstream)

			s.scheduleMaintenanceJobs(repo)
			return nil
		}
	}

	logger.InfoContext(ctx, "Starting clone", "upstream", upstream, "path", repo.Path())

	cloneStart := time.Now()
	err := repo.CloneClaimed(ctx)

	// Clean up spools even on failure so later requests use the mirror or upstream directly.
	s.cleanupSpools(upstream)

	if err != nil {
		s.metrics.recordOperation(ctx, "clone", "error", "background", time.Since(cloneStart))
		s.recordCloneAuthFailure(ctx, repo)
		return errors.Wrapf(err, "clone %s", upstream)
	}

	s.metrics.recordOperation(ctx, "clone", "success", "background", time.Since(cloneStart))
	logger.InfoContext(ctx, "Clone completed", "upstream", upstream, "path", repo.Path())

	s.scheduleMaintenanceJobs(repo)
	return nil
}

// recordCloneAuthFailure starts or extends the clone backoff when upstream refuses repo anonymously.
//
// The visibility probe stands in for parsing git's output, and a probe error
// records nothing so an unreachable upstream never suppresses clones.
func (s *Strategy) recordCloneAuthFailure(ctx context.Context, repo *gitclone.Repository) { //nolint:privatedoc // explains why the probe is used
	requiresAuth, err := s.authz.RequiresAuth(ctx, repo.UpstreamURL())
	if err != nil || !requiresAuth {
		return
	}
	repo.RecordCloneAuthFailure()
	logging.FromContext(ctx).InfoContext(ctx, "Clone of auth-required repository failed, backing off", "upstream",
		repo.UpstreamURL(), "backoff", repo.CloneAuthBackoff(s.cloneManager.Config().FetchInterval))
}

func (s *Strategy) cloneBackingOff(repo *gitclone.Repository) bool {
	return repo.CloneAuthBackoff(s.cloneManager.Config().FetchInterval) > 0
}

// tryRestoreSnapshot restores a mirror from a cached bare-repository snapshot.
//
// It extracts into a temporary directory and renames into place only on success, so a failure never deletes an
// existing mirror directory.
func (s *Strategy) tryRestoreSnapshot(ctx context.Context, repo *gitclone.Repository) (returnErr error) {
	ctx, span := tracer.Start(ctx, "git.restore_snapshot",
		trace.WithAttributes(
			attribute.String("cachew.operation", "restore"),
			attribute.String("cachew.upstream", repo.UpstreamURL()),
		),
	)
	defer func() {
		if returnErr != nil {
			span.RecordError(returnErr)
			span.SetStatus(codes.Error, returnErr.Error())
		}
		span.End()
	}()

	cacheKey := gitobject.MirrorSnapshot(repo.UpstreamURL()).Key

	parentDir := filepath.Dir(repo.Path())
	if err := os.MkdirAll(parentDir, 0o750); err != nil {
		return errors.Wrap(err, "create parent directory for restore")
	}

	tmpDir, err := os.MkdirTemp(parentDir, ".restore-*")
	if err != nil {
		return errors.Wrap(err, "create temp restore directory")
	}
	defer os.RemoveAll(tmpDir) //nolint:errcheck // best-effort cleanup on failure

	restoreDest := filepath.Join(tmpDir, "repo")

	logger := logging.FromContext(ctx)

	if err := snapshot.Restore(ctx, s.cache, cacheKey, restoreDest, s.config.ZstdThreads); err != nil {
		return errors.Wrap(err, "restore mirror snapshot")
	}
	logger.InfoContext(ctx, "Mirror snapshot extracted", "upstream", repo.UpstreamURL(), "path", restoreDest)

	if err := repo.ConfigureMirror(ctx, restoreDest); err != nil {
		return errors.Wrap(err, "configure restored mirror")
	}

	if err := os.Rename(restoreDest, repo.Path()); err != nil {
		return errors.Wrap(err, "move restored snapshot into place")
	}

	logger.InfoContext(ctx, "Repository restored from snapshot", "upstream", repo.UpstreamURL())
	return nil
}

// submitFetch schedules a background fetch when the mirror may be behind
// upstream and a fetch cooldown has expired.
//
// The scheduler neither dedupes queued jobs nor runs two jobs from one queue at
// once, so pendingFetches keeps at most one fetch waiting per repository. The
// marker is cleared when the job starts rather than when it ends, so a request
// arriving during a fetch can still queue the one follow-up that picks up what
// that fetch missed.
func (s *Strategy) submitFetch(repo *gitclone.Repository) {
	interval := s.cloneManager.Config().RefCheckInterval
	if !repo.NeedsFetch(interval) {
		return
	}
	key := repo.UpstreamURL()
	if _, pending := s.pendingFetches.LoadOrStore(key, struct{}{}); pending {
		return
	}
	// Use a separate queue from snapshot/repack so fetches are not serialized
	// behind long-running jobs on the same upstream URL queue.
	s.scheduler.Submit(key+"/fetch", "fetch", func(ctx context.Context) error {
		s.pendingFetches.Delete(key)
		// Another fetch may have finished while this one waited in the queue.
		if !repo.NeedsFetch(interval) {
			return nil
		}
		// Backoff applies even though the request that triggered this was
		// authorized: while upstream is failing, clients are already being
		// forwarded upstream for correctness, so retrying per request only
		// adds load.
		if !s.fetchBackoffElapsed(ctx, repo) {
			return nil
		}
		return s.doFetch(ctx, repo)
	})
}

// submitFetchForce schedules a background fetch even when the fetch cooldown has
// not expired. Recovery paths need this: executeFetch stamps the attempt before
// the network call, so a fetch that has just failed already satisfies
// NeedsFetch's cooldown, and submitFetch would then do nothing just when the
// mirror needs to catch up.
//
// The scheduler neither dedupes queued jobs nor runs two jobs from one queue
// concurrently, so the fetch semaphore cannot collapse duplicates that are only
// queued. forcedFetches keeps at most one forced fetch pending per repository,
// bounding a burst of failing requests to a single catch-up.
//
// The job fetches verified rather than coalescing: a coalescing fetch that
// merely waits on a non-fetching semaphore holder, such as a snapshot tar,
// returns success without contacting upstream, which would clear forcedFetches
// and leave the mirror exactly as cold as the failure that queued the job.
func (s *Strategy) submitFetchForce(repo *gitclone.Repository) {
	key := repo.UpstreamURL()
	if _, pending := s.forcedFetches.LoadOrStore(key, struct{}{}); pending {
		return
	}
	s.scheduler.Submit(key+"/fetch", "fetch", func(ctx context.Context) error {
		defer s.forcedFetches.Delete(key)
		return s.doFetchVerified(ctx, repo, "background")
	})
}

// freshenMirror synchronously fetches the mirror unless it already fetched within the ref-check interval.
//
// The interval bounds upstream load when fallback bundle requests repeat against one repository.
func (s *Strategy) freshenMirror(ctx context.Context, repo *gitclone.Repository) error { //nolint:privatedoc // explains why
	if !repo.NeedsFetch(s.cloneManager.Config().RefCheckInterval) {
		return nil
	}
	return errors.WithStack(s.doFetch(ctx, repo))
}

func (s *Strategy) doFetch(ctx context.Context, repo *gitclone.Repository) error {
	return s.fetchMirror(ctx, repo, repo.Fetch, "background")
}

// doFetchReporting is doFetch plus a flag reporting whether this call ran a git
// fetch (true) or coalesced onto another semaphore holder (false), so the
// incremental path can skip a redundant verified fetch after a real one.
// Operation metrics and the success log are recorded only for a real fetch; a
// coalesce wait must not inflate the request-path fetch SLO, and that holds for
// failures too: a coalesce wait can end in error without ever contacting
// upstream, so only an attempted fetch records an error.
func (s *Strategy) doFetchReporting(ctx context.Context, repo *gitclone.Repository) (fetched bool, returnErr error) {
	ctx, span := tracer.Start(ctx, "git.fetch",
		trace.WithAttributes(
			attribute.String("cachew.operation", "fetch"),
			attribute.String("cachew.upstream", repo.UpstreamURL()),
			attribute.String("cachew.trigger", "incremental"),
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
	start := time.Now()
	attempted, err := repo.FetchCoalescing(ctx)
	if err != nil {
		if attempted {
			s.metrics.recordOperation(ctx, "fetch", "error", "incremental", time.Since(start))
		}
		return false, errors.Errorf("fetch failed: %w", err)
	}
	if !attempted {
		span.SetAttributes(attribute.Bool("cachew.coalesced", true))
		return false, nil
	}
	s.metrics.recordOperation(ctx, "fetch", "success", "incremental", time.Since(start))
	logger.InfoContext(ctx, "Fetch completed", "upstream", repo.UpstreamURL(), "duration", time.Since(start))
	return true, nil
}

// doFetchVerifiedIfAbsent waits for the fetch semaphore and runs a git fetch only
// when wants are still missing after the coalescing attempt. As with
// doFetchReporting, only a call that actually ran a fetch records an operation
// metric; giving up while waiting for the semaphore never contacted upstream.
func (s *Strategy) doFetchVerifiedIfAbsent(ctx context.Context, repo *gitclone.Repository, wants []string) (returnErr error) {
	ctx, span := tracer.Start(ctx, "git.fetch",
		trace.WithAttributes(
			attribute.String("cachew.operation", "fetch"),
			attribute.String("cachew.upstream", repo.UpstreamURL()),
			attribute.String("cachew.trigger", "incremental"),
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
	start := time.Now()
	attempted, err := repo.FetchVerifiedIfAbsent(ctx, wants)
	if err != nil {
		if attempted {
			s.metrics.recordOperation(ctx, "fetch", "error", "incremental", time.Since(start))
		}
		return errors.Errorf("fetch failed: %w", err)
	}
	if !attempted {
		span.SetAttributes(attribute.Bool("cachew.coalesced", true))
		return nil
	}
	s.metrics.recordOperation(ctx, "fetch", "success", "incremental", time.Since(start))
	logger.InfoContext(ctx, "Fetch completed", "upstream", repo.UpstreamURL(), "duration", time.Since(start))
	return nil
}

// doFetchVerified is doFetch minus fetch coalescing: nil guarantees this call
// ran a successful git fetch, so the caller can assert upstream state. trigger
// is "incremental" when invoked from the request path and "background" otherwise.
func (s *Strategy) doFetchVerified(ctx context.Context, repo *gitclone.Repository, trigger string) error {
	return s.fetchMirror(ctx, repo, repo.FetchVerified, trigger)
}

func (s *Strategy) fetchMirror(ctx context.Context, repo *gitclone.Repository, fetch func(context.Context) error, trigger string) (returnErr error) {
	ctx, span := tracer.Start(ctx, "git.fetch",
		trace.WithAttributes(
			attribute.String("cachew.operation", "fetch"),
			attribute.String("cachew.upstream", repo.UpstreamURL()),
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
	logger.InfoContext(ctx, "Fetching updates", "upstream", repo.UpstreamURL(), "path", repo.Path())

	start := time.Now()
	if err := fetch(ctx); err != nil {
		s.metrics.recordOperation(ctx, "fetch", "error", trigger, time.Since(start))
		return errors.Errorf("fetch failed: %w", err)
	}
	s.metrics.recordOperation(ctx, "fetch", "success", trigger, time.Since(start))
	logger.InfoContext(ctx, "Fetch completed", "upstream", repo.UpstreamURL(), "duration", time.Since(start))
	return nil
}
