package gitclone

import (
	"bytes"
	"context"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alecthomas/errors"

	"github.com/tenstorrent/internal-cachew/internal/logging"
)

// State is a Repository's position in the mirror clone lifecycle.
type State int

var errUnsafeMirrorMetadata = errors.New("unsafe mirror metadata")

// Repository lifecycle states.
const (
	StateEmpty   State = iota // Not cloned yet
	StateCloning              // Clone in progress
	StateReady                // Ready to use
)

// cloneTempPrefix prefixes the temporary clone directory that is renamed into place once complete.
//
// Interrupted clones can leave these behind, so DiscoverExisting skips and removes them on startup.
const cloneTempPrefix = ".clone-"

// bytesPerMB matches how the rest of cachew reads a megabyte config value,
// which is mebibytes despite the name.
const bytesPerMB = 1024 * 1024

const (
	// DefaultFetchInterval is the cadence used when Config.FetchInterval is
	// unset, and the base of the background fetch backoff.
	DefaultFetchInterval = 15 * time.Minute

	// DefaultFetchLowSpeedLimit and DefaultFetchLowSpeedTime apply when the
	// matching Config fields are unset.
	DefaultFetchLowSpeedLimit = 150 * 1024
	DefaultFetchLowSpeedTime  = 60 * time.Second

	// MaxFetchBackoff caps the backoff between failed background fetches. An
	// hour is long enough that a permanently broken mirror (deleted upstream,
	// revoked credentials) costs almost nothing, while still recovering
	// reasonably promptly once upstream is healthy again.
	MaxFetchBackoff = time.Hour
)

func (s State) String() string {
	switch s {
	case StateEmpty:
		return "empty"
	case StateCloning:
		return "cloning"
	case StateReady:
		return "ready"
	default:
		return "unknown"
	}
}

// GitTuningConfig holds git HTTP transfer settings applied to clone and fetch commands.
type GitTuningConfig struct {
	PostBuffer int // http.postBuffer size in bytes
}

// DefaultGitTuningConfig returns the tuning used for clones and fetches.
func DefaultGitTuningConfig() GitTuningConfig {
	return GitTuningConfig{
		PostBuffer: 524288000, // 500MB buffer
	}
}

// Config configures the git mirror Manager.
type Config struct {
	MirrorRoot         string        `hcl:"mirror-root,optional" help:"Directory to store git clones." default:"${CACHEW_STATE}/git-mirrors"`
	FetchInterval      time.Duration `hcl:"fetch-interval,optional" help:"How often to fetch from upstream in minutes." default:"15m"`
	RefCheckInterval   time.Duration `hcl:"ref-check-interval,optional" help:"How long to cache ref checks." default:"10s"`
	Maintenance        bool          `hcl:"maintenance,optional" help:"Enable git maintenance scheduling for mirror repos. Its tasks run outside this process and take the same locks the git commands here do, so enabling it also gives up the cleanup of locks left by a killed command." default:"false"`
	PackThreads        int           `hcl:"pack-threads,optional" help:"Threads for git pack operations (0 = all CPU cores)." default:"0"`
	CloneTimeout       time.Duration `hcl:"clone-timeout,optional" help:"Upper bound for 'git clone --mirror'. Generous by default since large repos can take 30+ minutes." default:"1h"`
	FetchTimeout       time.Duration `hcl:"fetch-timeout,optional" help:"Upper bound for 'git fetch' so a slow upstream cannot block the fetch path indefinitely." default:"5m"`
	FetchLowSpeedLimit int           `hcl:"fetch-low-speed-limit,optional" help:"Minimum transfer rate, in bytes per second, for a routine 'git fetch'. A fetch slower than this for fetch-low-speed-time is aborted and retried on a new connection, which can be routed over a faster link, until fetch-timeout runs out. Initial clones and post-restore catch-up fetches are not checked." default:"153600"`
	FetchLowSpeedTime  time.Duration `hcl:"fetch-low-speed-time,optional" help:"How long a routine 'git fetch' may stay below fetch-low-speed-limit before it is aborted and retried. Whole seconds; at least 1s." default:"60s"`
	LsRemoteTimeout    time.Duration `hcl:"ls-remote-timeout,optional" help:"Upper bound for 'git ls-remote' so a slow upstream cannot block the request path indefinitely." default:"1m"`
	RepackTimeout      time.Duration `hcl:"repack-timeout,optional" help:"Upper bound for 'git repack' so a slow repack on a large repository cannot block the scheduler queue indefinitely." default:"10m"`
	PruneTimeout       time.Duration `hcl:"prune-timeout,optional" help:"Upper bound for the pruning repack, which rewrites every pack and so takes much longer than the geometric repack that repack-timeout bounds." default:"1h"`
	PruneGrace         time.Duration `hcl:"prune-grace,optional" help:"How long an unreachable object is kept before the pruning repack deletes it, measured from when the object was last packed rather than from when it stopped being reachable, since that is the only date git records. The first prune to see it unreachable moves it into a cruft pack and a later prune deletes it once the window has elapsed, which keeps a force-push from dropping an object a client is still mid-transfer on: upload-pack serves the mirror without a lock. An object written before the window and orphaned inside it is reclaimed immediately. 0 deletes every unreachable object on the first prune that sees it." default:"24h"`
	MaxCruftSizeMB     int           `hcl:"max-cruft-size-mb,optional" help:"Largest cruft pack the pruning repack will write, in megabytes. Above this git splits the unreachable objects across several cruft packs, which bounds the size of any one pack and of the memory the write needs. On its own it does not bound the work a prune does: because every prune expires objects, git still reads and rewrites every existing cruft pack on every run, so by itself this is not an I/O bound on a large unreachable set. Setting prune-expire-interval as well makes most prunes skip the expiration, which is what lets git leave the cruft packs that have reached this size alone. Requires git 2.43 or newer, which added --max-cruft-size; older git fails the prune. 0 writes a single cruft pack." default:"0"`
	// Inert without MaxCruftSizeMB: the repack it selects saves work only by
	// leaving cruft packs that have reached a size alone, and that is the
	// setting which supplies the size. See cruftExpireDue.
	PruneExpireInterval time.Duration `hcl:"prune-expire-interval,optional" help:"How long between the prunes that actually delete expired unreachable objects. Takes effect only alongside max-cruft-size-mb: set on its own it changes nothing, because the cheaper repack it selects saves work by leaving cruft packs that have reached max-cruft-size-mb untouched, and there is no such size to leave alone. With both set, a prune that comes round before this interval has elapsed only combines the cruft packs below that size and deletes nothing, and the full rewrite that expires objects is paid for once per interval instead of once per prune-interval. The tradeoff is delete latency: an unreachable object can now outlive prune-grace by up to this interval before it is physically removed. Storage is still bounded meanwhile, since the combining prune keeps consolidating fresh cruft; the objects are just not deleted until the next expiring prune. Requires git 2.50 or newer, which added --combine-cruft-below-size; older git fails the combining prune. 0 expires on every prune." default:"0"`
	RepackThreads       int           `hcl:"repack-threads,optional" help:"Threads for git repack operations. Limits memory since pack.windowMemory is per thread; pack.deltaCacheSize is one cap per pack-objects process. 0 = pack-threads." default:"4"`
	MirrorTTL           time.Duration `hcl:"mirror-ttl,optional" help:"Delete a mirrored repository that no client has requested for this long. Its next request re-clones it, so keep this well above mirror-snapshot-interval or eviction turns a warm serve into a cold one. 0 disables idle eviction." default:"0"`
	MirrorEvictScan     time.Duration `hcl:"mirror-evict-scan,optional" help:"How often to scan mirrors for idle eviction. Ignored when mirror-ttl is 0." default:"1h"`
}

// CredentialProvider provides credentials for git operations.
type CredentialProvider interface {
	GetTokenForURL(ctx context.Context, url string) (string, error)
}

// CredentialProviderProvider lazily constructs the CredentialProvider when the Manager is first created.
type CredentialProviderProvider func() (CredentialProvider, error)

// Repository is a local bare mirror of one upstream repository, tracking its clone state and fetch history.
type Repository struct {
	// mu guards state.
	//
	// It is read-held for minutes during snapshot generation; a queued writer would park every new reader behind it.
	mu          sync.RWMutex
	config      Config
	state       State
	path        string
	upstreamURL string
	// metaMu guards per-request/per-fetch bookkeeping so it never writes mu.
	metaMu            sync.Mutex
	lastFetch         time.Time
	lastFetchAttempt  time.Time // set when a git fetch starts, including failures; gates NeedsFetch
	lastCruftExpireAt time.Time // set when a prune expires objects rather than only combining cruft; gates cruftExpireDue
	lastRefCheck      time.Time
	refCheckValid     bool
	refCheckBehind    []string // refs/heads/* names upstream has at a different SHA or the mirror lacks
	refCheckErr       error
	refCheckErrAt     time.Time // set when a ref check fails; gates the failure backoff
	refCheckInFlight  chan struct{}
	fetchFailures     int
	// unsatisfiable records when upstream last could not satisfy an EnsureRefs entry, so repeats skip the round trip.
	unsatisfiable      map[string]time.Time
	fetchSem           chan struct{}
	credentialProvider CredentialProvider
	lsRemoteRuns       atomic.Int64
	fetchActive        atomic.Bool // true while an executeFetch call is running
	// serves counts client requests currently reading this mirror. The
	// upload-pack path deliberately takes no lock — a read lock held for the
	// length of a clone stream would block every fetch — so this counter is
	// the only thing that can tell an evictor the directory is still in use.
	serves int
	// evicting closes the admission gate while the repository is being
	// removed, so a request arriving mid-eviction re-clones rather than
	// reading a directory about to be renamed out from under it.
	evicting   bool
	lastServed time.Time
}

// Manager owns the git mirrors under Config.MirrorRoot, keyed by upstream URL.
type Manager struct {
	config             Config
	gitTuningConfig    GitTuningConfig
	clonesMu           sync.RWMutex
	clones             map[string]*Repository
	credentialProvider CredentialProvider
	lastServed         *lastServedStore
	// removeAll deletes a staged mirror during eviction. Indirected so tests can
	// reach the unlinked-but-not-reclaimed path, which otherwise needs a
	// filesystem failure.
	removeAll func(string) error
	// leftovers holds staged mirrors whose deletion failed. They still take up
	// space but belong to no repository in All(), so ReclaimLeftovers retries
	// and accounts for them.
	leftovers   map[string]struct{}
	leftoversMu sync.Mutex
}

// ManagerProvider is a function that lazily creates a singleton Manager.
type ManagerProvider func() (*Manager, error)

// NewManagerProvider returns a ManagerProvider that builds the Manager and its credential provider on first call.
func NewManagerProvider(ctx context.Context, config Config, credentialProviderProvider CredentialProviderProvider) ManagerProvider {
	return sync.OnceValues(func() (*Manager, error) {
		var credentialProvider CredentialProvider
		if credentialProviderProvider != nil {
			var err error
			credentialProvider, err = credentialProviderProvider()
			if err != nil {
				return nil, errors.WithStack(err)
			}
		}
		return NewManager(ctx, config, credentialProvider)
	})
}

// NewManager creates a Manager, filling unset Config durations and thread counts with defaults.
func NewManager(ctx context.Context, config Config, credentialProvider CredentialProvider) (*Manager, error) {
	if config.MirrorRoot == "" {
		return nil, errors.New("mirror-root is required")
	}

	if config.FetchInterval == 0 {
		config.FetchInterval = DefaultFetchInterval
	}

	if config.RefCheckInterval == 0 {
		config.RefCheckInterval = 10 * time.Second
	}

	if config.PackThreads <= 0 {
		config.PackThreads = runtime.GOMAXPROCS(0)
	}

	if config.CloneTimeout == 0 {
		config.CloneTimeout = 1 * time.Hour
	}

	if config.FetchTimeout == 0 {
		config.FetchTimeout = 5 * time.Minute
	}

	if config.FetchLowSpeedLimit == 0 {
		config.FetchLowSpeedLimit = DefaultFetchLowSpeedLimit
	}
	if config.FetchLowSpeedTime == 0 {
		config.FetchLowSpeedTime = DefaultFetchLowSpeedTime
	}
	if config.FetchLowSpeedLimit < 0 || config.FetchLowSpeedTime < time.Second {
		return nil, errors.Errorf("fetch-low-speed-limit must be positive and fetch-low-speed-time at least 1s, got %d and %v",
			config.FetchLowSpeedLimit, config.FetchLowSpeedTime)
	}

	if config.LsRemoteTimeout == 0 {
		config.LsRemoteTimeout = 60 * time.Second
	}

	if config.RepackTimeout == 0 {
		config.RepackTimeout = 10 * time.Minute
	}

	// Also covers negatives: a non-positive timeout cancels the prune context
	// before the first command starts, so every prune would fail rather than
	// run unbounded.
	if config.PruneTimeout <= 0 {
		config.PruneTimeout = 1 * time.Hour
	}

	if config.MirrorEvictScan == 0 {
		config.MirrorEvictScan = time.Hour
	}

	if err := os.MkdirAll(config.MirrorRoot, 0o750); err != nil {
		return nil, errors.Wrap(err, "create root directory")
	}

	if config.Maintenance {
		if err := startMaintenance(ctx); err != nil {
			logging.FromContext(ctx).WarnContext(ctx, "Failed to start git maintenance scheduler", "error", err)
		}
	}

	logging.FromContext(ctx).InfoContext(ctx, "Git clone manager initialised", "mirror_root", config.MirrorRoot,
		"fetch_interval", config.FetchInterval, "ref_check_interval", config.RefCheckInterval)

	return &Manager{
		config:             config,
		gitTuningConfig:    DefaultGitTuningConfig(),
		clones:             make(map[string]*Repository),
		credentialProvider: credentialProvider,
		lastServed:         loadLastServedStore(config.MirrorRoot),
		removeAll:          os.RemoveAll,
		leftovers:          make(map[string]struct{}),
	}, nil
}

// Config returns the Manager's configuration with defaults applied.
func (m *Manager) Config() Config {
	return m.config
}

// GetOrCreate returns the Repository for upstreamURL, registering it on first use.
//
// An existing mirror on disk is sanitized and marked ready; one with unsafe metadata is removed so it is re-cloned.
func (m *Manager) GetOrCreate(ctx context.Context, upstreamURL string) (*Repository, error) {
	m.clonesMu.RLock()
	repo, exists := m.clones[upstreamURL]
	m.clonesMu.RUnlock()

	if exists {
		return repo, nil
	}

	m.clonesMu.Lock()
	defer m.clonesMu.Unlock()

	if repo, exists = m.clones[upstreamURL]; exists {
		return repo, nil
	}

	clonePath, err := m.clonePathForURL(upstreamURL)
	if err != nil {
		return nil, err
	}

	// Checked before the repository is built: whether the mirror is already on
	// disk decides both its initial state and whether its idle clock is
	// persisted.
	_, headErr := os.Lstat(filepath.Join(clonePath, "HEAD"))
	onDisk := headErr == nil

	// A failed write leaves the mirrors intact; the only consequence is that
	// the next restart re-seeds this one, so serving continues.
	lastServed, err := m.seedLastServed(upstreamURL, onDisk)
	if err != nil {
		logging.FromContext(ctx).WarnContext(ctx,
			"Failed to persist initial last-served time, idle eviction will restart the clock for this mirror",
			"upstream", upstreamURL, "error", err)
	}

	repo = &Repository{
		state:              StateEmpty,
		config:             m.config,
		path:               clonePath,
		upstreamURL:        upstreamURL,
		fetchSem:           make(chan struct{}, 1),
		credentialProvider: m.credentialProvider,
		lastServed:         lastServed,
	}

	headFile := filepath.Join(clonePath, "HEAD")
	if _, err := os.Lstat(headFile); err == nil {
		// Mirrors can survive from an older process or cache restore, so they must cross the same trust boundary as new restores.
		if err := resetMirrorMetadata(ctx, clonePath, repo.upstreamURL); err != nil {
			if !errors.Is(err, errUnsafeMirrorMetadata) {
				return nil, errors.Wrap(err, "sanitize existing mirror")
			}
			if removeErr := os.RemoveAll(clonePath); removeErr != nil {
				return nil, errors.Join(errors.Wrap(err, "sanitize existing mirror"),
					errors.Wrap(removeErr, "remove unsafe existing mirror"))
			}
		} else if err := repo.configureMirror(ctx, clonePath); err != nil {
			return nil, errors.Wrap(err, "configure existing mirror")
		} else {
			repo.state = StateReady
		}
	}

	repo.fetchSem <- struct{}{}

	m.clones[upstreamURL] = repo
	return repo, nil
}

// Get returns the registered Repository for upstreamURL, or nil if none exists.
func (m *Manager) Get(upstreamURL string) *Repository {
	m.clonesMu.RLock()
	defer m.clonesMu.RUnlock()
	return m.clones[upstreamURL]
}

// All returns the currently known repositories.
func (m *Manager) All() []*Repository {
	m.clonesMu.RLock()
	defer m.clonesMu.RUnlock()
	repos := make([]*Repository, 0, len(m.clones))
	for _, repo := range m.clones {
		repos = append(repos, repo)
	}
	return repos
}

// seedLastServed returns the recorded last-served time for a repository, or
// the current time if there is none. Treating an unrecorded repository as
// freshly served is the safe default: mirrors that predate the record, or
// whose record was lost, then get a full idle period before they can be
// evicted rather than being deleted the first time the evictor runs.
//
// onDisk marks a mirror that already exists, whose invented time is persisted
// so the idle clock runs from first observation and survives a restart.
// Re-seeding it to now on every start would hand it a fresh idle period each
// time, and a pod redeployed more often than mirror-ttl would never evict it.
// Nothing is persisted for a repository with no mirror yet: it is about to be
// served, and MarkServed records that.
//
// The returned time is usable even when persisting it fails, so callers decide
// whether that failure is worth reporting.
func (m *Manager) seedLastServed(upstreamURL string, onDisk bool) (time.Time, error) {
	if recorded := m.lastServed.get(upstreamURL); !recorded.IsZero() {
		return recorded, nil
	}
	now := time.Now()
	if onDisk {
		if err := m.lastServed.seedMissing([]string{upstreamURL}, now); err != nil {
			return now, errors.Wrap(err, "persist initial last-served time")
		}
	}
	return now, nil
}

// MarkServed records that a client has just been served from this repository.
// The persistent record is only rewritten once it falls behind by
// lastServedGranularity, so this is cheap enough for the request path.
func (m *Manager) MarkServed(repo *Repository) error {
	now := time.Now()
	repo.metaMu.Lock()
	repo.lastServed = now
	repo.metaMu.Unlock()
	if _, err := m.lastServed.record(repo.upstreamURL, now); err != nil {
		return errors.Wrap(err, "record last served")
	}
	return nil
}

// IdleMirrors returns the ready repositories no client has requested for at
// least ttl. A non-positive ttl disables idle eviction and returns nothing.
func (m *Manager) IdleMirrors(ttl time.Duration) []*Repository {
	if ttl <= 0 {
		return nil
	}
	cutoff := time.Now().Add(-ttl)
	var idle []*Repository
	for _, repo := range m.All() {
		stale := repo.State() == StateReady && repo.LastServed().Before(cutoff)
		if stale {
			idle = append(idle, repo)
		}
	}
	return idle
}

// BeginServe opens the admission gate for a request that is about to read the
// mirror, reporting false if the repository is being evicted and the caller
// should treat it as absent. Every true result must be paired with EndServe.
func (r *Repository) BeginServe() bool {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.evicting {
		return false
	}
	r.serves++
	return true
}

// EndServe releases a reservation taken by BeginServe.
func (r *Repository) EndServe() {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.serves > 0 {
		r.serves--
	}
}

// LastServed returns when a client was last served from this repository.
func (r *Repository) LastServed() time.Time {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.lastServed
}

// beginEvict closes the admission gate if the repository is idle and ready.
// Setting the flag before checking serves is what makes the check sound: a
// request that passes BeginServe after this point cannot exist, so a zero
// count here means no reader can appear later.
func (r *Repository) beginEvict(cutoff time.Time) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.state != StateReady || r.evicting || !r.lastServed.Before(cutoff) {
		return false
	}
	r.evicting = true
	if r.serves > 0 {
		r.evicting = false
		return false
	}
	return true
}

func (r *Repository) abortEvict() {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	r.evicting = false
}

// Evict removes an idle mirror from disk and forgets it, so that the next
// request for it clones afresh. It declines, returning false, if the
// repository stopped being idle or is busy — a fetch, snapshot or repack in
// flight holds the fetch semaphore, and losing that race simply defers
// eviction to the next scan.
//
// The caller must first stop the repository's periodic maintenance jobs;
// otherwise they keep firing against a directory that no longer exists.
//
// A true return means the mirror was unlinked. Use EvictForQuota to find out
// whether the space was reclaimed.
func (m *Manager) Evict(ctx context.Context, repo *Repository, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, nil
	}
	result, err := m.evictAt(ctx, repo, time.Now().Add(-ttl))
	return result.Unlinked, err
}

// EvictForQuota removes a mirror that is over a storage budget rather than
// idle, so it requires no idleness: a cutoff of now admits every repository.
//
// In-flight protections are unchanged. A repository being read holds a serve
// reservation, and a fetch, snapshot or repack holds the fetch semaphore, so
// this declines instead of deleting a directory in use. As with Evict, the
// caller must stop the repository's periodic maintenance jobs first.
//
// The result is meaningful even with an error, see [EvictResult]. A caller
// enforcing a byte budget must count Reclaimed, not Unlinked.
func (m *Manager) EvictForQuota(ctx context.Context, repo *Repository) (EvictResult, error) {
	return m.evictAt(ctx, repo, time.Now())
}

// EvictResult reports how far an eviction got. The two steps fail
// independently and mean different things to a caller.
type EvictResult struct {
	// Unlinked is set once the mirror is renamed out of its serving path and
	// dropped from the manager. It no longer serves requests or appears in
	// All(), so its maintenance jobs must stay cancelled whatever else failed.
	Unlinked bool
	// Reclaimed is set once the staged copy is deleted. Unlinked without
	// Reclaimed means the bytes are still on the volume in a temp directory no
	// scan attributes to a mirror, so a byte budget must not count them freed.
	// The path is kept for [Manager.ReclaimLeftovers] to retry, and
	// DiscoverExisting sweeps up anything left at the next start.
	Reclaimed bool
}

func (m *Manager) rememberLeftover(path string) {
	m.leftoversMu.Lock()
	defer m.leftoversMu.Unlock()
	m.leftovers[path] = struct{}{}
}

// ReclaimLeftovers retries deleting staged mirrors whose removal failed, and
// returns the paths still on the volume.
//
// Those bytes belong to no repository in All(), so nothing else looks at them
// before a restart. A byte budget must keep counting them until a retry
// succeeds, or it gives the same space away twice.
func (m *Manager) ReclaimLeftovers() (remaining []string, err error) {
	m.leftoversMu.Lock()
	paths := slices.Sorted(maps.Keys(m.leftovers))
	m.leftoversMu.Unlock()

	var errs []error
	for _, path := range paths {
		// A vanished directory counts as reclaimed: something else, a restart's
		// DiscoverExisting or an operator, already freed the space.
		if rmErr := m.removeAll(path); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			remaining = append(remaining, path)
			errs = append(errs, errors.Wrapf(rmErr, "delete leftover staged mirror %s", path))
			continue
		}
		m.leftoversMu.Lock()
		delete(m.leftovers, path)
		m.leftoversMu.Unlock()
	}
	return remaining, errors.Join(errs...)
}

// MirrorsByLastServed returns the ready repositories, least recently served
// first, which is the order to reclaim them in.
func (m *Manager) MirrorsByLastServed() []*Repository {
	var ready []*Repository
	for _, repo := range m.All() {
		repo.mu.RLock()
		isReady := repo.state == StateReady
		repo.mu.RUnlock()
		if isReady {
			ready = append(ready, repo)
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		return ready[i].LastServed().Before(ready[j].LastServed())
	})
	return ready
}

func (m *Manager) evictAt(ctx context.Context, repo *Repository, cutoff time.Time) (EvictResult, error) {
	if !repo.beginEvict(cutoff) {
		return EvictResult{}, nil
	}
	result := EvictResult{}
	err := repo.WithFetchExclusion(ctx, func() error {
		// Rename before deleting. A straggler git process keeps working
		// through its open descriptors, while any new path lookup fails at
		// once instead of reading a half-deleted repository. The temp prefix
		// makes DiscoverExisting clean up the leftovers if we die mid-delete.
		trash, err := os.MkdirTemp(m.config.MirrorRoot, cloneTempPrefix+"evicted-")
		if err != nil {
			return errors.Wrap(err, "create eviction temp dir")
		}
		staged := filepath.Join(trash, "mirror")
		if err := os.Rename(repo.path, staged); err != nil {
			// Nothing was moved in, so this is just the empty temp dir.
			_ = os.RemoveAll(trash)
			return errors.Wrapf(err, "stage mirror for eviction %s", repo.upstreamURL)
		}
		m.clonesMu.Lock()
		delete(m.clones, repo.upstreamURL)
		m.clonesMu.Unlock()
		repo.mu.Lock()
		repo.state = StateEmpty
		repo.mu.Unlock()
		result.Unlinked = true
		if err := m.removeAll(trash); err != nil {
			// The staged copy still occupies trash, so the bytes are not freed.
			// Remember it: nothing else finds it before the next start, and a
			// budget that stops counting it hands the space to the cache.
			m.rememberLeftover(trash)
			return errors.Wrapf(err, "delete evicted mirror %s (left at %s)", repo.upstreamURL, trash)
		}
		result.Reclaimed = true
		return nil
	})
	repo.abortEvict()
	if err != nil {
		return result, err
	}
	if result.Unlinked {
		if err := m.lastServed.forget(repo.upstreamURL); err != nil {
			// Bookkeeping only, and it runs after the delete, so the space is
			// reclaimed either way.
			return result, errors.Wrap(err, "forget last served")
		}
	}
	return result, nil
}

// DiscoverExisting registers mirrors already under MirrorRoot and returns those that are ready.
//
// It also removes temporary clone directories left by interrupted clones.
func (m *Manager) DiscoverExisting(ctx context.Context) ([]*Repository, error) {
	// Removing through the root keeps a temp dir swapped for a symlink mid-walk
	// from deleting anything outside the mirror root.
	mirrorRoot, err := os.OpenRoot(m.config.MirrorRoot)
	if err != nil {
		return nil, errors.Wrap(err, "open mirror root")
	}
	defer mirrorRoot.Close()
	var discovered []*Repository
	var upstreamURLs []string
	seededAt := time.Now()
	walkErr := filepath.Walk(m.config.MirrorRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if !info.IsDir() {
			return nil
		}

		if strings.HasPrefix(info.Name(), cloneTempPrefix) {
			logging.FromContext(ctx).InfoContext(ctx, "Removing leftover clone temp dir", "path", path)
			rel, relErr := filepath.Rel(m.config.MirrorRoot, path)
			if relErr != nil {
				return errors.Wrapf(relErr, "relativise leftover clone temp dir %s", path)
			}
			if rmErr := mirrorRoot.RemoveAll(rel); rmErr != nil {
				return errors.Wrapf(rmErr, "remove leftover clone temp dir %s", path)
			}
			return fs.SkipDir
		}

		headPath := filepath.Join(path, "HEAD")
		if _, statErr := os.Lstat(headPath); statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return nil
			}
			return errors.Wrap(statErr, "stat HEAD file")
		}

		relPath, err := filepath.Rel(m.config.MirrorRoot, path)
		if err != nil {
			return errors.Wrap(err, "get relative path")
		}

		urlPath := filepath.ToSlash(relPath)

		host, repoPath, found := strings.Cut(urlPath, "/")
		if !found {
			return nil
		}
		upstreamURL := "https://" + host + "/" + repoPath
		upstreamURLs = append(upstreamURLs, upstreamURL)
		return fs.SkipDir
	})

	// Seeding before registration avoids rewriting the entire last-served record for each mirror discovered at startup.
	if err := m.lastServed.seedMissing(upstreamURLs, seededAt); err != nil {
		logging.FromContext(ctx).WarnContext(ctx,
			"Failed to persist initial last-served times, idle eviction will restart the clock for these mirrors",
			"upstreams", upstreamURLs, "error", err)
	}
	for _, upstreamURL := range upstreamURLs {
		repo, err := m.GetOrCreate(ctx, upstreamURL)
		if err != nil {
			return nil, errors.Wrapf(err, "discover mirror for %s", upstreamURL)
		}
		if repo.State() == StateReady {
			discovered = append(discovered, repo)
		}
	}

	if walkErr != nil {
		return nil, errors.Wrap(walkErr, "walk root directory")
	}

	return discovered, nil
}

// RepoPathFromURL extracts a normalised "host/path" from an upstream Git URL, stripping any ".git" suffix.
func RepoPathFromURL(upstreamURL string) (string, error) {
	parsed, err := url.Parse(upstreamURL)
	if err != nil {
		return "", errors.Wrap(err, "parse upstream URL")
	}
	if parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" ||
		parsed.Fragment != "" || strings.ContainsAny(parsed.Host, `/\`) {
		return "", errors.Errorf("unsupported upstream URL %q", upstreamURL)
	}
	repoPath := strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(parsed.Path, "/"), "/"), ".git")
	if repoPath == "" {
		return "", errors.Errorf("upstream URL %q has no repository path", upstreamURL)
	}
	for segment := range strings.SplitSeq(repoPath, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.Contains(segment, `\`) {
			return "", errors.Errorf("unsupported upstream URL path %q", parsed.Path)
		}
	}
	repoPath = filepath.Join(parsed.Host, filepath.FromSlash(repoPath))
	if !filepath.IsLocal(repoPath) {
		return "", errors.Errorf("upstream URL path %q is not local", parsed.Path)
	}
	return repoPath, nil
}

func (m *Manager) clonePathForURL(upstreamURL string) (string, error) {
	repoPath, err := RepoPathFromURL(upstreamURL)
	if err != nil {
		return "", err
	}
	return filepath.Join(m.config.MirrorRoot, repoPath), nil
}

// State returns the repository's current lifecycle state.
func (r *Repository) State() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.state
}

// Path returns the filesystem path of the bare mirror.
func (r *Repository) Path() string {
	return r.path
}

// UpstreamURL returns the upstream URL the mirror tracks.
func (r *Repository) UpstreamURL() string {
	return r.upstreamURL
}

// LastFetch returns when the mirror last completed a clone or fetch, or the zero time if never.
func (r *Repository) LastFetch() time.Time {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.lastFetch
}

func (r *Repository) setLastFetch(at time.Time) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	r.lastFetch = at
}

// NeedsFetch reports whether at least fetchInterval has passed since LastFetch.
func (r *Repository) NeedsFetch(fetchInterval time.Duration) bool {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	last := r.lastFetch
	if r.lastFetchAttempt.After(last) {
		last = r.lastFetchAttempt
	}
	return time.Since(last) >= fetchInterval
}

// FetchInFlight reports whether executeFetch is currently running.
//
// Why: lastFetchAttempt is stamped on entry, not completion, so NeedsFetch
// cannot tell an in-progress fetch from one that just finished. Check this
// before treating the cooldown as a reason to skip a coalescing wait. A
// caller that waits may still block up to the in-flight fetch's timeout.
//
// Not based on fetchSem: that lock is also held by non-fetch operations
// (e.g. WithFetchExclusion's snapshot tar).
func (r *Repository) FetchInFlight() bool {
	return r.fetchActive.Load()
}

// FetchFailures returns the number of consecutive failed fetches.
func (r *Repository) FetchFailures() int {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.fetchFailures
}

// BackgroundFetchBackoff returns how much longer a background fetch must be
// deferred after consecutive fetch failures, or zero if one may run now. The
// backoff starts at base and doubles per failure up to MaxFetchBackoff; a
// successful fetch clears it.
func (r *Repository) BackgroundFetchBackoff(base time.Duration) time.Duration {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	backoff := FetchBackoff(base, r.fetchFailures)
	if backoff == 0 {
		return 0
	}
	remaining := backoff - time.Since(r.lastFetchAttempt)
	if remaining < 0 {
		return 0
	}
	return remaining
}

// FetchBackoff returns the interval to wait after the given number of
// consecutive fetch failures, starting at base and doubling per failure,
// capped at MaxFetchBackoff. Zero failures means no backoff, so healthy
// mirrors keep their normal cadence.
func FetchBackoff(base time.Duration, failures int) time.Duration {
	if failures <= 0 {
		return 0
	}
	if base <= 0 {
		base = DefaultFetchInterval
	}
	backoff := base
	for range failures - 1 {
		if backoff >= MaxFetchBackoff {
			break
		}
		backoff *= 2
	}
	return min(backoff, MaxFetchBackoff)
}

// WithReadLock runs fn while holding the state read lock, blocking state transitions such as ResetToEmpty.
func (r *Repository) WithReadLock(fn func() error) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return fn()
}

// WithReadLockReturn is WithReadLock for a function that returns a value.
func WithReadLockReturn[T any](repo *Repository, fn func() (T, error)) (T, error) {
	repo.mu.RLock()
	defer repo.mu.RUnlock()
	return fn()
}

// ResetToEmpty transitions the repository back to StateEmpty so TryStartCloning can re-attempt the clone.
//
// Use it when a restored snapshot is corrupt or empty and must be replaced with a fresh clone.
func (r *Repository) ResetToEmpty() {
	r.mu.Lock()
	r.state = StateEmpty
	r.mu.Unlock()
	r.metaMu.Lock()
	r.lastFetch = time.Time{}
	r.lastFetchAttempt = time.Time{}
	r.metaMu.Unlock()
}

// TryStartCloning atomically transitions the repository from StateEmpty to StateCloning.
//
// It returns true if this goroutine won the transition and should proceed with the clone or restore.
func (r *Repository) TryStartCloning() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != StateEmpty {
		return false
	}
	r.state = StateCloning
	return true
}

// WithFetchExclusion runs fn while holding the fetch semaphore, preventing concurrent git fetches.
//
// Use it for operations like tar that read the repository non-atomically and need a consistent view.
func (r *Repository) WithFetchExclusion(ctx context.Context, fn func() error) error {
	select {
	case <-r.fetchSem:
		defer func() { r.fetchSem <- struct{}{} }()
		return fn()
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "context cancelled waiting for fetch exclusion")
	}
}

// ConfigureMirror sanitizes and configures a git directory at repoPath as a mirror.
func (r *Repository) ConfigureMirror(ctx context.Context, repoPath string) error {
	if err := resetMirrorMetadata(ctx, repoPath, r.upstreamURL); err != nil {
		return errors.Wrap(err, "reset mirror metadata")
	}
	return r.configureMirror(ctx, repoPath)
}

func (r *Repository) configureMirror(ctx context.Context, repoPath string) error {
	if err := configureMirror(ctx, repoPath, r.config.PackThreads); err != nil {
		return errors.Wrap(err, "configure mirror")
	}
	if r.config.Maintenance {
		if err := registerMaintenance(ctx, repoPath); err != nil {
			return errors.Wrap(err, "register maintenance")
		}
	}
	return nil
}

func resetMirrorMetadata(ctx context.Context, repoPath, upstreamURL string) error {
	configPath := filepath.Join(repoPath, "config")
	info, err := os.Lstat(configPath)
	if err != nil {
		return errors.Wrap(err, "stat mirror config")
	}
	if !info.Mode().IsRegular() {
		return errors.Wrap(errUnsafeMirrorMetadata, "mirror config is not a regular file")
	}
	// Cached metadata can invoke commands; retain only storage features needed to read objects, then rebuild trusted settings.
	configValues, err := mirrorConfigValues(ctx, configPath)
	if err != nil {
		return err
	}
	objectFormat := configValues["extensions.objectformat"]
	if objectFormat != "" && objectFormat != "sha1" && objectFormat != "sha256" {
		return errors.Wrapf(errUnsafeMirrorMetadata, "unsupported mirror object format %q", objectFormat)
	}
	refStorage := configValues["extensions.refstorage"]
	if refStorage != "" && refStorage != "files" && refStorage != "reftable" {
		return errors.Wrapf(errUnsafeMirrorMetadata, "unsupported mirror ref storage %q", refStorage)
	}
	// Cleanup must not resolve through a cached symlink and remove files outside the mirror.
	if err := filepath.WalkDir(repoPath, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 || (!entry.IsDir() && !entry.Type().IsRegular()) {
			return errors.Wrapf(errUnsafeMirrorMetadata, "unsafe mirror entry %s", path)
		}
		return nil
	}); err != nil {
		return errors.Wrap(err, "validate mirror entries")
	}

	repositoryFormat := "0"
	if objectFormat != "" || refStorage != "" {
		repositoryFormat = "1"
	}
	escapedRemoteURL, err := gitConfigValue(upstreamURL)
	if err != nil {
		return err
	}
	config := "[core]\n\trepositoryformatversion = " + repositoryFormat + "\n\tfilemode = true\n\tbare = true\n" +
		"[remote \"origin\"]\n\turl = " + escapedRemoteURL + "\n\tfetch = +refs/*:refs/*\n\tmirror = true\n"
	if objectFormat != "" || refStorage != "" {
		config += "[extensions]\n"
	}
	if objectFormat != "" {
		config += "\tobjectFormat = " + objectFormat + "\n"
	}
	if refStorage != "" {
		config += "\trefStorage = " + refStorage + "\n"
	}
	configFile, err := os.CreateTemp(repoPath, ".cachew-config-*")
	if err != nil {
		return errors.Wrap(err, "create temporary mirror config")
	}
	configTempPath := configFile.Name()
	defer os.Remove(configTempPath) //nolint:errcheck // best-effort cleanup on failure
	if _, err := configFile.WriteString(config); err != nil {
		_ = configFile.Close()
		return errors.Wrap(err, "write temporary mirror config")
	}
	if err := configFile.Close(); err != nil {
		return errors.Wrap(err, "close temporary mirror config")
	}

	// Git interprets these paths as configuration, hooks, or object-store indirection rather than inert cached data.
	for _, path := range []string{
		filepath.Join(repoPath, ".git"),
		filepath.Join(repoPath, ".lfsconfig"),
		filepath.Join(repoPath, "commondir"),
		filepath.Join(repoPath, "config.worktree"),
		filepath.Join(repoPath, "hooks"),
		filepath.Join(repoPath, "index"),
		filepath.Join(repoPath, "objects", "info", "alternates"),
		filepath.Join(repoPath, "objects", "info", "http-alternates"),
		filepath.Join(repoPath, "modules"),
		filepath.Join(repoPath, "worktrees"),
	} {
		if err := os.RemoveAll(path); err != nil {
			return errors.Wrapf(err, "remove unsafe mirror metadata %s", path)
		}
	}
	// #nosec G703 - both paths are created within the validated mirror directory
	if err := os.Rename(configTempPath, configPath); err != nil {
		return errors.Wrap(err, "replace mirror config")
	}
	return nil
}

func gitConfigValue(value string) (string, error) {
	if strings.ContainsAny(value, "\x00\r\n") {
		return "", errors.New("mirror origin contains a control character")
	}
	value = strings.ReplaceAll(strings.ReplaceAll(value, `\`, `\\`), `"`, `\"`)
	return `"` + value + `"`, nil
}

func mirrorConfigValues(ctx context.Context, configPath string) (map[string]string, error) {
	cmd := exec.CommandContext(ctx, "git", "config", "--file", configPath, "--no-includes", "--null", "--list") // #nosec G204
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, errors.Wrapf(err, "read mirror config: %s", string(output))
	}
	values := map[string]string{}
	for entry := range strings.SplitSeq(string(output), "\x00") {
		key, value, ok := strings.Cut(entry, "\n")
		if ok {
			values[strings.ToLower(key)] = value
		}
	}
	return values, nil
}

// MarkReady transitions the repository to StateReady, so requests are served from the local mirror.
func (r *Repository) MarkReady() {
	r.mu.Lock()
	r.state = StateReady
	r.mu.Unlock()
	r.setLastFetch(time.Now())
}

// Clone starts one mirror clone. Other callers wait for the result.
func (r *Repository) Clone(ctx context.Context) error {
	return r.clone(ctx, 0)
}

// CloneWithWaitTimeout limits how long a caller waits for another clone.
//
// The limit does not apply to the caller that starts the clone.
func (r *Repository) CloneWithWaitTimeout(ctx context.Context, waitTimeout time.Duration) error {
	return r.clone(ctx, waitTimeout)
}

func (r *Repository) clone(ctx context.Context, waitTimeout time.Duration) error {
	if r.TryStartCloning() {
		return r.CloneClaimed(ctx)
	}
	if waitTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, waitTimeout)
		defer cancel()
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		switch r.State() {
		case StateReady:
			return nil
		case StateEmpty:
			return errors.New("repository clone did not complete")
		case StateCloning:
		}
		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "wait for repository clone")
		case <-ticker.C:
		}
	}
}

// CloneClaimed requires the caller to acquire ownership with TryStartCloning first.
func (r *Repository) CloneClaimed(ctx context.Context) error {
	r.mu.Lock()
	if r.state == StateReady {
		r.mu.Unlock()
		return nil
	}
	if r.state != StateCloning {
		r.mu.Unlock()
		return errors.New("repository clone was not claimed")
	}
	r.mu.Unlock()

	err := r.executeClone(ctx)

	r.mu.Lock()
	if err != nil {
		r.state = StateEmpty
		r.mu.Unlock()
		return err
	}

	r.state = StateReady
	r.mu.Unlock()
	r.setLastFetch(time.Now())
	return nil
}

// mirrorConfigSettings returns git config pairs applied to mirror clones to optimise upload-pack serving.
func mirrorConfigSettings(packThreads int) [][2]string {
	const enabled = "true"
	return [][2]string{
		// Protocol
		{"protocol.version", "2"},
		{"uploadpack.allowFilter", enabled},
		{"uploadpack.allowAnySHA1InWant", enabled},
		// Bitmaps
		{"repack.writeBitmaps", enabled},
		{"pack.useBitmaps", enabled},
		{"pack.useBitmapBoundaryTraversal", enabled},
		// Commit graph
		{"core.commitGraph", enabled},
		{"gc.writeCommitGraph", enabled},
		{"fetch.writeCommitGraph", enabled},
		// Multi-pack-index
		{"core.multiPackIndex", enabled},
		// Keep fetched objects as packs
		{"transfer.unpackLimit", "1"},
		{"fetch.unpackLimit", "1"},
		// Disable auto GC. gc.auto stops git gc; maintenance.auto stops the
		// detached "git maintenance run --auto" that git 2.51+ fires after a
		// fetch, whose geometric-repack task gc.auto does not gate. Left on, it
		// repacks concurrently with our own repack and prune, and whichever
		// process loses the race dies on the other's half-written temp pack.
		// git maintenance register sets the same key for the same reason.
		{"gc.auto", "0"},
		{"maintenance.auto", "false"},
		// Pack performance
		{"pack.threads", strconv.Itoa(packThreads)},
		{"pack.deltaCacheSize", "512m"},
		{"pack.windowMemory", "1g"},
		// LFS fetches are I/O-bound; the git-lfs default of 8 is too low.
		//
		// git-lfs/git-lfs#6241 (unreleased) raises the default to 3×NCPU.
		{"lfs.concurrenttransfers", "100"},
	}
}

func registerMaintenance(ctx context.Context, repoPath string) error {
	// #nosec G204 - repoPath is controlled by us
	cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "config", "maintenance.strategy", "incremental")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "set maintenance.strategy: %s", string(output))
	}
	// #nosec G204 - repoPath is controlled by us
	cmd = exec.CommandContext(ctx, "git", "-C", repoPath, "maintenance", "register")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "maintenance register: %s", string(output))
	}
	return nil
}

func startMaintenance(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, "git", "maintenance", "start")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "maintenance start: %s", string(output))
	}
	return nil
}

func configureMirror(ctx context.Context, repoPath string, packThreads int) error {
	for _, kv := range mirrorConfigSettings(packThreads) {
		// #nosec G204 - repoPath and config values are controlled by us
		cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "config", kv[0], kv[1])
		output, err := cmd.CombinedOutput()
		if err != nil {
			return errors.Wrapf(err, "configure %s: %s", kv[0], string(output))
		}
	}
	return nil
}

func (r *Repository) executeClone(ctx context.Context) error {
	parentDir := filepath.Dir(r.path)
	if err := os.MkdirAll(parentDir, 0o750); err != nil {
		return errors.Wrap(err, "create clone directory")
	}

	tmpDir, err := os.MkdirTemp(parentDir, cloneTempPrefix+"*")
	if err != nil {
		return errors.Wrap(err, "create temp clone directory")
	}
	defer os.RemoveAll(tmpDir) //nolint:errcheck // best-effort cleanup on failure

	// Clone into a known subdirectory of tmpDir so it can be renamed atomically afterwards.
	cloneDest := filepath.Join(tmpDir, "repo")

	cloneCtx, cancel := context.WithTimeout(ctx, r.config.CloneTimeout)
	defer cancel()

	config := DefaultGitTuningConfig()
	// lowSpeedLimit is intentionally omitted; cloneTimeout is the overall safety net instead.
	//
	// Server-side pack computation for large initial clones can run for minutes at near-zero transfer rate.
	// #nosec G204 - r.upstreamURL and cloneDest are controlled by us
	args := []string{
		"clone", "--mirror",
		"-c", "http.postBuffer=" + strconv.Itoa(config.PostBuffer),
		r.upstreamURL, cloneDest,
	}

	cmd, err := r.GitCommand(cloneCtx, args...)
	if err != nil {
		return errors.Wrap(err, "create git command")
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return errors.Wrapf(err, "git clone --mirror: %s", string(output))
	}
	recordReceivedPacks(ctx, nil, packFileSizes(cloneDest))

	if err := r.ConfigureMirror(ctx, cloneDest); err != nil {
		return errors.WithStack(err)
	}

	if err := os.Rename(cloneDest, r.path); err != nil {
		return errors.Wrap(err, "move clone into place")
	}
	return nil
}

// Fetch fetches from upstream with Config.FetchTimeout.
//
// If another fetch holds the semaphore and completes first, Fetch returns nil without fetching again.
func (r *Repository) Fetch(ctx context.Context) error {
	return r.FetchWithTimeout(ctx, r.config.FetchTimeout)
}

// FetchWithTimeout fetches from upstream with a configurable timeout.
//
// Use it for catch-up fetches after snapshot restore, where the delta may need longer than Config.FetchTimeout.
func (r *Repository) FetchWithTimeout(ctx context.Context, timeout time.Duration) error {
	_, err := r.fetchInternal(ctx, timeout, true, fetchCoalesceSuccess)
	return err
}

// FetchCoalescing fetches from upstream, coalescing with a concurrent semaphore
// holder rather than issuing a redundant network call. The attempted flag
// reports whether this call ran a git fetch itself (true, whether or not it
// succeeded) or piggy-backed on another holder's work (false), so a caller can
// tell a failed fetch from a coalesce wait that timed out without ever
// contacting upstream. Callers that need a guaranteed fetch should fall back to
// FetchVerified only when attempted is false.
func (r *Repository) FetchCoalescing(ctx context.Context) (attempted bool, err error) {
	return r.fetchInternal(ctx, r.config.FetchTimeout, true, fetchCoalesceAny)
}

// FetchLenient fetches from upstream with the given timeout but without the low-speed transfer check.
//
// Post-restore catch-up deltas can stall at near-zero transfer rate for minutes while GitHub computes the pack,
// the same reason executeClone omits lowSpeedLimit.
func (r *Repository) FetchLenient(ctx context.Context, timeout time.Duration) error {
	_, err := r.fetchInternal(ctx, timeout, false, fetchCoalesceSuccess)
	return err
}

// FetchVerified fetches from upstream, waiting for the fetch semaphore if another operation holds it.
//
// Unlike Fetch, it never coalesces with the semaphore holder, which may not be fetching (e.g. WithFetchExclusion)
// or may fail, so a nil return guarantees this call ran a successful git fetch.
func (r *Repository) FetchVerified(ctx context.Context) error {
	_, err := r.fetchInternal(ctx, r.config.FetchTimeout, true, fetchNoCoalescing)
	return err
}

// FetchVerifiedIfAbsent waits for the fetch semaphore and runs a git fetch only
// when oids are still missing. If a concurrent fetch already brought the objects
// in while this call waited, or the wait itself was cut short, it returns
// attempted=false without hitting upstream.
func (r *Repository) FetchVerifiedIfAbsent(ctx context.Context, oids []string) (attempted bool, err error) {
	select {
	case <-r.fetchSem:
		defer func() { r.fetchSem <- struct{}{} }()
	case <-ctx.Done():
		return false, errors.Wrap(ctx.Err(), "context cancelled before acquiring fetch semaphore")
	}

	missing, err := r.MissingObjects(ctx, oids)
	if err != nil {
		return false, err
	}
	if len(missing) == 0 {
		return false, nil
	}

	fetchCtx, cancel := context.WithTimeout(ctx, r.config.FetchTimeout)
	defer cancel()
	return true, r.executeFetch(fetchCtx, true)
}

type fetchCoalescing uint8

const (
	fetchNoCoalescing fetchCoalescing = iota
	fetchCoalesceSuccess
	fetchCoalesceAny
)

// fetchInternal returns attempted=true when this call ran the git fetch itself,
// whether or not the fetch succeeded, and attempted=false when it never reached
// upstream: a coalescing caller piggy-backed on another semaphore holder, or the
// context ended while waiting for the semaphore.
func (r *Repository) fetchInternal(ctx context.Context, timeout time.Duration, enforceSpeedLimit bool, coalesce fetchCoalescing) (attempted bool, err error) {
	lastFetch := r.LastFetch()
	select {
	case <-r.fetchSem:
		defer func() {
			r.fetchSem <- struct{}{}
		}()
	case <-ctx.Done():
		return false, errors.Wrap(ctx.Err(), "context cancelled before acquiring fetch semaphore")
	default:
		select {
		case <-r.fetchSem:
			defer func() {
				r.fetchSem <- struct{}{}
			}()
			if coalesce == fetchCoalesceAny || coalesce == fetchCoalesceSuccess && r.LastFetch().After(lastFetch) {
				return false, nil
			}
		case <-ctx.Done():
			return false, errors.Wrap(ctx.Err(), "context cancelled before acquiring fetch semaphore")
		}
	}

	fetchCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return true, r.executeFetch(fetchCtx, enforceSpeedLimit)
}

// executeFetch runs git fetch against upstream. The caller must hold fetchSem.
func (r *Repository) executeFetch(ctx context.Context, enforceSpeedLimit bool) error {
	// Marks the whole call, not just the subprocess. Kept separate from
	// fetchSem, which non-fetch operations also hold.
	r.fetchActive.Store(true)
	defer r.fetchActive.Store(false)

	// Record the attempt before the network call so a failure or timeout still
	// trips NeedsFetch's cooldown and serial requests do not each pay a full
	// IncrementalFetchTimeout / FetchTimeout during an upstream outage.
	r.metaMu.Lock()
	r.lastFetchAttempt = time.Now()
	r.metaMu.Unlock()

	packsBefore := packFileSizes(r.path)
	for attempt := 1; ; attempt++ {
		output, err := r.runFetch(ctx, enforceSpeedLimit)
		if err == nil {
			break
		}
		// git aborted a transfer that stayed below the low-speed limit. A fresh
		// connection can be routed over a faster link, so retry while the fetch
		// deadline allows; the partial pack is discarded either way.
		if enforceSpeedLimit && isLowSpeedAbort(output) && ctx.Err() == nil {
			logging.FromContext(ctx).WarnContext(ctx, "Upstream fetch too slow, retrying on a new connection",
				"upstream", r.upstreamURL, "attempt", attempt, "min_bytes_per_second", r.config.FetchLowSpeedLimit,
				"window", r.config.FetchLowSpeedTime)
			continue
		}
		// A fetch is the command whose deadline actually fires in production,
		// and it is killed mid ref update: without this, one slow upstream
		// leaves a packed-refs.lock or a loose ref lock that makes every later
		// fetch fail to update the refs it just downloaded. Safe here because
		// the caller holds fetchSem and prune holds it too, so no other writer
		// in this process can own these locks; the out-of-process case is
		// [Repository.clearStaleLocks]'s to refuse.
		r.clearStaleLocks(ctx, "fetch", r.refUpdateLockPaths())
		r.recordFetchOutcome(false)
		return errors.Wrapf(err, "git fetch: %s", string(output))
	}

	r.recordFetchOutcome(true)
	recordReceivedPacks(ctx, packsBefore, packFileSizes(r.path))
	r.metaMu.Lock()
	// Drop any cached ref-staleness verdict so the next check reopens instead of
	// serving a stale "behind" result for the rest of the interval. This also
	// clears a cached failure, since upstream is now known reachable.
	r.invalidateRefCheckLocked()
	r.metaMu.Unlock()
	return nil
}

// runFetch runs one git fetch subprocess and returns its combined output.
func (r *Repository) runFetch(ctx context.Context, enforceSpeedLimit bool) ([]byte, error) {
	args := []string{
		"-C", r.path,
		"-c", "http.postBuffer=" + strconv.Itoa(DefaultGitTuningConfig().PostBuffer),
	}
	if enforceSpeedLimit {
		args = append(args,
			"-c", "http.lowSpeedLimit="+strconv.Itoa(r.config.FetchLowSpeedLimit),
			"-c", "http.lowSpeedTime="+strconv.Itoa(int(r.config.FetchLowSpeedTime.Seconds())),
		)
	}
	args = append(args, "fetch", "--prune", "--prune-tags")

	cmd, err := r.GitCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "create git command")
	}
	// Run git in its own process group so the whole tree can be killed.
	//
	// Children like git-remote-https inherit the stdout/stderr pipes and would otherwise block CombinedOutput.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	return output, errors.WithStack(err)
}

// isLowSpeedAbort reports whether git's output shows curl aborting a transfer
// that stayed below http.lowSpeedLimit for http.lowSpeedTime. curl reports it
// as error 28, which it also uses for other timeouts, so the message that
// names the low-speed check is what identifies it.
func isLowSpeedAbort(output []byte) bool {
	return bytes.Contains(output, []byte("Operation too slow"))
}

// recordFetchOutcome updates the fetch bookkeeping that drives background
// backoff. Consecutive failures accumulate so BackgroundFetchBackoff can
// lengthen the retry interval; success resets to the normal cadence.
func (r *Repository) recordFetchOutcome(success bool) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	r.lastFetchAttempt = time.Now()
	if !success {
		r.fetchFailures++
		return
	}
	r.fetchFailures = 0
	r.lastFetch = time.Now()
}

// EnsureRefsUpToDate checks whether the local mirror's refs match upstream.
// If refs are stale it returns NeedsFetch=true so the caller can schedule a
// background fetch via the job scheduler, rather than fetching synchronously
// on the request path.
//
// Concurrent callers share one check: the first runs the ls-remote while later
// callers wait on refCheckInFlight and reuse its outcome. Without this, a burst
// of requests landing in the same window would each issue their own ls-remote
// against upstream.
//
// prefixes limits the verdict to branches whose names start with one of them,
// as a protocol v2 ls-refs request does with its ref-prefix lines; with none,
// any branch behind upstream makes the mirror stale. Scoping matters for repos
// whose branches move faster than a fetch completes: one client's ref can be
// current while some other branch is always behind.
func (r *Repository) EnsureRefsUpToDate(ctx context.Context, prefixes ...string) (needsFetch bool, err error) {
	r.metaMu.Lock()
	if r.refCheckValid && time.Since(r.lastRefCheck) < r.config.RefCheckInterval {
		stale, checkErr := anyRefMatches(r.refCheckBehind, prefixes), r.refCheckErr
		r.metaMu.Unlock()
		return stale, checkErr
	}
	// A failed check is cached for a short backoff window so that during an
	// upstream outage serial requests do not each run their own ls-remote and wait
	// out LsRemoteTimeout. The window is a fraction of RefCheckInterval so
	// recovery is still noticed promptly, and it is keyed off the failure
	// timestamp rather than refCheckValid so a check in flight is never mistaken
	// for a completed one.
	if r.refCheckErr != nil && time.Since(r.refCheckErrAt) < r.refCheckFailureBackoff() {
		checkErr := r.refCheckErr
		r.metaMu.Unlock()
		return false, checkErr
	}
	if r.refCheckInFlight != nil {
		ch := r.refCheckInFlight
		r.metaMu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return false, errors.Wrap(ctx.Err(), "context cancelled waiting for in-flight ref check")
		}
		r.metaMu.Lock()
		stale, checkErr := anyRefMatches(r.refCheckBehind, prefixes), r.refCheckErr
		r.metaMu.Unlock()
		return stale, checkErr
	}
	// Record the check time to rate-limit re-entry after a successful check, but
	// do NOT set refCheckValid=true until the ls-remote succeeds. Otherwise
	// concurrent callers read a cached "refs up to date" result while the check
	// is still in flight and skip a fetch they needed.
	r.lastRefCheck = time.Now()
	r.refCheckInFlight = make(chan struct{})
	inFlight := r.refCheckInFlight
	r.metaMu.Unlock()

	defer func() {
		r.metaMu.Lock()
		close(inFlight)
		r.refCheckInFlight = nil
		r.metaMu.Unlock()
	}()

	// Detach from the caller's context so a disconnecting client cannot fail every
	// waiter with a cancellation error. runRefCheck applies LsRemoteTimeout
	// internally.
	behind, err := r.runRefCheck(context.WithoutCancel(ctx))
	return anyRefMatches(behind, prefixes), err
}

// anyRefMatches reports whether any of refs starts with one of prefixes, or
// whether refs is non-empty when there are no prefixes.
func anyRefMatches(refs, prefixes []string) bool {
	if len(prefixes) == 0 {
		return len(refs) > 0
	}
	for _, ref := range refs {
		for _, prefix := range prefixes {
			if strings.HasPrefix(ref, prefix) {
				return true
			}
		}
	}
	return false
}

// refCheckFailureBackoff is how long a failed ref check is cached before another
// caller may retry it. It is a fraction of RefCheckInterval: long enough to
// collapse a burst of serial requests during an upstream outage, short enough
// that recovery is picked up quickly.
func (r *Repository) refCheckFailureBackoff() time.Duration {
	return r.config.RefCheckInterval / 4
}

// invalidateRefCheckLocked drops any cached ref-check verdict, including a
// cached failure, so the next check reopens. The caller must hold r.metaMu.
func (r *Repository) invalidateRefCheckLocked() {
	r.refCheckValid = false
	r.refCheckErr = nil
	r.refCheckErrAt = time.Time{}
}

// runRefCheck performs the ls-remote comparison for the caller that started the
// check, records the outcome for callers waiting on it, and returns the branches
// that are behind upstream.
func (r *Repository) runRefCheck(ctx context.Context) ([]string, error) {
	// Bound the whole check, not just the ls-remote: GetLocalRefs holds the
	// repository read lock across a for-each-ref subprocess, so a hang there
	// would otherwise wedge the refCheckInFlight singleflight slot forever.
	ctx, cancel := context.WithTimeout(ctx, r.config.LsRemoteTimeout)
	defer cancel()

	r.metaMu.Lock()
	lastFetchBefore := r.lastFetch
	r.metaMu.Unlock()

	record := func(valid bool, behind []string, err error) {
		r.metaMu.Lock()
		// A fetch that landed while this check was in flight already invalidated
		// the cache; do not overwrite that with a pre-fetch verdict.
		if r.lastFetch.After(lastFetchBefore) {
			r.metaMu.Unlock()
			return
		}
		r.refCheckValid = valid
		r.refCheckBehind = behind
		r.refCheckErr = err
		if err != nil {
			r.refCheckErrAt = time.Now()
		} else {
			r.refCheckErrAt = time.Time{}
		}
		r.metaMu.Unlock()
	}

	localRefs, err := r.GetLocalRefs(ctx)
	if err != nil {
		err = errors.Wrap(err, "get local refs")
		record(false, nil, err)
		return nil, err
	}

	upstreamRefs, err := r.GetUpstreamRefs(ctx)
	if err != nil {
		err = errors.Wrap(err, "get upstream refs")
		record(false, nil, err)
		return nil, err
	}

	// Cache the result under RefCheckInterval so serial requests skip the
	// ls-remote round trip; a successful fetch clears it so the next check
	// reopens.
	behind := behindBranches(localRefs, upstreamRefs)
	record(true, behind, nil)
	return behind, nil
}

// behindBranches returns the refs/heads/* names upstream has at a SHA the
// mirror does not, including branches the mirror lacks.
func behindBranches(localRefs, upstreamRefs map[string]string) []string {
	var behind []string
	for ref, upstreamSHA := range upstreamRefs {
		if !strings.HasPrefix(ref, "refs/heads/") || strings.HasSuffix(ref, "^{}") {
			continue
		}
		if localSHA, exists := localRefs[ref]; !exists || localSHA != upstreamSHA {
			behind = append(behind, ref)
		}
	}
	return behind
}

func (r *Repository) behindUpstream(
	ctx context.Context, localRefs map[string]string, compared func(ref string) bool,
) (bool, error) {
	lsCtx, cancel := context.WithTimeout(ctx, r.config.LsRemoteTimeout)
	defer cancel()
	upstreamRefs, err := r.GetUpstreamRefs(lsCtx)
	if err != nil {
		return false, errors.Wrap(err, "get upstream refs")
	}
	for ref, upstreamSHA := range upstreamRefs {
		if strings.HasSuffix(ref, "^{}") || !compared(ref) {
			continue
		}
		if localSHA, exists := localRefs[ref]; !exists || localSHA != upstreamSHA {
			return true, nil
		}
	}
	return false, nil
}

// EnsureRefs makes the mirror satisfy the caller's refs and commits.
//
// It fetches at most once, and only when upstream has something the mirror lacks.
func (r *Repository) EnsureRefs(
	ctx context.Context, refs map[string]string, commits []string,
) (resolved map[string]string, missingCommits []string, fetched bool, err error) {
	localRefs, err := r.GetLocalRefs(ctx)
	if err != nil {
		return nil, nil, false, errors.Wrap(err, "get local refs")
	}
	entries, missingCommits := r.unsatisfied(ctx, localRefs, refs, commits)

	needsFetch, err := r.ensureNeedsFetch(ctx, localRefs, refs, entries)
	if err != nil {
		return nil, nil, false, err
	}
	if !needsFetch {
		return resolvedRefs(localRefs, refs), missingCommits, false, nil
	}

	if err := r.FetchWithTimeout(ctx, r.config.FetchTimeout); err != nil {
		return nil, nil, false, errors.Wrap(err, "fetch upstream")
	}

	// Invalidate the cached ref-check so the transparent path also re-evaluates after this forced fetch.
	r.metaMu.Lock()
	r.invalidateRefCheckLocked()
	r.metaMu.Unlock()

	localRefs, err = r.GetLocalRefs(ctx)
	if err != nil {
		return nil, nil, true, errors.Wrap(err, "get local refs after fetch")
	}
	entries, missingCommits = r.unsatisfied(ctx, localRefs, refs, commits)
	r.rememberUnsatisfiable(entries)
	return resolvedRefs(localRefs, refs), missingCommits, true, nil
}

func (r *Repository) ensureNeedsFetch(
	ctx context.Context, localRefs, refs map[string]string, entries []string,
) (bool, error) {
	if pending := r.notKnownUnsatisfiable(entries); len(pending) > 0 {
		behind, err := r.behindUpstream(ctx, localRefs, func(ref string) bool { return strings.HasPrefix(ref, "refs/") })
		if err != nil || behind {
			return behind, err
		}
		r.rememberUnsatisfiable(pending)
		return false, nil
	}
	branches, others := wantsCurrent(localRefs, refs)
	if len(others) > 0 {
		behind, err := r.behindUpstream(ctx, localRefs, func(ref string) bool { return others[ref] })
		if err != nil || behind {
			return behind, err
		}
	}
	if !branches {
		return false, nil
	}
	needsFetch, err := r.EnsureRefsUpToDate(ctx)
	return needsFetch, errors.Wrap(err, "check upstream refs")
}

func wantsCurrent(localRefs, refs map[string]string) (branches bool, others map[string]bool) {
	others = map[string]bool{}
	for ref, wantSHA := range refs {
		if _, ok := localRefs[ref]; !ok || wantSHA != "" {
			continue
		}
		// HEAD follows a branch, so the cached branch check covers it.
		if ref == "HEAD" || isBranch(ref) {
			branches = true
		} else {
			others[ref] = true
		}
	}
	return branches, others
}

func isBranch(ref string) bool {
	return strings.HasPrefix(ref, "refs/heads/")
}

func (r *Repository) unsatisfied(
	ctx context.Context, localRefs, refs map[string]string, commits []string,
) (entries, missingCommits []string) {
	for ref, wantSHA := range refs {
		if !r.refSatisfied(ctx, localRefs, ref, wantSHA) {
			entries = append(entries, "ref "+ref+" "+wantSHA)
		}
	}
	missingCommits = r.missingCommitsLocked(ctx, commits)
	for _, sha := range missingCommits {
		entries = append(entries, "commit "+sha)
	}
	return entries, missingCommits
}

func (r *Repository) refSatisfied(ctx context.Context, localRefs map[string]string, ref, wantSHA string) bool {
	localSHA, ok := localRefs[ref]
	if !ok {
		return false
	}
	if wantSHA == "" || localSHA == wantSHA {
		return true
	}
	// wantSHA comes from the request; anything but hex could be read as a git option.
	if strings.Trim(wantSHA, "0123456789abcdef") != "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	// #nosec G204 - r.path is controlled by us, localSHA comes from git and wantSHA is hex
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "merge-base", "--is-ancestor", wantSHA, localSHA)
	return cmd.Run() == nil
}

func (r *Repository) notKnownUnsatisfiable(entries []string) []string {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	var pending []string
	for _, entry := range entries {
		if checked, ok := r.unsatisfiable[entry]; !ok || time.Since(checked) >= r.config.RefCheckInterval {
			pending = append(pending, entry)
		}
	}
	return pending
}

func (r *Repository) rememberUnsatisfiable(entries []string) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.unsatisfiable == nil {
		r.unsatisfiable = map[string]time.Time{}
	}
	maps.DeleteFunc(r.unsatisfiable, func(_ string, checked time.Time) bool {
		return time.Since(checked) >= r.config.RefCheckInterval
	})
	now := time.Now()
	for _, entry := range entries {
		r.unsatisfiable[entry] = now
	}
}

// missingCommitsLocked returns the commits that are absent from the local object database.
//
// It takes the repository's read lock to stay consistent with concurrent fetches.
func (r *Repository) missingCommitsLocked(ctx context.Context, commits []string) []string { //nolint:privatedoc // documents a locking requirement
	if len(commits) == 0 {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var missing []string
	for _, sha := range commits {
		if sha == "" {
			continue
		}
		// Callers pass client-supplied strings here, so anything that is not an
		// object name is reported missing without forking git: that both keeps
		// arbitrary revisions (and revision syntax such as "HEAD^{/regex}" or
		// ":/text") out of the argument list and denies a caller a free existence
		// oracle over the whole revision namespace.
		if !objectNameRe.MatchString(sha) {
			missing = append(missing, sha)
			continue
		}
		// #nosec G204 - r.path is ours and sha is a validated object name
		cmd := exec.CommandContext(ctx, "git", "-C", r.path, "cat-file", "-e", "--end-of-options", sha)
		if err := cmd.Run(); err != nil {
			missing = append(missing, sha)
		}
	}
	return missing
}

// objectNameRe matches the object names git prints: 40 hex digits for SHA-1
// repositories, 64 for SHA-256 ones.
var objectNameRe = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func resolvedRefs(localRefs, expect map[string]string) map[string]string {
	if len(expect) == 0 {
		return nil
	}
	out := make(map[string]string, len(expect))
	for ref := range expect {
		out[ref] = localRefs[ref]
	}
	return out
}

// GetLocalRefs returns the SHA of every local mirror ref, including HEAD, matching GetUpstreamRefs.
func (r *Repository) GetLocalRefs(ctx context.Context) (map[string]string, error) {
	var output []byte
	var err error

	r.mu.RLock()
	// #nosec G204 - r.path is controlled by us
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "show-ref", "--head")
	output, err = cmd.CombinedOutput()
	r.mu.RUnlock()

	// show-ref exits 1 with no output when the repository has no refs.
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && exitErr.ExitCode() == 1 && len(output) == 0 {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, errors.Wrapf(err, "git show-ref: %s", output)
	}

	return ParseGitRefs(output), nil
}

// GetUpstreamRefs runs git ls-remote against upstream and returns a map of ref name to SHA.
func (r *Repository) GetUpstreamRefs(ctx context.Context) (map[string]string, error) {
	r.lsRemoteRuns.Add(1)
	// #nosec G204 - r.upstreamURL is controlled by us
	cmd, err := r.GitCommand(ctx, "ls-remote", r.upstreamURL)
	if err != nil {
		return nil, errors.Wrap(err, "create git command")
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, errors.Wrap(err, "git ls-remote")
	}

	return ParseGitRefs(output), nil
}

// Repack geometrically merges fragmented packs, which is fast in steady state, and rewrites the MIDX and bitmaps.
//
// A failed repack leaves a duplicate of every repacked object, so the next attempt may run for CloneTimeout. A
// marker file under the mirror root records running or unfinished repacks, surviving a process killed mid-repack.
func (r *Repository) Repack(ctx context.Context) error {
	logger := logging.FromContext(ctx)
	logger.InfoContext(ctx, "Geometric repack started", "upstream", r.upstreamURL)

	packDir := filepath.Join(r.path, "objects", "pack")
	// Temp packs older than the longest git timeout belong to killed processes, not a concurrent fetch.
	maxAge := max(r.config.CloneTimeout, r.config.FetchTimeout, r.config.RepackTimeout)
	if err := removeStaleTempPacks(packDir, time.Now().Add(-maxAge)); err != nil {
		return err
	}

	timeout := r.config.RepackTimeout
	if r.RepackPending() && r.config.CloneTimeout > timeout {
		timeout = r.config.CloneTimeout
		logger.WarnContext(ctx, "Extending repack timeout after unfinished repack", "upstream", r.upstreamURL,
			"timeout", timeout)
	}
	markerPath, err := r.repackMarkerPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(markerPath), 0o750); err != nil {
		return errors.Wrap(err, "create repack marker directory")
	}
	if err := os.WriteFile(markerPath, nil, 0o600); err != nil {
		return errors.Wrap(err, "write repack marker")
	}
	repackCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// --pack-kept-objects keeps objects held by a concurrent fetch's .keep pack in the new MIDX.
	err = r.runRepack(repackCtx, "-d", "--geometric=2", "--write-midx", "--write-bitmap-index", "--pack-kept-objects")
	if err != nil {
		return err
	}
	if err := os.Remove(markerPath); err != nil {
		return errors.Wrap(err, "remove repack marker")
	}

	logger.InfoContext(ctx, "Geometric repack completed", "upstream", r.upstreamURL)
	return nil
}

// PruneUnreachable reclaims objects that no ref points at any more. Those are
// what git fetch --prune leaves behind: it deletes the ref, which makes the
// objects unreachable, but never removes the objects themselves.
//
// A plain git prune would reclaim nothing. Mirrors set transfer.unpackLimit=1
// so fetched objects always land in a pack, and prune only deletes loose
// objects; dropping a packed one takes a repack that leaves it out. That is why
// this repacks rather than reusing the --geometric roll-up [Repository.Repack]
// uses, which combines packs wholesale and so carries unreachable objects
// forward indefinitely. The cost is that every pack is rewritten, making this
// far more expensive than the geometric repack.
//
// git dates an object by when it was written, never by when it stopped being
// reachable: a packed object inherits the mtime of the pack holding it. Handing
// --expire that date directly cannot express a grace period, because a commit
// written months ago and orphaned by a force-push a second later already reads
// as ancient. Somebody has to record the missing timestamp.
//
// A cruft pack is the closest git gets. It is an ordinary pack plus a .mtimes
// sidecar giving a per-object time, and once an object is in one that time is
// preserved by every later cruft repack, so the clock keeps running across
// prunes and --cruft-expiration deletes the object when the window elapses.
//
// The timestamp an object gets on the way in, though, is the mtime of the pack
// it came out of. So prune-grace means time since the object was last packed,
// not time since it stopped being reachable, and an object written long ago and
// orphaned a second later is reclaimed by the first prune that sees it. That is
// a deliberate limit, not an oversight, and it is what keeps this affordable:
// the only way to make git record the timestamp we actually want is to loosen
// every unreachable object so its mtime can be stamped, and a loose object is
// zlib-compressed on its own with no delta against its neighbours. Measured on a
// mirror whose whole history had just been orphaned, quarantining that way took
// the object store from 108 KiB to 2564 KiB where the cruft pack held the same
// objects in 144 KiB: a prune that grows the repository 23x instead of shrinking
// it. A mirror carrying a few hundred thousand unreachable objects, which is
// what upstream PR-branch churn produces, cannot pay that, and the objects the
// shortfall applies to are not that churn -- those were fetched recently and so
// sit in recent packs.
//
// What the window still buys is the thing that matters: upload-pack serves the
// mirror without a lock (mirrors set uploadpack.allowAnySHA1InWant, so
// unreachable objects are serveable), and an in-flight fetch measured in minutes
// must not have an object deleted underneath it because a force-push landed. A
// zero grace dates the cutoff at now and reclaims everything unreachable.
//
// git prune still runs. Nothing here loosens objects any more, but a mirror
// pruned by an earlier build is still carrying the loose set that build made,
// with the quarantine stamps it wrote, and only git prune will clear it.
//
// Packing refs is the last thing git gc does that still applies here. Nothing
// else in cachew ever does it, so loose refs accumulate one file per ref until
// some unrelated fetch happens to rewrite packed-refs. Reflogs, the other thing
// gc expires, do not exist in these mirrors: they are bare and never set
// core.logAllRefUpdates, so no reflog can pin an unreachable object.
//
// Not every call expires. A repack that applies --cruft-expiration has to read
// and rewrite every existing cruft pack to do it, so its cost tracks the whole
// unreachable set rather than the churn since the last prune, and on a mirror
// carrying hundreds of thousands of unreachable objects that is the dominant
// cost of the job. Where max-cruft-size-mb and prune-expire-interval are both
// set, most calls therefore run a repack that only combines the cruft packs
// below that size and deletes nothing, and the expiring repack runs once per
// prune-expire-interval. Deletion is late by up to that interval as a result,
// which is the tradeoff both settings document. Neither set means every call
// expires, which is what a deployment that has not opted in keeps getting.
//
// Holds the fetch exclusion throughout, because a fetch writes objects before
// it writes the refs that make them reachable, and a prune overlapping that
// window would see those objects as garbage. A prune therefore blocks fetches
// and snapshots on the repository until it finishes, which is why
// prune-interval is meant to be much longer than fetch-interval.
//
// Returns the bytes the prune returned to the volume. Both measurements are
// taken under the exclusion, so a concurrent fetch cannot grow the mirror
// between them and hide the reclamation. It is a walk of the mirror directory
// because the object count git reports says nothing about the bytes those
// objects occupied. Best-effort: a failed walk costs the number, not the prune.
//
// It is a net delta of the whole directory, so it can legitimately come back
// NEGATIVE: the same repack writes a multi-pack-index and its bitmap, and on a
// mirror that has never had them the pair is tens of kilobytes of new files
// that can exceed what the prune actually reclaimed. Observed on a real mirror
// set as 16 of 55 first prunes reporting a small negative. It is a first-prune
// artifact — later prunes rewrite those files rather than create them — and the
// caller drops non-positive values rather than adding them to the reclaimed
// counter, so a negative here understates reclamation but never corrupts it.
func (r *Repository) PruneUnreachable(ctx context.Context) (int64, error) {
	var reclaimed int64
	err := r.WithFetchExclusion(ctx, func() error {
		before, sizeErr := dirSizeBytes(r.path)
		if sizeErr != nil {
			before = 0
		}

		// One budget for every command: the repack dominates, and the rest have
		// nothing to do if it did not finish.
		pruneCtx, cancel := context.WithTimeout(ctx, r.config.PruneTimeout)
		defer cancel()

		// Measured after the wait for the exclusion, so the window is grace
		// from when the prune runs rather than from when it was queued.
		cutoff := time.Now().Add(-max(r.config.PruneGrace, 0)).Format(time.RFC3339)

		// The loose prune and packRefs below stay on every tick either way:
		// they cost the same whichever repack ran, and holding the deletion of
		// loose objects back to the expiring cadence would buy nothing.
		if err := r.removeStaleTempPacks(); err != nil {
			return err
		}
		expire := r.cruftExpireDue()
		if err := r.runRepack(pruneCtx, pruneRepackArgs(cutoff, r.config.MaxCruftSizeMB, expire)...); err != nil {
			return err
		}
		if expire {
			r.mu.Lock()
			r.lastCruftExpireAt = time.Now()
			r.mu.Unlock()
		}

		if err := r.runGit(pruneCtx, "prune", "--expire="+cutoff); err != nil {
			return err
		}
		if err := r.packRefs(pruneCtx); err != nil {
			return err
		}
		// Inside the same exclusion that just deleted the objects: the graph has
		// to be rebuilt after the objects go, and doing it here leaves no window
		// where a concurrent read can see the graph naming what the prune removed.
		if err := r.rewriteCommitGraphLocked(pruneCtx); err != nil {
			return err
		}

		if before > 0 {
			if after, afterErr := dirSizeBytes(r.path); afterErr == nil {
				reclaimed = before - after
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reclaimed, nil
}

// removeStaleTempPacks deletes the temporary files a killed git fetch or repack
// leaves in objects/pack: index-pack writes tmp_* and repack writes .tmp-*.
// git prune removes tmp_* only once they are older than its expiry, and never
// .tmp-*, so a fetch killed at its deadline otherwise leaves up to a whole
// transfer on disk for that long.
//
// Every one of them is stale when this runs. The caller holds the fetch
// exclusion, so no fetch is writing a pack, and the repack job runs on the same
// scheduler queue as the prune, so no repack is either.
func (r *Repository) removeStaleTempPacks() error {
	packRoot, err := os.OpenRoot(filepath.Join(r.path, "objects", "pack"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "open pack directory")
	}
	defer packRoot.Close()
	entries, err := fs.ReadDir(packRoot.FS(), ".")
	if err != nil {
		return errors.Wrap(err, "list pack directory")
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, "tmp_") && !strings.HasPrefix(name, ".tmp-") {
			continue
		}
		if err := packRoot.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.Wrapf(err, "remove stale temporary pack file %s", name)
		}
	}
	return nil
}

// RewriteCommitGraph rewrites the mirror's commit-graph from the commits still
// reachable from refs, which drops any commit whose object a prune has since
// deleted.
//
// A commit-graph is a separate index that names commits by OID without holding
// them. Prune deletes unreachable objects, so a commit-graph written before the
// prune keeps naming commits that no longer exist, and any later read that
// consults it fails with "Could not read <oid>" / "unable to parse commit
// <oid>". The mirror enables core.commitGraph, so it is the index rather than
// the object store that has to be rebuilt. --reachable is what makes this a
// repair: the rewritten graph covers only the object set prune left behind, so
// the dangling entries disappear.
//
// Not a full gc: repacking and re-expiring the object store is the prune job's
// work, and this only has to make the index agree with it.
//
// Runs under the fetch exclusion because it renames commit-graph-chain and its
// graph files, which a concurrent fetch may be writing.
func (r *Repository) RewriteCommitGraph(ctx context.Context) error {
	return r.WithFetchExclusion(ctx, func() error {
		return r.rewriteCommitGraphLocked(ctx)
	})
}

// rewriteCommitGraphLocked rewrites the commit-graph. The caller must already
// hold the fetch exclusion.
func (r *Repository) rewriteCommitGraphLocked(ctx context.Context) error {
	return r.runGit(ctx, "commit-graph", "write", "--reachable", "--split=replace")
}

// cruftExpireDue reports whether this prune is the one that expires unreachable
// objects, rather than only rolling the small cruft packs together.
//
// True unless the deployment has opted into the split by setting both knobs.
// prune-expire-interval alone cannot buy anything: the combining repack saves
// work only by leaving cruft packs that have reached a size alone, and
// max-cruft-size-mb is what sets that size. A repository that has never expired
// in this process is due, so a restart cannot indefinitely postpone deletion.
func (r *Repository) cruftExpireDue() bool {
	if r.config.MaxCruftSizeMB <= 0 || r.config.PruneExpireInterval <= 0 {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return time.Since(r.lastCruftExpireAt) >= r.config.PruneExpireInterval
}

// pruneRepackArgs builds the repack that moves unreachable objects into a cruft
// pack, and, when expire is set, deletes the ones that sat there past the grace
// window.
//
// --cruft already implies -a for the reachable objects, and git rejects it
// alongside -A outright. Either way the unreachable objects reachable only from
// the packs being rewritten end up in a cruft pack rather than loose.
//
// The two branches exist because git will not do both jobs at once.
// --combine-cruft-below-size is what lets a repack leave a mature cruft pack on
// disk instead of reading and rewriting it, and git takes that path only when
// no expiration was asked for (builtin/repack.c consults it under
// cruft_expiration being unset). An expiring repack therefore rewrites every
// existing cruft pack however large the unreachable set has grown, which is the
// cost prune-expire-interval exists to pay less often.
//
// When expiring, maxCruftSizeMB caps the size of each cruft pack the run writes
// and nothing else: git implements it as --max-pack-size for the cruft
// pack-objects. When combining, it is instead the threshold at or above which
// an existing cruft pack is left alone, and the caller only takes this branch
// when it is positive, since combining below zero bytes would rewrite nothing
// and combining below every size would rewrite everything.
func pruneRepackArgs(cutoff string, maxCruftSizeMB int, expire bool) []string {
	if !expire {
		return []string{
			"-d", "--cruft",
			"--combine-cruft-below-size=" + strconv.Itoa(maxCruftSizeMB*bytesPerMB),
			"--write-midx", "--write-bitmap-index",
		}
	}
	args := []string{"-d", "--cruft", "--cruft-expiration=" + cutoff, "--write-midx", "--write-bitmap-index"}
	if maxCruftSizeMB > 0 {
		args = append(args, "--max-cruft-size="+strconv.Itoa(maxCruftSizeMB*bytesPerMB))
	}
	return args
}

// clearStaleLocks removes the lock files a git command would have removed
// itself had it not been killed, and reports which ones it took.
//
// Every git subprocess in this package is started in its own process group and
// cancelled with SIGKILL, so a deadline or a cancelled context takes the
// process out before it can run the atexit handler that releases its locks.
// Git never breaks a stale lock on its own: it retries for a bounded time
// (core.packedRefsTimeout is 1s, core.filesRefLockTimeout 100ms) and then
// fails. One killed command would therefore make every later command that
// needs the same lock fail forever, which for a mirror means fetches that can
// no longer update refs, or repacks that can no longer rebuild the multi-pack
// index.
//
// Safe only because the caller passes the locks its own command takes, and
// only runs while it holds the exclusion that keeps another writer off them:
// fetchSem serialises fetches, and prune holds it across the whole sequence.
// It is not a sweep of the repository.
//
// That reasoning covers this process only, so config.Maintenance disables the
// cleanup outright: it registers the mirror with the scheduled git maintenance
// on the host, whose pack-refs, prefetch and incremental-repack tasks take
// exactly these locks from another process and at a time no exclusion here can
// constrain. A lock held by a live process is indistinguishable from one left
// by a dead one, and unlinking a live one corrupts the run that owns it, which
// is worse than the stalled ref updates this repairs.
func (r *Repository) clearStaleLocks(ctx context.Context, command string, lockPaths []string) {
	if r.config.Maintenance {
		logging.FromContext(ctx).WarnContext(ctx,
			"Left any stale git locks in place because scheduled maintenance may hold them",
			"command", command, "upstream", r.upstreamURL)
		return
	}
	for _, lockPath := range lockPaths {
		if err := os.Remove(lockPath); err != nil {
			continue
		}
		logging.FromContext(ctx).WarnContext(ctx, "Removed a stale git lock left by a failed command",
			"command", command, "lock", lockPath, "upstream", r.upstreamURL)
	}
}

// refUpdateLockPaths lists the locks a command that writes refs can be killed
// holding: the packed-refs lock, the FETCH_HEAD lock, and one per loose ref
// that was mid-update. Existence is not checked, because [clearStaleLocks]
// ignores the ones that are not there.
func (r *Repository) refUpdateLockPaths() []string {
	paths := []string{
		filepath.Join(r.path, "packed-refs.lock"),
		filepath.Join(r.path, "FETCH_HEAD.lock"),
	}
	// Loose ref locks are named after the ref, so they have to be found rather
	// than listed. A failed walk costs the cleanup, not the caller's error.
	refsDir := filepath.Join(r.path, "refs")
	_ = filepath.WalkDir(refsDir, func(path string, d fs.DirEntry, err error) error { //nolint:errcheck // best-effort: an unreadable refs dir just means no loose locks to clear
		if err != nil {
			return nil //nolint:nilerr // best-effort: skip unreadable entries
		}
		if !d.IsDir() && strings.HasSuffix(path, ".lock") {
			paths = append(paths, path)
		}
		return nil
	})
	return paths
}

// runGit invokes git in the mirror, in its own process group so a cancelled
// context kills any child it spawned rather than leaving it holding a lock.
func (r *Repository) runGit(ctx context.Context, args ...string) error {
	// #nosec G204 - r.path is controlled by us, as are the caller's arguments
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", r.path}, args...)...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "git %s: %s", strings.Join(args, " "), string(output))
	}
	return nil
}

// dirSizeBytes sums the apparent size of every regular file under root.
// Entries that vanish under the walk are skipped: a prune deletes files while
// it runs, and those bytes really are gone.
func dirSizeBytes(root string) (int64, error) {
	var total int64
	err := filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return nil //nolint:nilerr // best-effort: skip unreadable entries
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return nil //nolint:nilerr // entry vanished or is unreadable
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		return 0, errors.Wrapf(err, "walk %s", root)
	}
	return total, nil
}

// runRepack invokes git repack with the given arguments, cleaning up the
// multi-pack-index lock if the process is killed.
func (r *Repository) runRepack(ctx context.Context, repackArgs ...string) error {
	threads := r.config.RepackThreads
	if threads <= 0 {
		threads = r.config.PackThreads
	}

	// Override pack settings for repack to bound memory usage. The repo-level
	// config uses high values (512m deltaCacheSize, 1g windowMemory) tuned for
	// serving performance with many threads. Repack is a background task that
	// can afford to be slower in exchange for bounded memory.
	args := append([]string{
		"-C", r.path,
		"-c", "pack.threads=" + strconv.Itoa(threads),
		"-c", "pack.windowMemory=256m",
		"-c", "pack.deltaCacheSize=128m",
		"repack",
	}, repackArgs...)

	// #nosec G204 - r.path is controlled by us, as are the caller's flags
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		// A stale multi-pack-index.lock blocks all future repacks, causing pack
		// fragmentation that eventually degrades snapshot serving performance.
		// Only this lock: Repack runs without the fetch exclusion, so a fetch
		// may be updating refs alongside it and its ref locks are live.
		r.clearStaleLocks(ctx, "repack", []string{
			filepath.Join(r.path, "objects", "pack", "multi-pack-index.lock"),
		})
		return errors.Wrapf(err, "git repack: %s", string(output))
	}
	return nil
}

// packRefs folds loose refs into packed-refs, cleaning up the locks it holds if
// the process is killed.
//
// A killed pack-refs cannot remove the packed-refs.lock it holds, and a stale
// lock makes every later ref packing fail, so loose refs would accumulate with
// nothing able to fold them away again. --prune also locks each loose ref it
// deletes, so those are cleared too. Callers run under the fetch exclusion,
// which is what makes taking them safe.
func (r *Repository) packRefs(ctx context.Context) error {
	if err := r.runGit(ctx, "pack-refs", "--all", "--prune"); err != nil {
		r.clearStaleLocks(ctx, "pack-refs", r.refUpdateLockPaths())
		return err
	}
	return nil
}

// RepackPending reports whether a repack is running or the last one did not finish.
//
// Until a repack succeeds the mirror can hold duplicate packs, so copies of it can be much larger than the repo.
func (r *Repository) RepackPending() bool {
	markerPath, err := r.repackMarkerPath()
	if err != nil {
		return true
	}
	_, err = os.Lstat(markerPath)
	return !errors.Is(err, os.ErrNotExist)
}

// repackMarkerPath returns the repack marker's path, in its own namespace under the mirror root.
//
// There it cannot collide with another mirror, and mirror snapshots never carry it to other replicas.
func (r *Repository) repackMarkerPath() (string, error) { //nolint:privatedoc // explains why
	rel, err := filepath.Rel(r.config.MirrorRoot, r.path)
	if err != nil || !filepath.IsLocal(rel) {
		return "", errors.Errorf("mirror %s is outside mirror root %s", r.path, r.config.MirrorRoot)
	}
	return filepath.Join(r.config.MirrorRoot, ".repack-pending", rel), nil
}

// removeStaleTempPacks removes temporary pack files last modified before cutoff.
//
// Killed pack-objects/index-pack processes leave tmp_*; a repack killed before installing its pack leaves .tmp-*.
func removeStaleTempPacks(packDir string, cutoff time.Time) error {
	entries, err := os.ReadDir(packDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "read pack directory")
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || (!strings.HasPrefix(name, "tmp_") && !strings.HasPrefix(name, ".tmp-")) {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return errors.Wrapf(err, "stat %s", name)
		}
		if !info.ModTime().Before(cutoff) {
			continue
		}
		if err := os.Remove(filepath.Join(packDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.Wrapf(err, "remove stale temporary pack %s", name)
		}
	}
	return nil
}

// HasCommit reports whether ref names an object present in the local mirror; any git error counts as absent.
func (r *Repository) HasCommit(ctx context.Context, ref string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// ref may originate from a request, so --end-of-options keeps it in revision
	// position no matter what it starts with.
	// #nosec G204 - r.path is ours and ref cannot be read as an option
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "cat-file", "-e", "--end-of-options", ref)
	err := cmd.Run()
	return err == nil
}
