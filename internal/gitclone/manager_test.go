package gitclone //nolint:testpackage // white-box testing required for unexported fields

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/errors"

	"github.com/tenstorrent/internal-cachew/internal/logging"
)

// TestMain drops hook-exported GIT_* variables so test git commands target temp dirs, not the ambient repository.
func TestMain(m *testing.M) {
	for _, v := range []string{
		"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
		"GIT_COMMON_DIR", "GIT_PREFIX", "GIT_NAMESPACE",
	} {
		_ = os.Unsetenv(v)
	}
	os.Exit(m.Run())
}

func testRepoConfig() Config {
	return Config{
		CloneTimeout:    1 * time.Hour,
		FetchTimeout:    5 * time.Minute,
		LsRemoteTimeout: 60 * time.Second,
		RepackTimeout:   10 * time.Minute,
	}
}

func testMirrorConfig(mirrorRoot string) Config {
	config := testRepoConfig()
	config.MirrorRoot = mirrorRoot
	return config
}

// createBareRepo creates a bare git repository at the given path, for use as an upstream or mirror clone target.
func createBareRepo(t *testing.T, dir string) string {
	t.Helper()
	workPath := filepath.Join(dir, "work")
	barePath := filepath.Join(dir, "upstream.git")
	assert.NoError(t, os.MkdirAll(workPath, 0o755))

	for _, args := range [][]string{
		{"git", "-C", workPath, "init"},
		{"git", "-C", workPath, "config", "user.email", "test@example.com"},
		{"git", "-C", workPath, "config", "user.name", "Test"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("x"), 0o644))
	for _, args := range [][]string{
		{"git", "-C", workPath, "add", "."},
		{"git", "-C", workPath, "commit", "-m", "init"},
		{"git", "clone", "--bare", workPath, barePath},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	return barePath
}

func TestNewManager(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()

	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)
	assert.NotZero(t, manager)
	assert.Equal(t, tmpDir, manager.config.MirrorRoot)
}

func TestNewManager_RequiresRootDir(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	config := Config{
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	_, err := NewManager(ctx, config, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "mirror-root is required")
}

func TestManager_GetOrCreate(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamURL := "https://github.com/user/repo"
	repo, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.NotZero(t, repo)

	assert.Equal(t, upstreamURL, repo.UpstreamURL())
	assert.Equal(t, StateEmpty, repo.State())
	assert.Equal(t, filepath.Join(tmpDir, "github.com", "user", "repo"), repo.Path())

	repo2, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.True(t, repo == repo2, "expected same repository instance")
}

func TestRepoPathFromURLRejectsTraversal(t *testing.T) {
	path, err := RepoPathFromURL("https://github.com/org/repo.git")
	assert.NoError(t, err)
	assert.Equal(t, filepath.Join("github.com", "org", "repo"), path)

	for _, upstream := range []string{
		"http://github.com/org/repo",
		"https://user@github.com/org/repo",
		"https://github.com/org/repo?x",
		"https://github.com/../../tmp/repo",
		"https://github.com/%2e%2e/%2e%2e/tmp/repo",
		"https://github.com/org/repo%2f..%2f..%2ftmp/repo",
	} {
		_, err := RepoPathFromURL(upstream)
		assert.Error(t, err)
	}
}

func TestConfigureMirrorSanitizesExecutableMetadata(t *testing.T) {
	globalConfig := filepath.Join(t.TempDir(), "gitconfig")
	assert.NoError(t, os.WriteFile(globalConfig, []byte("[credential]\n\thelper = cachew-test-global-helper\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfig)
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	repoPath := createBareRepo(t, t.TempDir())
	hookPath := filepath.Join(repoPath, "hooks", "reference-transaction")
	proofPath := filepath.Join(t.TempDir(), "proof")
	assert.NoError(t, os.WriteFile(hookPath, []byte("#!/bin/sh\ntouch \""+proofPath+"\"\n"), 0o755))
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "remote.origin.url", "https://github.com/org/repo").Run())
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "credential.helper", "!touch "+proofPath).Run())
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "core.alternateRefsCommand", "touch "+proofPath).Run())
	assert.NoError(t, os.WriteFile(filepath.Join(repoPath, "objects", "info", "alternates"), []byte(repoPath+"/objects\n"), 0o600))
	assert.NoError(t, os.WriteFile(filepath.Join(repoPath, "commondir"), []byte("payload\n"), 0o600))

	repo := &Repository{config: testRepoConfig(), upstreamURL: "https://github.com/org/repo"}
	assert.NoError(t, repo.ConfigureMirror(ctx, repoPath))

	_, err := os.Lstat(hookPath)
	assert.True(t, os.IsNotExist(err))
	_, err = os.Lstat(filepath.Join(repoPath, "objects", "info", "alternates"))
	assert.True(t, os.IsNotExist(err))
	_, err = os.Lstat(filepath.Join(repoPath, "commondir"))
	assert.True(t, os.IsNotExist(err))
	cmd := exec.Command("git", "-C", repoPath, "config", "--local", "--get", "credential.helper")
	assert.Error(t, cmd.Run())
	inheritedHelper, err := exec.Command("git", "config", "--global", "--get", "credential.helper").Output()
	assert.NoError(t, err)
	assert.True(t, string(inheritedHelper) == "cachew-test-global-helper\n", "global helper must remain configured")
	output, err := exec.Command("git", "-C", repoPath, "config", "--get", "remote.origin.url").Output()
	assert.NoError(t, err)
	assert.Equal(t, "https://github.com/org/repo", strings.TrimSpace(string(output)))
	_, err = os.Lstat(proofPath)
	assert.True(t, os.IsNotExist(err))
}

func TestManager_GetOrCreate_ExistingClone(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	repoPath := filepath.Join(tmpDir, "github.com", "user", "repo")
	assert.NoError(t, exec.Command("git", "init", "--bare", repoPath).Run())

	upstreamURL := "https://github.com/user/repo"
	repo, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.NotZero(t, repo)

	assert.Equal(t, StateReady, repo.State())
}

func TestManager_GetOrCreate_PreservesExistingCloneWhenSanitizationCanceled(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	manager, err := NewManager(ctx, Config{MirrorRoot: tmpDir}, nil)
	assert.NoError(t, err)

	repoPath := filepath.Join(tmpDir, "github.com", "user", "repo")
	assert.NoError(t, exec.Command("git", "init", "--bare", repoPath).Run())
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = manager.GetOrCreate(canceledCtx, "https://github.com/user/repo")
	assert.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
	_, err = os.Stat(filepath.Join(repoPath, "HEAD"))
	assert.NoError(t, err)
	repo, err := manager.GetOrCreate(context.Background(), "https://github.com/user/repo")
	assert.NoError(t, err)
	assert.Equal(t, StateReady, repo.State())
}

func TestManager_Get(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamURL := "https://github.com/user/repo"

	repo := manager.Get(upstreamURL)
	assert.Zero(t, repo)

	_, err = manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)

	repo = manager.Get(upstreamURL)
	assert.NotZero(t, repo)
	assert.Equal(t, upstreamURL, repo.UpstreamURL())
}

func TestManager_DiscoverExisting(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	// Create a real bare repo as a source, then clone it into the mirror paths.
	upstreamPath := createBareRepo(t, t.TempDir())

	repoPaths := []string{
		filepath.Join(tmpDir, "github.com", "user1", "repo1"),
		filepath.Join(tmpDir, "github.com", "user2", "repo2"),
		filepath.Join(tmpDir, "gitlab.com", "org", "project"),
	}
	for _, repoPath := range repoPaths {
		assert.NoError(t, os.MkdirAll(filepath.Dir(repoPath), 0o755))
		cmd := exec.Command("git", "clone", "--bare", upstreamPath, repoPath)
		assert.NoError(t, cmd.Run())
	}

	discovered, err := manager.DiscoverExisting(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 3, len(discovered))

	repo1 := manager.Get("https://github.com/user1/repo1")
	assert.NotZero(t, repo1)
	assert.Equal(t, StateReady, repo1.State())

	repo2 := manager.Get("https://github.com/user2/repo2")
	assert.NotZero(t, repo2)
	assert.Equal(t, StateReady, repo2.State())

	repo3 := manager.Get("https://gitlab.com/org/project")
	assert.NotZero(t, repo3)
	assert.Equal(t, StateReady, repo3.State())
	assert.Equal(t, repo1.LastServed(), repo2.LastServed())
	assert.Equal(t, repo1.LastServed(), repo3.LastServed())
	assert.Equal(t, repo1.LastServed(), manager.lastServed.get(repo1.UpstreamURL()))

	// Verify mirror config was applied to discovered repos.
	for _, repoPath := range repoPaths {
		for _, kv := range mirrorConfigSettings(manager.Config().PackThreads) {
			cmd := exec.Command("git", "-C", repoPath, "config", "--get", kv[0])
			output, err := cmd.Output()
			assert.NoError(t, err, "config key %s in %s", kv[0], repoPath)
			assert.Equal(t, kv[1], strings.TrimSpace(string(output)), "config key %s in %s", kv[0], repoPath)
		}
	}
}

func TestManager_DiscoverExisting_SkipsAndRemovesLeftoverCloneTempDirs(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamPath := createBareRepo(t, t.TempDir())

	realRepo := filepath.Join(tmpDir, "github.com", "user1", "repo1")
	assert.NoError(t, os.MkdirAll(filepath.Dir(realRepo), 0o755))
	assert.NoError(t, exec.Command("git", "clone", "--bare", upstreamPath, realRepo).Run())

	// Simulate an interrupted clone: a leftover .clone-* dir holding a mirror in its "repo" subdirectory.
	leftover := filepath.Join(tmpDir, "github.com", "user1", cloneTempPrefix+"123456")
	assert.NoError(t, os.MkdirAll(leftover, 0o755))
	assert.NoError(t, exec.Command("git", "clone", "--bare", upstreamPath, filepath.Join(leftover, "repo")).Run())

	discovered, err := manager.DiscoverExisting(ctx)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(discovered))
	assert.Equal(t, "https://github.com/user1/repo1", discovered[0].UpstreamURL())

	_, statErr := os.Stat(leftover)
	assert.True(t, os.IsNotExist(statErr), "leftover clone temp dir should be removed")
}

func TestRepository_StateTransitions(t *testing.T) {
	repo := &Repository{
		state:       StateEmpty,
		path:        "/tmp/test",
		upstreamURL: "https://github.com/user/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.Equal(t, StateEmpty, repo.State())

	repo.mu.Lock()
	repo.state = StateCloning
	repo.mu.Unlock()
	assert.Equal(t, StateCloning, repo.State())

	repo.mu.Lock()
	repo.state = StateReady
	repo.mu.Unlock()
	assert.Equal(t, StateReady, repo.State())
}

func TestRepository_NeedsFetch(t *testing.T) {
	repo := &Repository{
		state:     StateEmpty,
		lastFetch: time.Now().Add(-20 * time.Minute),
		fetchSem:  make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.True(t, repo.NeedsFetch(15*time.Minute))

	assert.False(t, repo.NeedsFetch(30*time.Minute))

	repo.metaMu.Lock()
	repo.lastFetch = time.Now()
	repo.metaMu.Unlock()

	assert.False(t, repo.NeedsFetch(15*time.Minute))

	// A recent failed attempt must also suppress NeedsFetch, even when the
	// last successful fetch is older than the interval.
	repo.metaMu.Lock()
	repo.lastFetch = time.Now().Add(-time.Hour)
	repo.lastFetchAttempt = time.Now()
	repo.metaMu.Unlock()
	assert.False(t, repo.NeedsFetch(15*time.Minute))

	repo.metaMu.Lock()
	repo.lastFetchAttempt = time.Now().Add(-20 * time.Minute)
	repo.metaMu.Unlock()
	assert.True(t, repo.NeedsFetch(15*time.Minute))
}

func TestRepository_FetchDoesNotCoalesceWithExclusion(t *testing.T) {
	for _, verified := range []bool{false, true} {
		t.Run(fmt.Sprintf("verified=%t", verified), func(t *testing.T) {
			ctx := context.Background()
			tmpDir := t.TempDir()
			upstreamPath := createBareRepo(t, tmpDir)

			clonePath := filepath.Join(tmpDir, "clone")
			repo := &Repository{
				state:       StateEmpty,
				config:      testRepoConfig(),
				path:        clonePath,
				upstreamURL: upstreamPath,
				fetchSem:    make(chan struct{}, 1),
			}
			repo.fetchSem <- struct{}{}
			assert.NoError(t, repo.Clone(ctx))

			workPath := filepath.Join(tmpDir, "work")
			assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("y"), 0o644))
			for _, args := range [][]string{
				{"git", "-C", workPath, "commit", "-am", "update"},
				{"git", "-C", workPath, "push", upstreamPath, "HEAD"},
			} {
				assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
			}
			newSHAOut, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
			assert.NoError(t, err)
			newSHA := strings.TrimSpace(string(newSHAOut))

			holdSem := func(t *testing.T, fetch func() error) error {
				t.Helper()
				release := make(chan struct{})
				entered := make(chan struct{})
				holderDone := make(chan error, 1)
				go func() {
					holderDone <- repo.WithFetchExclusion(ctx, func() error {
						close(entered)
						<-release
						return nil
					})
				}()
				<-entered
				fetchDone := make(chan error, 1)
				go func() { fetchDone <- fetch() }()
				time.Sleep(50 * time.Millisecond)
				close(release)
				assert.NoError(t, <-holderDone)
				return <-fetchDone
			}

			fetch := repo.Fetch
			if verified {
				fetch = repo.FetchVerified
			}
			assert.NoError(t, holdSem(t, func() error { return fetch(ctx) }))
			assert.True(t, repo.HasCommit(ctx, newSHA))
		})
	}
}

func TestRepository_FetchCoalescingReportsWhetherItFetched(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(ctx))

	release := make(chan struct{})
	acquired := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- repo.WithFetchExclusion(ctx, func() error {
			close(acquired)
			<-release
			return nil
		})
	}()
	<-acquired
	fetchedDone := make(chan bool, 1)
	errDone := make(chan error, 1)
	go func() {
		fetched, err := repo.FetchCoalescing(ctx)
		fetchedDone <- fetched
		errDone <- err
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	assert.NoError(t, <-holderDone)
	assert.NoError(t, <-errDone)
	assert.False(t, <-fetchedDone)

	// With the semaphore free, it runs the fetch itself and reports fetched=true.
	fetched, err := repo.FetchCoalescing(ctx)
	assert.NoError(t, err)
	assert.True(t, fetched)
}

// testRefCheckConfig returns a Config with a long RefCheckInterval so tests
// control precisely when the cached ref check expires.
func testRefCheckConfig() Config {
	cfg := testRepoConfig()
	cfg.RefCheckInterval = time.Minute
	return cfg
}

// newClonedTestRepo creates an upstream and a mirror clone of it, returning
// the ready Repository and the upstream path for advancing refs.
func newClonedTestRepo(t *testing.T, cfg Config) (*Repository, string) {
	t.Helper()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)
	clonePath := filepath.Join(tmpDir, "clone")
	if cfg.MirrorRoot == "" {
		cfg.MirrorRoot = tmpDir
	}
	repo := &Repository{
		state:       StateEmpty,
		config:      cfg,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(context.Background()))
	return repo, upstreamPath
}

// advanceBareUpstream adds a commit to the work repo that barePath was cloned
// from and pushes it, moving the upstream ref ahead of any mirror.
func advanceBareUpstream(t *testing.T, barePath string) {
	t.Helper()
	workPath := filepath.Join(filepath.Dir(barePath), "work")
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("advanced"), 0o600))
	// #nosec G204 - workPath is derived from barePath, a t.TempDir() path created by this test
	branchOut, err := exec.Command("git", "-C", workPath, "rev-parse", "--abbrev-ref", "HEAD").Output()
	assert.NoError(t, err)
	branch := strings.TrimSpace(string(branchOut))
	for _, args := range [][]string{
		{"git", "-C", workPath, "add", "."},
		{"git", "-C", workPath, "commit", "-m", "advance"},
		{"git", "-C", workPath, "push", barePath, "HEAD:" + branch},
	} {
		out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		assert.NoError(t, err, string(out))
	}
}

func TestRepository_EnsureRefsUpToDate_CachesSuccessfulCheck(t *testing.T) {
	repo, _ := newClonedTestRepo(t, testRefCheckConfig())
	ctx := context.Background()

	needsFetch, err := repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.False(t, needsFetch)
	runs := repo.lsRemoteRuns.Load()
	assert.Equal(t, int64(1), runs)

	needsFetch, err = repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.False(t, needsFetch)
	assert.Equal(t, runs, repo.lsRemoteRuns.Load(), "second check within RefCheckInterval must reuse the cached result")
}

func TestRepository_EnsureRefsUpToDate_CachesFailureForBackoff(t *testing.T) {
	repo, _ := newClonedTestRepo(t, testRefCheckConfig())
	ctx := context.Background()

	// Unreachable upstream: ls-remote fails fast with connection-refused.
	repo.upstreamURL = "https://127.0.0.1:1/nonexistent/repo"

	_, err := repo.EnsureRefsUpToDate(ctx)
	assert.Error(t, err)
	runs := repo.lsRemoteRuns.Load()

	// During an upstream outage the cached failure is replayed, so serial requests
	// do not each run their own ls-remote and wait out LsRemoteTimeout.
	_, err = repo.EnsureRefsUpToDate(ctx)
	assert.Error(t, err)
	assert.Equal(t, runs, repo.lsRemoteRuns.Load(), "failed check must be cached for the backoff window")

	// A successful fetch proves upstream is reachable again, so it must drop the
	// cached failure rather than leaving callers to wait out the backoff. (The
	// fetch uses the clone's origin remote, which still points at the real
	// upstream, so it succeeds while ls-remote keeps failing.)
	assert.NoError(t, repo.Fetch(ctx))
	_, err = repo.EnsureRefsUpToDate(ctx)
	assert.Error(t, err)
	assert.Equal(t, runs+1, repo.lsRemoteRuns.Load(), "fetch must invalidate the cached failure")
	runs = repo.lsRemoteRuns.Load()

	// The failure is cached only for a fraction of RefCheckInterval, so recovery
	// is picked up long before a successful verdict would expire.
	repo.metaMu.Lock()
	repo.refCheckErrAt = time.Now().Add(-2 * repo.refCheckFailureBackoff())
	repo.metaMu.Unlock()

	_, err = repo.EnsureRefsUpToDate(ctx)
	assert.Error(t, err)
	assert.Equal(t, runs+1, repo.lsRemoteRuns.Load(), "check must reopen once the failure backoff expires")
}

func TestRepository_EnsureRefsUpToDate_CachesStaleVerdict(t *testing.T) {
	repo, upstreamPath := newClonedTestRepo(t, testRefCheckConfig())
	ctx := context.Background()

	needsFetch, err := repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.False(t, needsFetch)

	// Expire the fresh cache entry and advance upstream so the next check
	// observes staleness.
	repo.mu.Lock()
	repo.lastRefCheck = time.Now().Add(-2 * time.Minute)
	repo.mu.Unlock()
	advanceBareUpstream(t, upstreamPath)

	needsFetch, err = repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.True(t, needsFetch, "mirror should be detected stale after upstream advanced")
	runs := repo.lsRemoteRuns.Load()

	// A stale verdict is cached under RefCheckInterval so serial requests
	// against a behind mirror do not each re-issue ls-remote.
	needsFetch, err = repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.True(t, needsFetch)
	assert.Equal(t, runs, repo.lsRemoteRuns.Load(), "stale results must be cached within RefCheckInterval")
}

func TestRepository_EnsureRefsUpToDate_ScopedToPrefixes(t *testing.T) {
	repo, upstreamPath := newClonedTestRepo(t, testRefCheckConfig())
	ctx := context.Background()
	advanceBareUpstream(t, upstreamPath)
	// #nosec G204 - upstreamPath is a t.TempDir() path created by this test
	headOut, err := exec.Command("git", "-C", upstreamPath, "symbolic-ref", "HEAD").Output()
	assert.NoError(t, err)
	moved := strings.TrimSpace(string(headOut))

	tests := []struct {
		name     string
		prefixes []string
		expected bool
	}{
		{name: "NoPrefixesChecksEveryBranch", prefixes: nil, expected: true},
		{name: "MovedBranch", prefixes: []string{moved}, expected: true},
		{name: "AllBranchesPrefix", prefixes: []string{"refs/heads/"}, expected: true},
		{name: "UnmovedBranch", prefixes: []string{"refs/heads/unrelated"}, expected: false},
		{name: "NonBranchPrefixes", prefixes: []string{"HEAD", "refs/tags/"}, expected: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			needsFetch, err := repo.EnsureRefsUpToDate(ctx, tt.prefixes...)
			assert.NoError(t, err)
			assert.Equal(t, tt.expected, needsFetch)
		})
	}
	assert.Equal(t, int64(1), repo.lsRemoteRuns.Load(), "every prefix scope must be answered from one cached ls-remote")
}

func TestRepository_EnsureRefsUpToDate_FetchInvalidatesStaleCache(t *testing.T) {
	repo, upstreamPath := newClonedTestRepo(t, testRefCheckConfig())
	ctx := context.Background()

	// Clear any cached verdict and advance upstream so the check reports stale.
	repo.metaMu.Lock()
	repo.lastRefCheck = time.Now().Add(-2 * time.Minute)
	repo.refCheckValid = false
	repo.metaMu.Unlock()
	advanceBareUpstream(t, upstreamPath)

	needsFetch, err := repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.True(t, needsFetch)

	// A successful fetch must clear the cached stale verdict so the next
	// check reopens rather than serving "behind" for the rest of the interval.
	assert.NoError(t, repo.Fetch(ctx))
	assert.False(t, repo.refCheckValid, "fetch must invalidate the cached ref check")

	needsFetch, err = repo.EnsureRefsUpToDate(ctx)
	assert.NoError(t, err)
	assert.False(t, needsFetch, "after fetch the mirror should match upstream")
}

func TestRepository_EnsureRefsUpToDate_LeaderCancelDoesNotPoisonWaiter(t *testing.T) {
	repo, _ := newClonedTestRepo(t, testRefCheckConfig())

	leaderCtx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled; without WithoutCancel the leader would fail

	type result struct {
		stale bool
		err   error
	}
	leaderDone := make(chan result, 1)
	waiterDone := make(chan result, 1)

	go func() {
		stale, err := repo.EnsureRefsUpToDate(leaderCtx)
		leaderDone <- result{stale, err}
	}()
	time.Sleep(5 * time.Millisecond)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(context.Background())
		waiterDone <- result{stale, err}
	}()

	leader := <-leaderDone
	waiter := <-waiterDone
	assert.NoError(t, leader.err, "cancelled leader must still complete the check")
	assert.NoError(t, waiter.err, "waiter must not inherit the leader's cancellation")
	assert.Equal(t, leader.stale, waiter.stale)
}

func TestRepository_EnsureRefsUpToDate_SingleflightWaiter(t *testing.T) {
	repo := &Repository{
		config:           testRepoConfig(),
		fetchSem:         make(chan struct{}, 1),
		refCheckInFlight: make(chan struct{}),
		refCheckBehind:   []string{"refs/heads/main"},
	}
	repo.fetchSem <- struct{}{}

	type result struct {
		stale bool
		err   error
	}
	done := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(context.Background())
		done <- result{stale, err}
	}()

	// The waiter must block until the simulated in-flight check completes.
	select {
	case <-done:
		t.Fatal("waiter returned before the in-flight check completed")
	case <-time.After(50 * time.Millisecond):
	}

	close(repo.refCheckInFlight)
	res := <-done
	assert.NoError(t, res.err)
	assert.True(t, res.stale)
	assert.Equal(t, int64(0), repo.lsRemoteRuns.Load(), "waiter must reuse the in-flight check, not issue its own ls-remote")
}

func TestRepository_EnsureRefsUpToDate_SingleflightWaiterError(t *testing.T) {
	repo := &Repository{
		config:           testRepoConfig(),
		fetchSem:         make(chan struct{}, 1),
		refCheckInFlight: make(chan struct{}),
		refCheckErr:      errors.New("ls-remote exploded"),
	}
	repo.fetchSem <- struct{}{}

	done := make(chan error, 1)
	go func() {
		_, err := repo.EnsureRefsUpToDate(context.Background())
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	close(repo.refCheckInFlight)
	err := <-done
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "ls-remote exploded")
}

func TestRepository_EnsureRefsUpToDate_SingleflightWaiterCancel(t *testing.T) {
	repo := &Repository{
		config:           testRepoConfig(),
		fetchSem:         make(chan struct{}, 1),
		refCheckInFlight: make(chan struct{}),
	}
	repo.fetchSem <- struct{}{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := repo.EnsureRefsUpToDate(ctx)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	err := <-done
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "context cancelled")
}

func TestParseGitRefs(t *testing.T) {
	output := []byte(`
abc123 refs/heads/main
def456 refs/heads/develop
789012 refs/tags/v1.0.0
	`)

	refs := ParseGitRefs(output)

	assert.Equal(t, "abc123", refs["refs/heads/main"])
	assert.Equal(t, "def456", refs["refs/heads/develop"])
	assert.Equal(t, "789012", refs["refs/tags/v1.0.0"])
}

func TestState_String(t *testing.T) {
	assert.Equal(t, "empty", StateEmpty.String())
	assert.Equal(t, "cloning", StateCloning.String())
	assert.Equal(t, "ready", StateReady.String())
}

func TestRepository_Clone_StateVisibleDuringClone(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Start clone in background
	cloneDone := make(chan error, 1)
	go func() {
		cloneDone <- repo.Clone(ctx)
	}()

	// Poll until we observe StateCloning (should not block)
	deadline := time.After(10 * time.Second)
	sawCloning := false
	for !sawCloning {
		select {
		case <-deadline:
			t.Fatal("timed out waiting to observe StateCloning — State() likely blocked on the clone lock")
		default:
			if repo.State() == StateCloning {
				sawCloning = true
			}
		}
	}

	assert.True(t, sawCloning)

	// Wait for clone to finish
	assert.NoError(t, <-cloneDone)
	assert.Equal(t, StateReady, repo.State())
}

func TestRepositoryCloneWaitsForCurrentOwner(t *testing.T) {
	repo := &Repository{
		state:       StateCloning,
		config:      testRepoConfig(),
		path:        filepath.Join(t.TempDir(), "clone"),
		upstreamURL: "https://example.test/example/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	ready := make(chan struct{})
	go func() {
		time.Sleep(20 * time.Millisecond)
		repo.MarkReady()
		close(ready)
	}()

	assert.NoError(t, repo.Clone(t.Context()))
	<-ready
	assert.Equal(t, StateReady, repo.State())
}

func TestRepositoryCloneWaitTimeout(t *testing.T) {
	repo := &Repository{
		state:       StateCloning,
		config:      testRepoConfig(),
		path:        filepath.Join(t.TempDir(), "clone"),
		upstreamURL: "https://example.test/example/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.CloneWithWaitTimeout(t.Context(), 20*time.Millisecond)
	assert.True(t, errors.Is(err, context.DeadlineExceeded))
}

func TestRepository_CloneSetsMirrorConfig(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	cfg := testRepoConfig()
	cfg.PackThreads = 4
	repo := &Repository{
		state:       StateEmpty,
		config:      cfg,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.NoError(t, repo.Clone(ctx))
	assert.Equal(t, StateReady, repo.State())

	for _, kv := range mirrorConfigSettings(4) {
		cmd := exec.Command("git", "-C", clonePath, "config", "--get", kv[0])
		output, err := cmd.Output()
		assert.NoError(t, err, "config key %s", kv[0])
		assert.Equal(t, kv[1], strings.TrimSpace(string(output)), "config key %s", kv[0])
	}
}

func TestMirrorConfigDisablesAutomaticMaintenance(t *testing.T) {
	settings := map[string]string{}
	for _, kv := range mirrorConfigSettings(4) {
		settings[kv[0]] = kv[1]
	}

	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{"GarbageCollection", "gc.auto", "0"},
		{"DetachedMaintenanceRun", "maintenance.auto", "false"},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.value, settings[test.key],
				"a mirror we repack on our own schedule must not also repack on git's: "+
					"concurrent repacks fail on each other's half-written temp packs")
		})
	}
}

func TestRepository_CloneFailedLeavesNoDebris(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	clonePath := filepath.Join(tmpDir, "mirrors", "github.com", "owner", "repo")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: "https://github.com/nonexistent-owner-abc123/nonexistent-repo-abc123",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.Clone(ctx)
	assert.Error(t, err)
	assert.Equal(t, StateEmpty, repo.State())

	_, statErr := os.Stat(clonePath)
	assert.True(t, os.IsNotExist(statErr), "repo.Path() should not exist after failed clone")
}

func TestRepository_CloneDoesNotClobberSiblings(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	mirrorRoot := filepath.Join(tmpDir, "mirrors")
	siblingPath := filepath.Join(mirrorRoot, "github.com", "owner", "sibling")
	assert.NoError(t, os.MkdirAll(siblingPath, 0o755))
	assert.NoError(t, os.WriteFile(filepath.Join(siblingPath, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644))

	clonePath := filepath.Join(mirrorRoot, "github.com")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: "https://github.com/",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.Clone(ctx)
	assert.Error(t, err)

	_, statErr := os.Stat(siblingPath)
	assert.NoError(t, statErr, "sibling mirror should still exist after failed clone")
}

func TestRepository_Repack(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	cmd := exec.Command("git", "clone", "--mirror", upstreamPath, clonePath)
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		config:      testMirrorConfig(tmpDir),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Another repository's mirror may be named like a suffixed marker.
	assert.NoError(t, os.MkdirAll(clonePath+".repack-pending", 0o755))

	assert.NoError(t, repo.Repack(ctx))
	assert.False(t, repo.RepackPending())

	// Verify a pack file exists after repack.
	packs, err := filepath.Glob(filepath.Join(clonePath, "objects", "pack", "*.pack"))
	assert.NoError(t, err)
	assert.True(t, len(packs) > 0, "expected at least one pack file after repack")

	// Verify multi-pack-index was written.
	_, err = os.Stat(filepath.Join(clonePath, "objects", "pack", "multi-pack-index"))
	assert.NoError(t, err)

	bitmaps, err := filepath.Glob(filepath.Join(clonePath, "objects", "pack", "multi-pack-index-*.bitmap"))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(bitmaps), "expected a multi-pack bitmap after repack")
}

func TestRepository_Repack_RemovesStaleTempPacks(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	assert.NoError(t, exec.Command("git", "clone", "--mirror", upstreamPath, clonePath).Run())

	config := testMirrorConfig(tmpDir)
	config.FetchTimeout = 3 * time.Hour
	repo := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	packDir := filepath.Join(clonePath, "objects", "pack")
	stale := []string{"tmp_pack_abc123", ".tmp-4242-pack-deadbeef.pack", ".tmp-4242-pack-deadbeef.idx"}
	fresh := []string{"tmp_pack_inflight", ".tmp-5151-pack-cafe.pack"}
	old := time.Now().Add(-4 * time.Hour)
	for _, name := range stale {
		path := filepath.Join(packDir, name)
		assert.NoError(t, os.WriteFile(path, []byte("garbage"), 0o644))
		assert.NoError(t, os.Chtimes(path, old, old))
	}
	for _, name := range fresh {
		assert.NoError(t, os.WriteFile(filepath.Join(packDir, name), []byte("in flight"), 0o644))
	}
	// Older than CloneTimeout but within FetchTimeout, so a fetch may still own it.
	fetching := filepath.Join(packDir, "tmp_pack_slowfetch")
	assert.NoError(t, os.WriteFile(fetching, []byte("in flight"), 0o644))
	twoHoursAgo := time.Now().Add(-2 * time.Hour)
	assert.NoError(t, os.Chtimes(fetching, twoHoursAgo, twoHoursAgo))
	fresh = append(fresh, filepath.Base(fetching))

	assert.NoError(t, repo.Repack(ctx))

	for _, name := range stale {
		_, err := os.Stat(filepath.Join(packDir, name))
		assert.True(t, os.IsNotExist(err), "expected stale %s to be removed", name)
	}
	for _, name := range fresh {
		_, err := os.Stat(filepath.Join(packDir, name))
		assert.NoError(t, err, "expected recent %s to be kept", name)
	}
}

func TestRepository_Repack_ExtendsTimeoutAfterFailure(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	assert.NoError(t, exec.Command("git", "clone", "--mirror", upstreamPath, clonePath).Run())

	config := testMirrorConfig(tmpDir)
	config.RepackTimeout = time.Nanosecond
	repo := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.Error(t, repo.Repack(ctx))
	assert.True(t, repo.RepackPending())

	restarted := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	restarted.fetchSem <- struct{}{}
	assert.True(t, restarted.RepackPending(), "an unfinished repack should survive a restart")

	assert.NoError(t, restarted.Repack(ctx))
	assert.False(t, restarted.RepackPending())
	assert.Error(t, restarted.Repack(ctx))
}

func TestRepository_Repack_CleansUpStaleLockOnFailure(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	cmd := exec.Command("git", "clone", "--mirror", upstreamPath, clonePath)
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		config:      testMirrorConfig(tmpDir),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Place a stale lock file simulating a killed repack.
	lockPath := filepath.Join(clonePath, "objects", "pack", "multi-pack-index.lock")
	assert.NoError(t, os.WriteFile(lockPath, []byte("stale"), 0o644))

	// Repack should fail because of the lock, but should clean it up.
	err := repo.Repack(ctx)
	assert.Error(t, err)

	// The stale lock should have been removed.
	_, statErr := os.Stat(lockPath)
	assert.True(t, os.IsNotExist(statErr), "expected multi-pack-index.lock to be removed after failed repack")
	assert.True(t, repo.RepackPending())

	assert.NoError(t, repo.Repack(ctx))
	assert.False(t, repo.RepackPending())
}

func TestRepository_HasCommit(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	repoPath := filepath.Join(tmpDir, "test-repo")

	assert.NoError(t, os.MkdirAll(repoPath, 0o755))

	cmd := exec.Command("git", "-C", repoPath, "init")
	assert.NoError(t, cmd.Run())

	cmd = exec.Command("git", "-C", repoPath, "config", "user.email", "test@example.com")
	assert.NoError(t, cmd.Run())
	cmd = exec.Command("git", "-C", repoPath, "config", "user.name", "Test User")
	assert.NoError(t, cmd.Run())

	testFile := filepath.Join(repoPath, "test.txt")
	assert.NoError(t, os.WriteFile(testFile, []byte("test content"), 0o644))
	cmd = exec.Command("git", "-C", repoPath, "add", "test.txt")
	assert.NoError(t, cmd.Run())
	cmd = exec.Command("git", "-C", repoPath, "commit", "-m", "Initial commit")
	assert.NoError(t, cmd.Run())

	cmd = exec.Command("git", "-C", repoPath, "tag", "v1.0.0")
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		path:        repoPath,
		upstreamURL: "https://example.com/test-repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.True(t, repo.HasCommit(ctx, "HEAD"))
	assert.True(t, repo.HasCommit(ctx, "v1.0.0"))

	assert.False(t, repo.HasCommit(ctx, "nonexistent"))
	assert.False(t, repo.HasCommit(ctx, "v9.9.9"))
}

func newEnsureRefsRepo(t *testing.T, config Config) (repo *Repository, upstreamPath, workPath, head string) {
	t.Helper()
	tmpDir := t.TempDir()
	upstreamPath = createBareRepo(t, tmpDir)
	repo = &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(context.Background()))

	local, err := repo.GetLocalRefs(context.Background())
	assert.NoError(t, err)
	head = "refs/heads/main"
	if _, ok := local[head]; !ok {
		head = "refs/heads/master"
	}
	return repo, upstreamPath, filepath.Join(tmpDir, "work"), head
}

func pushUpstreamCommit(t *testing.T, workPath, upstreamPath, ref, content string) string {
	t.Helper()
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte(content), 0o644))
	for _, args := range [][]string{
		{"git", "-C", workPath, "commit", "-am", content},
		{"git", "-C", workPath, "push", upstreamPath, "HEAD:" + ref},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	return strings.TrimSpace(string(out))
}

func TestRepositoryEnsureRefs(t *testing.T) {
	ctx := context.Background()
	repo, upstreamPath, workPath, head := newEnsureRefsRepo(t, testRepoConfig())

	local, err := repo.GetLocalRefs(ctx)
	assert.NoError(t, err)
	mainSHA := local[head]
	assert.NotEqual(t, "", mainSHA)

	// Mirror already satisfies the request → no fetch.
	resolved, missing, fetched, err := repo.EnsureRefs(ctx, map[string]string{head: mainSHA}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, mainSHA, resolved[head])

	// Add a new commit to upstream so the mirror is now behind.
	newSHA := pushUpstreamCommit(t, workPath, upstreamPath, head, "y")
	assert.NotEqual(t, mainSHA, newSHA)

	// Asking for the new SHA triggers a fetch and the mirror catches up.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: newSHA}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, newSHA, resolved[head])

	// Mirror is ahead of the pinned SHA: satisfied without fetching.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: mainSHA}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved[head])

	// Empty SHA on an up-to-date mirror: satisfied without fetching.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved[head])

	// HEAD resolves through the mirror's symbolic ref, so it needs no fetch.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{"HEAD": ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved["HEAD"])

	// Ref missing upstream too: a fetch cannot help, so none runs.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{"refs/heads/does-not-exist": ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, "", resolved["refs/heads/does-not-exist"])

	// Commit-only request that's already present → no fetch.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, nil, []string{newSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, 0, len(resolved))

	// Commit missing upstream too: reported missing without fetching.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, nil,
		[]string{"0000000000000000000000000000000000000000"})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{"0000000000000000000000000000000000000000"}, missing)
	assert.Equal(t, 0, len(resolved))

	// Mixed request, both already satisfied.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx,
		map[string]string{head: newSHA}, []string{newSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, newSHA, resolved[head])

	// Empty SHA on a stale mirror: fetches to catch up.
	newerSHA := pushUpstreamCommit(t, workPath, upstreamPath, head, "z")
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: ""}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, newerSHA, resolved[head])

	// An annotated tag pinned to its commit resolves to the tag object, yet is satisfied.
	for _, args := range [][]string{
		{"git", "-C", workPath, "tag", "-a", "v2", "-m", "v2"},
		{"git", "-C", workPath, "push", upstreamPath, "v2"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	tag := map[string]string{"refs/tags/v2": newerSHA}
	resolved, _, fetched, err = repo.EnsureRefs(ctx, tag, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.NotEqual(t, newerSHA, resolved["refs/tags/v2"])
	_, _, fetched, err = repo.EnsureRefs(ctx, tag, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	// Empty SHA on a current tag: satisfied without fetching.
	currentTag := map[string]string{"refs/tags/v2": ""}
	_, _, fetched, err = repo.EnsureRefs(ctx, currentTag, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	// Empty SHA on a tag that moved upstream while no branch changed: fetches it.
	for _, args := range [][]string{
		{"git", "-C", workPath, "tag", "-f", "-a", "v2", mainSHA, "-m", "v2 moved"},
		{"git", "-C", workPath, "push", "-f", upstreamPath, "v2"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "v2").Output()
	assert.NoError(t, err)
	resolved, _, fetched, err = repo.EnsureRefs(ctx, currentTag, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, strings.TrimSpace(string(out)), resolved["refs/tags/v2"])
}

func TestRepositoryEnsureRefsRemembersUnsatisfiable(t *testing.T) {
	ctx := context.Background()
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo, upstreamPath, workPath, _ := newEnsureRefsRepo(t, config)

	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("later"), 0o644))
	assert.NoError(t, exec.Command("git", "-C", workPath, "commit", "-am", "later").Run())
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	laterSHA := strings.TrimSpace(string(out))

	_, missing, fetched, err := repo.EnsureRefs(ctx, nil, []string{laterSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{laterSHA}, missing)

	later := "refs/heads/later"
	_, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{later: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	assert.NoError(t, exec.Command("git", "-C", workPath, "push", upstreamPath, "HEAD:"+later).Run())

	resolvedLater, _, fetched, err := repo.EnsureRefs(ctx, map[string]string{later: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, "", resolvedLater[later])

	_, missing, fetched, err = repo.EnsureRefs(ctx, nil, []string{laterSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{laterSHA}, missing)

	resolved, _, fetched, err := repo.EnsureRefs(ctx, map[string]string{later: laterSHA}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, laterSHA, resolved[later])
}

func TestRepository_FetchVerifiedIfAbsentPeerDelivered(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(ctx))

	workPath := filepath.Join(tmpDir, "work")
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("peer"), 0o600))
	// #nosec G204 - workPath is a t.TempDir() path created by this test
	branchOut, err := exec.Command("git", "-C", workPath, "rev-parse", "--abbrev-ref", "HEAD").Output()
	assert.NoError(t, err)
	branch := strings.TrimSpace(string(branchOut))
	for _, args := range [][]string{
		{"git", "-C", workPath, "add", "."},
		{"git", "-C", workPath, "commit", "-m", "peer"},
		{"git", "-C", workPath, "push", upstreamPath, "HEAD:" + branch},
	} {
		out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		assert.NoError(t, err, string(out))
	}
	// #nosec G204 - workPath is a t.TempDir() path created by this test
	newSHAOut, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	newSHA := strings.TrimSpace(string(newSHAOut))

	before := repo.LastFetch()
	release := make(chan struct{})
	acquired := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- repo.WithFetchExclusion(ctx, func() error {
			close(acquired)
			// #nosec G204 - clonePath is a t.TempDir() path created by this test
			out, fetchErr := exec.Command("git", "-C", clonePath, "fetch", "--prune", "--prune-tags").CombinedOutput()
			if fetchErr != nil {
				return fetchErr
			}
			_ = out
			<-release
			return nil
		})
	}()
	<-acquired

	type result struct {
		fetched bool
		err     error
	}
	done := make(chan result, 1)
	go func() {
		fetched, err := repo.FetchVerifiedIfAbsent(ctx, []string{newSHA})
		done <- result{fetched, err}
	}()
	close(release)
	assert.NoError(t, <-holderDone)
	res := <-done
	assert.NoError(t, res.err)
	assert.False(t, res.fetched, "peer fetch should satisfy wants without this call fetching")
	assert.Equal(t, before, repo.LastFetch(), "LastFetch must not advance when no fetch ran in this call")
	assert.True(t, repo.HasCommit(ctx, newSHA))
}

func TestRepositoryEnsureRefsUpToDateDoesNotCacheLocalError(t *testing.T) {
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		config:      config,
		path:        filepath.Join(t.TempDir(), "missing"),
		upstreamURL: filepath.Join(t.TempDir(), "upstream.git"),
	}

	_, err := repo.EnsureRefsUpToDate(t.Context())

	assert.Error(t, err)
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.False(t, repo.refCheckValid)
}

func TestRepositoryEnsureRefsUpToDateDoesNotCacheInFlightCheck(t *testing.T) {
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(t.Context()))

	realGit, err := exec.LookPath("git")
	assert.NoError(t, err)
	binDir := t.TempDir()
	started := filepath.Join(binDir, "started")
	release := filepath.Join(binDir, "release")
	script := fmt.Sprintf(`#!/bin/sh
if echo " $* " | grep -q ' ls-remote '; then
  touch %q
  while [ ! -e %q ]; do sleep 0.01; done
fi
exec %q "$@"
`, started, release, realGit)
	assert.NoError(t, os.WriteFile(filepath.Join(binDir, "git"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	type result struct {
		stale bool
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		resultCh <- result{stale: stale, err: err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ls-remote did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	repo.metaMu.Lock()
	valid := repo.refCheckValid
	repo.metaMu.Unlock()
	assert.False(t, valid)
	assert.NoError(t, os.WriteFile(release, nil, 0o644))

	got := <-resultCh
	assert.NoError(t, got.err)
	assert.False(t, got.stale)
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.True(t, repo.refCheckValid)
}

func TestRepositoryEnsureRefsUpToDateSharesStaleResult(t *testing.T) {
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(t.Context()))
	localRefs, err := repo.GetLocalRefs(t.Context())
	assert.NoError(t, err)
	var headRef, localSHA string
	for ref, sha := range localRefs {
		if strings.HasPrefix(ref, "refs/heads/") {
			headRef, localSHA = ref, sha
			break
		}
	}
	assert.NotEqual(t, "", headRef)

	realGit, err := exec.LookPath("git")
	assert.NoError(t, err)
	binDir := t.TempDir()
	claim := filepath.Join(binDir, "claim")
	staleStarted := filepath.Join(binDir, "stale-started")
	releaseStale := filepath.Join(binDir, "release-stale")
	script := fmt.Sprintf(`#!/bin/sh
if echo " $* " | grep -q ' ls-remote '; then
  if mkdir %q 2>/dev/null; then
    touch %q
    while [ ! -e %q ]; do sleep 0.01; done
    printf 'ffffffffffffffffffffffffffffffffffffffff\t%s\n'
  else
    printf '%s\t%s\n'
  fi
  exit 0
fi
exec %q "$@"
`, claim, staleStarted, releaseStale, headRef, localSHA, headRef, realGit)
	assert.NoError(t, os.WriteFile(filepath.Join(binDir, "git"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	type result struct {
		stale bool
		err   error
	}
	staleResult := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		staleResult <- result{stale: stale, err: err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(staleStarted); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stale ref check did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	peerResult := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		peerResult <- result{stale: stale, err: err}
	}()

	assert.NoError(t, os.WriteFile(releaseStale, nil, 0o644))
	got := <-staleResult
	assert.NoError(t, got.err)
	assert.True(t, got.stale)
	peer := <-peerResult
	assert.NoError(t, peer.err)
	assert.True(t, peer.stale)
	assert.Equal(t, int64(1), repo.lsRemoteRuns.Load())
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.True(t, repo.refCheckValid)
	assert.NotZero(t, repo.refCheckBehind)
}

// TestMirrorConfigAllowsUnreachableSHA verifies upload-pack serves ODB objects unreachable from any ref.
//
// A force-push can orphan a commit this way.
func TestMirrorConfigAllowsUnreachableSHA(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found in PATH")
	}

	tmpDir := t.TempDir()
	workDir := filepath.Join(tmpDir, "work")
	upstreamDir := filepath.Join(tmpDir, "upstream.git")
	mirrorDir := filepath.Join(tmpDir, "mirror.git")

	// Create upstream repo with an initial commit.
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@test.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@test.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
	}

	run("git", "init", "--bare", upstreamDir)
	run("git", "clone", upstreamDir, workDir)
	assert.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v1"), 0o644))
	run("git", "-C", workDir, "add", ".")
	run("git", "-C", workDir, "commit", "-m", "initial")
	run("git", "-C", workDir, "push", "origin", "HEAD:main")

	// Record the SHA that will become orphaned.
	out, err := exec.Command("git", "-C", workDir, "rev-parse", "HEAD").CombinedOutput()
	assert.NoError(t, err)
	orphanedSHA := strings.TrimSpace(string(out))

	// Mirror-clone and apply the cachew mirror config.
	run("git", "clone", "--mirror", upstreamDir, mirrorDir)
	assert.NoError(t, configureMirror(context.Background(), mirrorDir, 1))

	// Force-push a new root commit to upstream, then fetch into mirror.
	run("git", "-C", workDir, "checkout", "--orphan", "newroot")
	assert.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v2"), 0o644))
	run("git", "-C", workDir, "add", ".")
	run("git", "-C", workDir, "commit", "-m", "replacement")
	run("git", "-C", workDir, "push", "--force", "origin", "newroot:main")
	run("git", "-C", mirrorDir, "fetch", "--prune")

	// Sanity: orphaned SHA exists in ODB but is unreachable.
	assert.NoError(t, exec.Command("git", "-C", mirrorDir, "cat-file", "-e", orphanedSHA).Run())
	branchOut, _ := exec.Command("git", "-C", mirrorDir, "branch", "--contains", orphanedSHA).CombinedOutput()
	assert.Equal(t, "", strings.TrimSpace(string(branchOut)))

	// Key assertion: this fails with allowReachableSHA1InWant and passes with allowAnySHA1InWant.
	cmd := exec.Command("git", "-C", mirrorDir, "upload-pack", "--strict", ".")
	cmd.Stdin = strings.NewReader(
		fmt.Sprintf("0032want %s\n00000009done\n", orphanedSHA),
	)
	uploadOut, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("upload-pack rejected unreachable SHA (mirror config should allow it):\n%s", uploadOut)
	}
}

func TestFetchBackoff(t *testing.T) {
	base := 15 * time.Minute
	tests := []struct {
		name     string
		base     time.Duration
		failures int
		expected time.Duration
	}{
		{name: "NoFailures", base: base, failures: 0, expected: 0},
		{name: "NegativeFailures", base: base, failures: -1, expected: 0},
		{name: "FirstFailure", base: base, failures: 1, expected: 15 * time.Minute},
		{name: "SecondFailure", base: base, failures: 2, expected: 30 * time.Minute},
		{name: "ThirdFailure", base: base, failures: 3, expected: time.Hour},
		{name: "CappedAtOneHour", base: base, failures: 4, expected: time.Hour},
		{name: "CappedForManyFailures", base: base, failures: 64, expected: time.Hour},
		{name: "SmallBaseStillCaps", base: time.Second, failures: 40, expected: time.Hour},
		{name: "ZeroBaseUsesDefault", base: 0, failures: 1, expected: DefaultFetchInterval},
		{name: "BaseAboveCapIsCapped", base: 3 * time.Hour, failures: 1, expected: time.Hour},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, FetchBackoff(test.base, test.failures))
		})
	}
}

func TestRepositoryBackgroundFetchBackoff(t *testing.T) {
	base := 15 * time.Minute
	repo := &Repository{state: StateReady, fetchSem: make(chan struct{}, 1)}
	repo.fetchSem <- struct{}{}

	assert.Equal(t, time.Duration(0), repo.BackgroundFetchBackoff(base))

	repo.recordFetchOutcome(false)
	assert.Equal(t, 1, repo.FetchFailures())
	assert.True(t, repo.BackgroundFetchBackoff(base) > 14*time.Minute)

	repo.recordFetchOutcome(false)
	assert.Equal(t, 2, repo.FetchFailures())
	assert.True(t, repo.BackgroundFetchBackoff(base) > 29*time.Minute)

	for range 10 {
		repo.recordFetchOutcome(false)
	}
	assert.True(t, repo.BackgroundFetchBackoff(base) > 59*time.Minute)
	assert.True(t, repo.BackgroundFetchBackoff(base) <= time.Hour)

	repo.metaMu.Lock()
	repo.lastFetchAttempt = time.Now().Add(-2 * time.Hour)
	repo.metaMu.Unlock()
	assert.Equal(t, time.Duration(0), repo.BackgroundFetchBackoff(base))

	repo.recordFetchOutcome(true)
	assert.Equal(t, 0, repo.FetchFailures())
	assert.Equal(t, time.Duration(0), repo.BackgroundFetchBackoff(base))
	assert.True(t, !repo.LastFetch().IsZero())
}

func TestRepositoryCloneAuthBackoff(t *testing.T) {
	base := 15 * time.Minute
	repo := &Repository{state: StateEmpty}

	assert.Equal(t, time.Duration(0), repo.CloneAuthBackoff(base))

	repo.RecordCloneAuthFailure()
	assert.True(t, repo.CloneAuthBackoff(base) > 14*time.Minute)

	repo.RecordCloneAuthFailure()
	assert.True(t, repo.CloneAuthBackoff(base) > 29*time.Minute)

	repo.metaMu.Lock()
	repo.lastCloneAuthFailure = time.Now().Add(-2 * time.Hour)
	repo.metaMu.Unlock()
	assert.Equal(t, time.Duration(0), repo.CloneAuthBackoff(base))

	repo.RecordCloneAuthFailure()
	repo.MarkReady()
	assert.Equal(t, time.Duration(0), repo.CloneAuthBackoff(base))
}

func TestRepositoryFetchBackoffAcrossRealFetches(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(ctx))

	base := 15 * time.Minute
	assert.Equal(t, time.Duration(0), repo.BackgroundFetchBackoff(base))

	missing := filepath.Join(tmpDir, "missing.git")
	assert.NoError(t, exec.Command("git", "-C", clonePath, "remote", "set-url", "origin", missing).Run())

	assert.Error(t, repo.FetchVerified(ctx))
	assert.Equal(t, 1, repo.FetchFailures())
	assert.True(t, repo.BackgroundFetchBackoff(base) > base-time.Minute)
	assert.True(t, repo.BackgroundFetchBackoff(base) <= base)

	assert.Error(t, repo.FetchVerified(ctx))
	assert.Equal(t, 2, repo.FetchFailures())
	assert.True(t, repo.BackgroundFetchBackoff(base) > 2*base-time.Minute)
	assert.True(t, repo.BackgroundFetchBackoff(base) <= 2*base)

	assert.NoError(t, exec.Command("git", "-C", clonePath, "remote", "set-url", "origin", upstreamPath).Run())
	assert.NoError(t, repo.FetchVerified(ctx))
	assert.Equal(t, 0, repo.FetchFailures())
	assert.Equal(t, time.Duration(0), repo.BackgroundFetchBackoff(base))
}

func TestCommitLookupsRejectOptionsAndRevisionSyntax(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	barePath := createBareRepo(t, tmpDir)
	repo := &Repository{
		state:       StateReady,
		path:        barePath,
		upstreamURL: "https://example.com/test-repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	sideEffect := filepath.Join(tmpDir, "written-by-git")
	tests := []struct {
		name  string
		input string
		// option inputs must never be read as git options; revision inputs are
		// only rejected where the caller promises to pass object names.
		option bool
	}{
		{name: "OutputOption", input: "--output=" + sideEffect, option: true},
		{name: "UploadPackOption", input: "--upload-pack=/bin/sh", option: true},
		{name: "ShortOption", input: "-p", option: true},
		{name: "BatchOption", input: "--batch-all-objects", option: true},
		{name: "TextSearchRevision", input: ":/init"},
		{name: "RegexRevision", input: "HEAD^{/init}"},
		{name: "ReflogRevision", input: "HEAD@{0}"},
		{name: "SymbolicRevision", input: "HEAD"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, []string{tt.input}, repo.missingCommitsLocked(ctx, []string{tt.input}))
			_, err := os.Stat(sideEffect)
			assert.True(t, os.IsNotExist(err), "git wrote %s for input %q", sideEffect, tt.input)
		})
	}

	// Real object names still resolve, so the validation has not broken lookups.
	out, err := exec.Command("git", "-C", barePath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	head := strings.TrimSpace(string(out))
	assert.Zero(t, repo.missingCommitsLocked(ctx, []string{head}))
	assert.True(t, repo.HasCommit(ctx, head))
	// HasCommit resolves symbolic revisions by design, but an option must stay in
	// revision position rather than changing what git does.
	for _, tt := range tests {
		if !tt.option {
			continue
		}
		assert.False(t, repo.HasCommit(ctx, tt.input), "HasCommit resolved %q", tt.input)
		_, err := os.Stat(sideEffect)
		assert.True(t, os.IsNotExist(err), "git wrote %s for input %q", sideEffect, tt.input)
	}
}

func TestRepositoryRequestPathNotBlockedByLongReadLock(t *testing.T) {
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	manager, err := NewManager(ctx, Config{MirrorRoot: t.TempDir()}, nil)
	assert.NoError(t, err)
	repo := &Repository{
		state:         StateReady,
		config:        config,
		path:          t.TempDir(),
		upstreamURL:   "https://example.test/org/repo",
		fetchSem:      make(chan struct{}, 1),
		refCheckValid: true,
		lastRefCheck:  time.Now(),
	}
	repo.fetchSem <- struct{}{}

	held := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	go func() {
		_ = repo.WithReadLock(func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held

	done := make(chan struct{})
	go func() {
		defer close(done)
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		assert.NoError(t, err)
		assert.False(t, stale)
		repo.setLastFetch(time.Now())
		assert.False(t, repo.NeedsFetch(time.Hour))
		assert.Equal(t, StateReady, repo.State())
		assert.True(t, repo.BeginServe())
		assert.NoError(t, manager.MarkServed(repo))
		assert.False(t, repo.LastServed().IsZero())
		repo.EndServe()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("request-path bookkeeping blocked behind a held read lock")
	}
}

func TestRepository_FetchVerifiedDoesNotCoalesce(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(ctx))

	workPath := filepath.Join(tmpDir, "work")
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("y"), 0o644))
	for _, args := range [][]string{
		{"git", "-C", workPath, "commit", "-am", "update"},
		{"git", "-C", workPath, "push", upstreamPath, "HEAD"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	newSHAOut, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	newSHA := strings.TrimSpace(string(newSHAOut))

	holdSem := func(t *testing.T, fetch func() error) time.Time {
		t.Helper()
		release := make(chan struct{})
		acquired := make(chan struct{})
		peerFetchAt := make(chan time.Time, 1)
		holderDone := make(chan error, 1)
		go func() {
			holderDone <- repo.WithFetchExclusion(ctx, func() error {
				close(acquired)
				<-release
				err := repo.executeFetch(ctx, true)
				peerFetchAt <- repo.LastFetch()
				return err
			})
		}()
		<-acquired
		fetchDone := make(chan error, 1)
		go func() { fetchDone <- fetch() }()
		time.Sleep(50 * time.Millisecond)
		close(release)
		assert.NoError(t, <-holderDone)
		assert.NoError(t, <-fetchDone)
		return <-peerFetchAt
	}

	peerFetchAt := holdSem(t, func() error { return repo.Fetch(ctx) })
	assert.Equal(t, peerFetchAt, repo.LastFetch())
	assert.True(t, repo.HasCommit(ctx, newSHA))

	peerFetchAt = holdSem(t, func() error { return repo.FetchVerified(ctx) })
	assert.True(t, repo.LastFetch().After(peerFetchAt))
	assert.True(t, repo.HasCommit(ctx, newSHA))
}
