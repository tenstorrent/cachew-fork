package git

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/alecthomas/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
)

// authorizeServe decides whether the request may be served, writing the denial response when not.
//
// Mirrors are filled with cachew's credentials, so private repositories re-check the client's own credentials
// upstream on every request. Not cached: a cache would reopen the confused-deputy hole for its lifetime.
func (s *Strategy) authorizeServe(w http.ResponseWriter, r *http.Request, host, pathValue string) bool {
	repoPath, gated := repoPathForRequest(r, pathValue)
	// Ahead of DisableUpstreamAuthz, which skips credential checks, not checking the target names its mirror.
	if gated && s.denyNonCanonicalRepoPath(w, r, host, repoPath, pathValue) {
		return false
	}
	if !gated || s.config.DisableUpstreamAuthz {
		return true
	}

	upstreamURL := "https://" + host + "/" + repoPath
	repoName := host + "/" + repoPath
	ctx, span := tracer.Start(r.Context(), "git.authorize_serve",
		trace.WithAttributes(
			attribute.String("cachew.operation", "authorize_serve"),
			attribute.String("cachew.repository", repoName),
		),
	)
	defer span.End()
	logger := logging.FromContext(ctx)
	start := time.Now()

	outcome := repoauthz.Outcome("denied")
	defer func() {
		span.SetAttributes(attribute.String("cachew.authz_outcome", string(outcome)))
		s.metrics.recordAuthzCheck(ctx, repoName, string(outcome), time.Since(start))
	}()

	outcome, err := s.authz.Authorize(ctx, upstreamURL, r.Header.Get("Authorization"))
	if err != nil {
		logger.WarnContext(ctx, "Upstream authorization probe failed, denying", "upstream", upstreamURL, "error", err)
	}
	switch outcome {
	case repoauthz.OutcomeNoCredentials:
		logger.InfoContext(ctx, "Denying unauthenticated request for auth-required repository", "upstream", upstreamURL)

	case repoauthz.OutcomeRejected:
		logger.InfoContext(ctx, "Denying request, client credentials rejected by upstream", "upstream", upstreamURL)

	case repoauthz.OutcomePublic, repoauthz.OutcomeAllowed, repoauthz.OutcomeProbeError,
		repoauthz.OutcomeInternalError, repoauthz.OutcomeInvalidTarget:
	}
	if !outcome.Allowed() {
		repoauthz.Respond(w, outcome)
		return false
	}
	return true
}

// denyNonCanonicalRepoPath denies a gated request whose repository path does not name its mirror.
//
// Reported as an invalid target, not an internal error: failures are residual ".git"-style request properties.
func (s *Strategy) denyNonCanonicalRepoPath(w http.ResponseWriter, r *http.Request, host, repoPath, pathValue string) bool { //nolint:privatedoc // explains the outcome choice
	err := validateCanonicalRepoPath(host, repoPath)
	if err == nil {
		return false
	}
	ctx := r.Context()
	logging.FromContext(ctx).WarnContext(ctx, "Denying request, repository target does not name its own mirror",
		"host", host, "path", pathValue, "error", err)
	s.metrics.recordAuthzCheck(ctx, host+"/"+repoPath, string(repoauthz.OutcomeInvalidTarget), 0)
	repoauthz.Respond(w, repoauthz.OutcomeInvalidTarget)
	return true
}

// validateRepoTarget rejects targets that could resolve to a different repository than the one authorized.
//
// url.Parse keeps ".." (and %2f in {host}) where filepath.Join collapses it, and empty or "." segments alias
// one mirror under several URLs. Rejecting, not normalising, keeps the two derivations trivially equal.
func validateRepoTarget(host, pathValue string) error {
	if host == "" {
		return errors.New("empty host")
	}
	for _, segment := range append([]string{host}, strings.Split(pathValue, "/")...) {
		switch {
		case segment == "":
			return errors.Errorf("empty path segment in %q", host+"/"+pathValue)

		case segment == "." || segment == "..":
			return errors.Errorf("path traversal segment %q in %q", segment, host+"/"+pathValue)

		// ".git"-stripping turns a bare ".git" into an empty identity that no longer names the mirror.
		case segment == ".git":
			return errors.Errorf("bare %q segment in %q", segment, host+"/"+pathValue)

		case strings.ContainsAny(segment, `/\`):
			return errors.Errorf("path separator in segment %q of %q", segment, host+"/"+pathValue)

		case strings.ContainsFunc(segment, func(r rune) bool { return r < 0x20 || r == 0x7f }):
			return errors.Errorf("control character in segment of %q", host+"/"+pathValue)
		}
	}
	return validateResolvesToSameRepo(host, pathValue)
}

// resolvesToSameRepo refuses targets whose request and gitclone repository derivations disagree.
//
// url.Parse decodes escapes again (%252e becomes "..") and splits off ? and #, so require a byte-identical
// round trip. allowGitSuffix permits the one ".git" gitclone strips, which raw client paths may carry.
func resolvesToSameRepo(host, target string, allowGitSuffix bool) error { //nolint:privatedoc // explains a security invariant
	identity := host + "/" + target
	resolved, err := gitclone.RepoPathFromURL("https://" + identity)
	if err != nil {
		return errors.Errorf("target %q does not resolve to a repository: %w", identity, err)
	}
	want := identity
	if allowGitSuffix {
		want = strings.TrimSuffix(identity, ".git")
	}
	// gitclone builds an OS path; compare segments, not the separator Windows would use.
	if filepath.ToSlash(resolved) != want {
		return errors.Errorf("target %q resolves to a different repository (%q)", identity, resolved)
	}
	return nil
}

// validateResolvesToSameRepo checks a raw client path, where a trailing ".git" is convention, not divergence.
func validateResolvesToSameRepo(host, pathValue string) error { //nolint:privatedoc // explains why ".git" is allowed
	return resolvesToSameRepo(host, pathValue, true)
}

// validateCanonicalRepoPath refuses a repository path that is not already its mirror's canonical name.
//
// Both repoPathForRequest and gitclone strip a ".git", so "repo.git.git" would authorize "repo.git" but serve
// "repo". No ".git" is tolerated: stripping all of them instead would break on ".git.git".
func validateCanonicalRepoPath(host, repoPath string) error { //nolint:privatedoc // explains a security invariant
	return resolvesToSameRepo(host, repoPath, false)
}

// repoPathForRequest returns a request's repository path and whether it is gated (mirror-served).
//
// Pass-through requests carry the client's credentials, so upstream enforces them. Check order MUST match
// handleRequest's dispatch, else receive-pack exclusion could de-gate requests served from the mirror.
func repoPathForRequest(r *http.Request, pathValue string) (repoPath string, gated bool) { //nolint:privatedoc // documents an ordering invariant
	if base, ok := strings.CutSuffix(pathValue, EnsureRefsPath); ok {
		return strings.TrimSuffix(base, ".git"), true
	}
	for _, suffix := range []string{"/snapshot.tar.zst", "/snapshot.bundle", "/lfs-snapshot.tar.zst"} {
		if base, ok := strings.CutSuffix(pathValue, suffix); ok {
			return ExtractRepoPath(base), true
		}
	}
	if r.URL.Query().Get("service") == "git-receive-pack" || strings.HasSuffix(pathValue, "/git-receive-pack") {
		return "", false
	}
	if isGitRequest(pathValue) {
		return ExtractRepoPath(pathValue), true
	}
	return "", false
}

// mayUseServiceCredentials reports whether cachew's credentials may replace the client's upstream.
//
// Deliberately the gating predicate: only gated paths have checked the client, and on pass-through paths
// (push, LFS) cachew's credentials would let anyone write as cachew.
func mayUseServiceCredentials(r *http.Request, pathValue string) bool { //nolint:privatedoc // explains a security coupling
	_, gated := repoPathForRequest(r, pathValue)
	return gated
}

// backgroundFetchAllowed reports whether a proactive, credentialed background fetch may run now.
//
// Auth-required repositories are excluded: with no client to authorize, they refresh only on authorized requests.
func (s *Strategy) backgroundFetchAllowed(ctx context.Context, repo *gitclone.Repository) bool { //nolint:privatedoc // explains a security exclusion
	if !s.fetchBackoffElapsed(ctx, repo) {
		return false
	}
	return s.proactiveUpstreamContactAllowed(ctx, repo)
}

// proactiveUpstreamContactAllowed reports whether cachew may contact upstream unprompted with its credentials.
//
// The authorization half of backgroundFetchAllowed, for proactive contacts that have no fetch backoff.
func (s *Strategy) proactiveUpstreamContactAllowed(ctx context.Context, repo *gitclone.Repository) bool { //nolint:privatedoc // explains why it is split out
	if s.config.DisableUpstreamAuthz {
		return true
	}
	requiresAuth, err := s.authz.RequiresAuth(ctx, repo.UpstreamURL())
	if err != nil {
		logging.FromContext(ctx).WarnContext(ctx, "Skipping background fetch, visibility probe failed",
			"upstream", repo.UpstreamURL(), "error", err)
		s.metrics.recordBackgroundFetchSkip(ctx, repo.UpstreamURL(), "probe_error")
		return false
	}
	if requiresAuth {
		logging.FromContext(ctx).DebugContext(ctx, "Skipping proactive background fetch for auth-required repository",
			"upstream", repo.UpstreamURL())
		s.metrics.recordBackgroundFetchSkip(ctx, repo.UpstreamURL(), "requires_auth")
		return false
	}
	return true
}

func (s *Strategy) fetchBackoffElapsed(ctx context.Context, repo *gitclone.Repository) bool {
	wait := repo.BackgroundFetchBackoff(s.cloneManager.Config().FetchInterval)
	if wait <= 0 {
		return true
	}
	logging.FromContext(ctx).InfoContext(ctx, "Skipping background fetch, backing off after failures",
		"upstream", repo.UpstreamURL(), "failures", repo.FetchFailures(), "retry_in", wait)
	s.metrics.recordBackgroundFetchSkip(ctx, repo.UpstreamURL(), "backoff")
	return false
}
