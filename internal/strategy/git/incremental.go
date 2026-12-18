package git

import (
	"context"
	"net/http"
	"strings"

	"github.com/alecthomas/errors"

	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/logging"
)

// Incremental pull-through outcome values, recorded on the incrementalServeTotal counter.
//
// local_hit and fetched are served locally; every other outcome forwards the request upstream.
const (
	incrementalLocalHit            = "local_hit"
	incrementalFetched             = "fetched"
	incrementalFallbackFetchFailed = "fallback_fetch_failed"
	incrementalFallbackMissing     = "fallback_missing"
	// fallback_local_error is a local missing-object check failure, kept apart from upstream fetch failures.
	incrementalFallbackLocalError = "fallback_local_error"
	// client_gone means the request was cancelled before the fetch path completed; not an upstream failure.
	incrementalClientGone = "client_gone"
	// client_gone_after_fetch means the client left after a fetch that may have updated the mirror.
	incrementalClientGoneAfterFetch = "client_gone_after_fetch"
	// fallback_not_our_ref means wants were cleared but the backend still said "not our ref", forcing passthrough.
	//
	// Separate so those passthroughs stay out of the local_hit/fetched success counts.
	incrementalFallbackNotOurRef = "fallback_not_our_ref"
	// fallback_stale_commit_graph means the commit-graph indexed commits missing from the object store.
	//
	// Separate because it is a mirror-integrity fault, and its rate shows whether the repair is keeping up.
	incrementalFallbackStaleCommitGraph = "fallback_stale_commit_graph"
)

func classifyMissingErr(ctx context.Context, err error, wrapMsg string) (string, error) {
	if ctx.Err() != nil {
		return incrementalClientGone, errors.Wrap(ctx.Err(), wrapMsg)
	}
	return incrementalFallbackLocalError, errors.Wrap(err, wrapMsg)
}

// isUploadPackPost is also the denominator for the incrementalEligibleTotal counter.
func isUploadPackPost(r *http.Request, pathValue string) bool { //nolint:privatedoc // ties the predicate to a metric
	return r.Method == http.MethodPost && strings.HasSuffix(pathValue, "/git-upload-pack")
}

// incrementalParse extracts want OIDs and whether the body has v2 want-ref lines from an upload-pack POST.
//
// Empty wants skip the incremental path, as the normal serve path is the safe default. wantRefs ask the mirror to
// resolve ref names, which callers must not trust unless the mirror's refs are known fresh.
func incrementalParse(r *http.Request, pathValue string, body []byte) (wants []string, wantRefs bool) {
	if !isUploadPackPost(r, pathValue) {
		return nil, false
	}
	gzipEncoded := strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip")
	req, err := ParseUploadPackRequest(body, gzipEncoded)
	if err != nil {
		logger := logging.FromContext(r.Context())
		if errors.Is(err, errBodyTooLarge) {
			// A well-formed fetch we declined, so warn loudly enough to notice if real clients trip the limit.
			logger.WarnContext(r.Context(), "Skipping incremental path: upload-pack body exceeds parse limit",
				"parse_limit", uploadPackParseLimit, "body_bytes", len(body), "path", pathValue)
			return nil, false
		}
		logger.DebugContext(r.Context(), "Skipping incremental path: upload-pack parse failed", "error", err)
		return nil, false
	}
	if req.LsRefs {
		return nil, false
	}
	return req.Wants, req.WantRefs
}

// ensureWantsAvailable makes sure the mirror contains every wanted object, fetching the delta if needed.
//
// Callers must forward upstream on error or incrementalFallbackMissing. Amplification is bounded by the
// RefCheckInterval cooldown, since freshness covers only refs/heads/* and says nothing about refs/pull or tags.
func (s *Strategy) ensureWantsAvailable(ctx context.Context, repo *gitclone.Repository, wants []string) (string, error) {
	missing, err := repo.MissingObjects(ctx, wants)
	if err != nil {
		return classifyMissingErr(ctx, err, "check missing objects")
	}
	if len(missing) == 0 {
		return incrementalLocalHit, nil
	}
	// Skip within the cooldown to avoid amplifying traffic, but coalesce onto an in-flight fetch rather than skip it.
	if !repo.NeedsFetch(s.cloneManager.Config().RefCheckInterval) && !repo.FetchInFlight() {
		return incrementalFallbackMissing, nil
	}

	// Detached so a client disconnect leaves the delta fetch running under IncrementalFetchTimeout.
	base := context.WithoutCancel(ctx)
	hctx, cancel := context.WithTimeout(base, s.config.IncrementalFetchTimeout)
	defer cancel()
	// Half the budget, so the verified attempt has room if the holder we waited on did not fetch.
	fctx, fcancel := context.WithTimeout(hctx, s.config.IncrementalFetchTimeout/2)
	defer fcancel()

	// First attempt coalesces with any in-flight fetch, waiting the whole fctx since fetches serialize anyway.
	//
	// lastFetchBefore lets a waiter (fetched=false) see that a real fetch finished while it waited, so waiters on an
	// unresolvable want don't each run their own guaranteed fetch below.
	lastFetchBefore := repo.LastFetch()
	fetched, err := s.doFetchReporting(fctx, repo)
	if err != nil {
		return incrementalFallbackFetchFailed, errors.Wrap(err, "fetch for incremental pull-through")
	}
	if !fetched && repo.LastFetch().After(lastFetchBefore) {
		fetched = true
	}

	// The wait ignores client disconnects, so classify one here before MissingObjects reports fallback_local_error.
	if err := ctx.Err(); err != nil {
		return incrementalClientGoneAfterFetch, errors.Wrap(err, "client gone after incremental fetch")
	}

	// Re-check under the request context; the wait may have exhausted fctx, and cat-file is local and fast.
	missing, err = repo.MissingObjects(ctx, wants)
	if err != nil {
		return classifyMissingErr(ctx, err, "re-check missing objects after fetch")
	}
	if len(missing) == 0 {
		return incrementalFetched, nil
	}

	// If this call fetched, upstream lacks the object and a retry would only amplify traffic.
	//
	// A guaranteed fetch is worth it only after coalescing onto a holder that may not have fetched, like a snapshot.
	if fetched {
		return incrementalFallbackMissing, nil
	}

	// Second attempt fetches only if wants are still missing, as a peer may have delivered them.
	//
	// Re-check the cooldown first: coalescing onto a failed fetch also reports fetched=false, so in an outage every
	// waiter would otherwise serialize its own fetch behind the semaphore.
	if !repo.NeedsFetch(s.cloneManager.Config().RefCheckInterval) {
		return incrementalFallbackMissing, nil
	}
	if err := s.doFetchVerifiedIfAbsent(hctx, repo, wants); err != nil {
		return incrementalFallbackFetchFailed, errors.Wrap(err, "verified fetch for incremental pull-through")
	}

	// Classify a disconnect here, or the re-check reports client_gone and queues an unneeded forced fetch.
	if err := ctx.Err(); err != nil {
		return incrementalClientGoneAfterFetch, errors.Wrap(err, "client gone after verified incremental fetch")
	}

	// As above, use the request context rather than the possibly-exhausted fetch budget.
	missing, err = repo.MissingObjects(ctx, wants)
	if err != nil {
		return classifyMissingErr(ctx, err, "re-check missing objects after verified fetch")
	}
	if len(missing) > 0 {
		// The want is not reachable from any upstream ref (e.g. force-pushed away).
		return incrementalFallbackMissing, nil
	}
	return incrementalFetched, nil
}

// incrementalOutcomeAfterServe reclassifies an outcome once the local serve's result is known.
//
// A commit-graph rewrite fetches nothing, so the original outcome stands; after "not our ref" only a fetch serves.
// A request that still ends upstream must not count as a local_hit or fetched success.
func incrementalOutcomeAfterServe(outcome string, fallback backendFallback, served bool) string { //nolint:privatedoc // explains the reclassification rules
	switch {
	case outcome == "":
		return ""
	case fallback == backendServed, fallback == backendStaleCommitGraph && served:
		return outcome
	case fallback == backendStaleCommitGraph:
		return incrementalFallbackStaleCommitGraph
	case served:
		return incrementalFetched
	default:
		return incrementalFallbackNotOurRef
	}
}
