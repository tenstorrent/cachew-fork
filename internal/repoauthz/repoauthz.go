// Package repoauthz authorizes a client against an upstream repository using only that client's own credentials.
//
// cachew mirrors with its own credentials, so cached content would otherwise be readable by anyone. Every path that
// hands it out (git routes, OCI registries, object API) shares these primitives so they decide identically.
package repoauthz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alecthomas/errors"
	"golang.org/x/sync/singleflight"
)

const (
	// ProbeTimeout bounds one authorization probe; probes are on the request path, so a hung upstream fails closed.
	ProbeTimeout = 10 * time.Second

	// DefaultRequiresAuthTTL is how long a per-repo "requires authentication?" verdict is trusted before re-probing.
	//
	// Trade-off: a repo that just went private is served without a client check for up to one TTL (about the time a
	// permission change takes to reach most CI anyway), for at most one anonymous advertisement per repo per TTL.
	DefaultRequiresAuthTTL = 15 * time.Minute

	// verdictCacheLimit hard-caps the verdict cache.
	//
	// Keys are upstream URLs an unauthenticated client chooses, so pruning only expired entries would bound nothing
	// while a client keeps naming fresh repositories.
	verdictCacheLimit = 4096

	// verdictCacheTarget is where eviction trims to, so a full cache evicts in blocks rather than scanning per insert.
	verdictCacheTarget = verdictCacheLimit * 7 / 8

	// advertisementMediaType is the content type of a smart HTTP upload-pack ref advertisement.
	advertisementMediaType = "application/x-git-upload-pack-advertisement"

	// advertisementServiceHeader is the opening pkt-line's payload, after its four hex length digits.
	advertisementServiceHeader = "# service=git-upload-pack"

	// advertisementPrefixLimit is how much of a 200 is read to recognise an advertisement; the rest can be megabytes.
	advertisementPrefixLimit = 4 + len(advertisementServiceHeader)

	// maxProbeRedirects reimposes net/http's redirect limit, which a custom CheckRedirect replaces.
	maxProbeRedirects = 10
)

// An Outcome is the result of an authorization decision.
type Outcome string

const (
	// OutcomePublic means upstream serves the repository anonymously, so no client check was needed.
	OutcomePublic Outcome = "public"
	// OutcomeAllowed means upstream accepted the client's own credentials for this repository.
	OutcomeAllowed Outcome = "allowed"
	// OutcomeNoCredentials means the repository requires authentication and the request carried none.
	OutcomeNoCredentials Outcome = "no_credentials"
	// OutcomeRejected means upstream refused the client's credentials for this repository.
	OutcomeRejected Outcome = "rejected"
	// OutcomeProbeError means upstream could not be consulted, so the decision failed closed.
	OutcomeProbeError Outcome = "probe_error"
	// OutcomeInternalError means the repository could not be resolved locally.
	OutcomeInternalError Outcome = "internal_error"
	// OutcomeInvalidTarget means the target does not name the same repository the mirror would resolve it to.
	OutcomeInvalidTarget Outcome = "invalid_target"
)

// Allowed reports whether the outcome permits serving repository content.
func (o Outcome) Allowed() bool { return o == OutcomePublic || o == OutcomeAllowed }

// Respond writes the denial response for an outcome that does not permit serving, and nothing for one that does.
func Respond(w http.ResponseWriter, outcome Outcome) {
	switch outcome {
	case OutcomeNoCredentials:
		// Challenge so a real git client retries with credentials for cachew instead of giving up.
		w.Header().Set("WWW-Authenticate", `Basic realm="cachew"`)
		http.Error(w, "authentication required", http.StatusUnauthorized)

	case OutcomeRejected:
		http.Error(w, "forbidden", http.StatusForbidden)

	case OutcomeProbeError:
		http.Error(w, "upstream authorization check failed", http.StatusServiceUnavailable)

	case OutcomeInternalError:
		http.Error(w, "internal server error", http.StatusInternalServerError)

	case OutcomeInvalidTarget:
		http.Error(w, "invalid repository target", http.StatusBadRequest)

	case OutcomePublic, OutcomeAllowed:
	}
}

// A ProbeResult is what a ref advertisement probe learned about the credentials it carried.
type ProbeResult struct {
	// Status is the status of the final response, carried for logging.
	Status int
	// Advertised reports whether that response was an upload-pack ref advertisement rather than some other 200.
	Advertised bool
}

// GrantsRead reports whether the probe proves the credentials it carried may read the repository.
//
// A 200 alone is not proof: SSO portals and some hosts answer unauthorized requests with a 200 HTML login page, which
// would hand the client cachew's privately-populated mirror. 404 vs 403 is not distinguished, to avoid leaking names.
func (p ProbeResult) GrantsRead() bool { return p.Status == http.StatusOK && p.Advertised }

// ProbeRefs requests a smart-HTTP ref advertisement from upstream, sending a non-empty authorization verbatim.
//
// An advertisement is the narrowest idempotent upstream operation that proves read access, so it is safe per request.
func ProbeRefs(ctx context.Context, client *http.Client, upstreamURL, authorization string) (ProbeResult, error) {
	ctx, cancel := context.WithTimeout(ctx, ProbeTimeout)
	defer cancel()

	probeURL, err := advertisementURL(upstreamURL)
	if err != nil {
		return ProbeResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL, nil)
	if err != nil {
		return ProbeResult{}, errors.Wrap(err, "build authorization probe request")
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}

	// The caller's client is shared with other probes and the git proxy, so the redirect policy goes on a copy.
	probeClient := *client
	probeClient.CheckRedirect = stopAtForeignHost
	resp, err := probeClient.Do(req)
	if err != nil {
		return ProbeResult{}, errors.Wrap(err, "authorization probe request")
	}
	result := ProbeResult{Status: resp.StatusCode}
	if resp.StatusCode == http.StatusOK {
		result.Advertised = isAdvertisement(resp)
	}
	// Close without draining: only the opening pkt-line matters and the rest can be megabytes.
	_ = resp.Body.Close() //nolint:errcheck // nothing actionable on close of an undrained body
	return result, nil
}

// Cross-host redirects are not followed: net/http strips Authorization on them, silently making the probe anonymous.
//
// Returning the 3xx denies, since a redirect is not an advertisement. Same-host redirects are followed.
func stopAtForeignHost(req *http.Request, via []*http.Request) error { //nolint:privatedoc // security rationale
	if len(via) >= maxProbeRedirects {
		return errors.Errorf("stopped after %d redirects", maxProbeRedirects)
	}
	if req.URL.Host != via[len(via)-1].URL.Host {
		return http.ErrUseLastResponse
	}
	return nil
}

func isAdvertisement(resp *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != advertisementMediaType {
		return false
	}
	prefix, err := io.ReadAll(io.LimitReader(resp.Body, int64(advertisementPrefixLimit)))
	if err != nil || len(prefix) != advertisementPrefixLimit {
		return false
	}
	for _, c := range prefix[:4] {
		if !isHexDigit(c) {
			return false
		}
	}
	return string(prefix[4:]) == advertisementServiceHeader
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// advertisementURL derives the upload-pack ref advertisement URL for a repository URL.
//
// A query, fragment or userinfo is refused, not dropped: a stray "?" or "#" could retarget the probe (landing page,
// receive-pack) whose 200 proves nothing, and guessing lets this drift from the mirror's own URL derivation.
func advertisementURL(upstreamURL string) (string, error) {
	parsed, err := url.Parse(upstreamURL)
	if err != nil {
		return "", errors.Errorf("parse upstream URL %q: %w", upstreamURL, err)
	}
	switch {
	case parsed.Scheme != "https" && parsed.Scheme != "http":
		return "", errors.Errorf("upstream URL %q is not an HTTP URL", upstreamURL)

	case parsed.Host == "" || parsed.Path == "" || parsed.Path == "/":
		return "", errors.Errorf("upstream URL %q does not name a repository", upstreamURL)

	case parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.User != nil:
		return "", errors.Errorf("upstream URL %q is not a plain repository URL", upstreamURL)
	}

	probe := *parsed
	probe.Path = strings.TrimSuffix(parsed.Path, ".git") + ".git/info/refs"
	if parsed.RawPath != "" {
		probe.RawPath = strings.TrimSuffix(parsed.RawPath, ".git") + ".git/info/refs"
	}
	probe.RawQuery = "service=git-upload-pack"
	return probe.String(), nil
}

// A Probe reports whether upstream grants read access to target to a request carrying authorization.
//
// An empty authorization probes anonymous access. An error means upstream could not be consulted, and fails closed.
type Probe func(ctx context.Context, client *http.Client, target, authorization string) (bool, error)

// ProbeGitRefs is the Probe for git repositories, proving access with a ref advertisement.
func ProbeGitRefs(ctx context.Context, client *http.Client, upstreamURL, authorization string) (bool, error) {
	result, err := ProbeRefs(ctx, client, upstreamURL, authorization)
	return result.GrantsRead(), err
}

// An Authorizer decides whether a client may read a repository, caching the anonymous visibility verdict.
//
// By default the per-client decision is never cached: a cache keyed on anything but the exact credential would reopen
// the confused-deputy hole for the entries' lifetime. NewProbeAuthorizer can opt in to caching grants keyed on it.
type Authorizer struct {
	client   atomic.Pointer[http.Client]
	probe    Probe
	ttl      time.Duration
	allowTTL time.Duration
	probes   *singleflight.Group

	mu       sync.Mutex
	verdicts map[string]verdict
	allows   map[string]time.Time
}

type verdict struct {
	requiresAuth bool
	probedAt     time.Time
}

// NewAuthorizer returns an Authorizer probing git repositories with client and trusting each visibility verdict for ttl.
//
// A nil client uses http.DefaultClient; a zero ttl uses DefaultRequiresAuthTTL.
func NewAuthorizer(client *http.Client, ttl time.Duration) *Authorizer {
	return NewProbeAuthorizer(client, ProbeGitRefs, ttl, 0)
}

// NewProbeAuthorizer returns an Authorizer deciding with probe, also trusting a client's grant for allowTTL.
//
// Grants are keyed on a hash of the exact Authorization header and the target, so no client can reuse another's, and a
// revoked credential keeps working for at most allowTTL. A zero allowTTL never caches grants.
func NewProbeAuthorizer(client *http.Client, probe Probe, ttl, allowTTL time.Duration) *Authorizer {
	if ttl == 0 {
		ttl = DefaultRequiresAuthTTL
	}
	a := &Authorizer{
		probe:    probe,
		ttl:      ttl,
		allowTTL: allowTTL,
		probes:   &singleflight.Group{},
		verdicts: map[string]verdict{},
		allows:   map[string]time.Time{},
	}
	a.SetHTTPClient(client)
	return a
}

// SetHTTPClient replaces the client used for upstream probes; nil restores http.DefaultClient.
func (a *Authorizer) SetHTTPClient(client *http.Client) {
	if client == nil {
		client = http.DefaultClient
	}
	a.client.Store(client)
}

// Authorize reports whether the client's verbatim Authorization header grants read access to upstreamURL.
//
// The error only explains an OutcomeProbeError for logging; the outcome alone is enough to decide.
func (a *Authorizer) Authorize(ctx context.Context, upstreamURL, authorization string) (Outcome, error) {
	requiresAuth, err := a.RequiresAuth(ctx, upstreamURL)
	if err != nil {
		return OutcomeProbeError, errors.WithStack(err)
	}
	if !requiresAuth {
		return OutcomePublic, nil
	}
	if authorization == "" {
		return OutcomeNoCredentials, nil
	}
	if a.allowTTL <= 0 {
		granted, err := a.probe(ctx, a.client.Load(), upstreamURL, authorization)
		return clientOutcome(granted, err)
	}

	key := grantKey(upstreamURL, authorization)
	if a.granted(key) {
		return OutcomeAllowed, nil
	}
	probeCtx := context.WithoutCancel(ctx)
	result, err, _ := a.probes.Do(key, func() (any, error) {
		if a.granted(key) {
			return true, nil
		}
		granted, err := a.probe(probeCtx, a.client.Load(), upstreamURL, authorization)
		if err == nil && granted {
			a.storeGrant(key)
		}
		return granted, err
	})
	granted, _ := result.(bool) //nolint:errcheck // a failed assertion reads as not granted
	return clientOutcome(granted, err)
}

func clientOutcome(granted bool, err error) (Outcome, error) {
	if err != nil {
		return OutcomeProbeError, errors.Wrap(err, "probe client access")
	}
	if !granted {
		return OutcomeRejected, nil
	}
	return OutcomeAllowed, nil
}

// grantKey hashes the credential so the cache never holds it, and separates it from visibility keys, which are URLs.
func grantKey(target, authorization string) string { //nolint:privatedoc // explains the key's safety
	sum := sha256.Sum256([]byte(authorization))
	return "grant\x00" + hex.EncodeToString(sum[:]) + "\x00" + target
}

// RequiresAuth reports whether upstream refuses anonymous access, reusing a fresh cached verdict.
//
// An unreachable upstream must not read as "public": callers get an error and fail closed.
func (a *Authorizer) RequiresAuth(ctx context.Context, upstreamURL string) (bool, error) {
	if requiresAuth, fresh := a.cached(upstreamURL); fresh {
		return requiresAuth, nil
	}

	// Detach so one client disconnecting does not cancel a probe other requests share.
	probeCtx := context.WithoutCancel(ctx)
	result, err, _ := a.probes.Do(upstreamURL, func() (any, error) {
		if requiresAuth, fresh := a.cached(upstreamURL); fresh {
			return requiresAuth, nil
		}
		granted, err := a.probe(probeCtx, a.client.Load(), upstreamURL, "")
		if err != nil {
			return nil, errors.WithStack(err)
		}
		requiresAuth := !granted
		a.store(upstreamURL, requiresAuth)
		return requiresAuth, nil
	})
	if err != nil {
		return true, errors.Wrap(err, "probe upstream visibility")
	}
	requiresAuth, ok := result.(bool)
	if !ok {
		return true, errors.New("unexpected probe result type")
	}
	return requiresAuth, nil
}

func (a *Authorizer) cached(upstreamURL string) (requiresAuth, fresh bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.verdicts[upstreamURL]
	if !ok || time.Since(v.probedAt) >= a.ttl {
		return false, false
	}
	return v.requiresAuth, true
}

func (a *Authorizer) store(upstreamURL string, requiresAuth bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.verdicts) >= verdictCacheLimit {
		evictOldest(a.verdicts, a.ttl, func(v verdict) time.Time { return v.probedAt })
	}
	a.verdicts[upstreamURL] = verdict{requiresAuth: requiresAuth, probedAt: time.Now()}
}

func (a *Authorizer) granted(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	at, ok := a.allows[key]
	return ok && time.Since(at) < a.allowTTL
}

func (a *Authorizer) storeGrant(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.allows) >= verdictCacheLimit {
		evictOldest(a.allows, a.allowTTL, func(at time.Time) time.Time { return at })
	}
	a.allows[key] = time.Now()
}

// Evicting a live entry only costs a re-probe, never a weaker decision, since every probe fails closed.
func evictOldest[V any](entries map[string]V, ttl time.Duration, at func(V) time.Time) { //nolint:privatedoc // eviction safety
	for key, v := range entries {
		if time.Since(at(v)) >= ttl {
			delete(entries, key)
		}
	}
	if len(entries) <= verdictCacheTarget {
		return
	}
	keys := slices.Collect(maps.Keys(entries))
	slices.SortFunc(keys, func(x, y string) int {
		return at(entries[x]).Compare(at(entries[y]))
	})
	for _, key := range keys[:len(keys)-verdictCacheTarget] {
		delete(entries, key)
	}
}
