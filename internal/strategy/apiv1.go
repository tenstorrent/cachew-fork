package strategy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/alecthomas/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/tenstorrent/internal-cachew/internal/cache"
	"github.com/tenstorrent/internal-cachew/internal/gitobject"
	"github.com/tenstorrent/internal-cachew/internal/gomodobject"
	"github.com/tenstorrent/internal-cachew/internal/httputil"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/metrics"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
)

// RegisterAPIV1 registers the object API, authorizing reads of reserved namespaces with authz.
//
// Sharing authz with the owning strategies keeps a repository's visibility verdict from being
// probed and cached once per entry point.
func RegisterAPIV1(r *Registry, authz *repoauthz.Authorizer) {
	Register(r, "apiv1", "The stable API of the cache server.",
		func(ctx context.Context, config APIV1Config, cache cache.Cache, mux Mux) (*APIV1, error) {
			return NewAPIV1(ctx, config, cache, mux, authz, r)
		})
}

var _ Strategy = (*APIV1)(nil)

// APIV1Config configures the object API.
type APIV1Config struct {
	DisableGitObjectAuthz bool `hcl:"disable-git-object-authz,optional" help:"Disable per-request client authorization of reads of git strategy objects through this API (GET/HEAD /api/v1/object/git/<key>). Independent of the git strategy's disable-upstream-authz, which gates only its own /git/ routes. Unsafe: any client that can reach the object API can then read snapshots, bundles and mirror archives of any mirrored private repo." default:"false"`
}

// The APIV1 strategy represents v1 of the proxy API.
type APIV1 struct {
	config     APIV1Config
	cache      cache.Cache
	logger     *slog.Logger
	authz      *repoauthz.Authorizer
	ociAuthz   *repoauthz.Authorizer
	strategies *Registry
}

// NewAPIV1 creates the object API.
//
// A nil authz gets a private Authorizer, only right standalone: cachewd shares one across strategies.
// strategies only tells strategy-owned namespaces from general storage; nil means none are owned.
func NewAPIV1(
	ctx context.Context, config APIV1Config, cache cache.Cache, mux Mux, authz *repoauthz.Authorizer, strategies *Registry,
) (*APIV1, error) {
	if authz == nil {
		authz = repoauthz.NewAuthorizer(nil, 0)
	}
	s := &APIV1{
		config:     config,
		logger:     logging.FromContext(ctx),
		cache:      cache,
		authz:      authz,
		ociAuthz:   newOCIAuthorizer(time.Minute),
		strategies: strategies,
	}
	var objectAPIAuthzDisabled int64
	if config.DisableGitObjectAuthz {
		objectAPIAuthzDisabled = 1
		s.logger.WarnContext(ctx, "Authorization of git object reads is disabled, any client reaching the object API can read private repository snapshots")
	}
	metrics.NewConstGauge(otel.Meter("cachew.apiv1"), "cachew.authz.disabled", "",
		"1 if a client-authorization escape hatch is enabled for this check, 0 otherwise. check identifies which: upstream (git strategy's disable-upstream-authz), object_api (apiv1's disable-git-object-authz)",
		objectAPIAuthzDisabled, attribute.String("check", "object_api"))
	mux.Handle("GET /api/v1/object/{namespace}/{key}", http.HandlerFunc(s.getObject))
	mux.Handle("HEAD /api/v1/object/{namespace}/{key}", http.HandlerFunc(s.statObject))
	mux.Handle("POST /api/v1/object/{namespace}/{key}", http.HandlerFunc(s.putObject))
	mux.Handle("PATCH /api/v1/object/{namespace}/{key}", http.HandlerFunc(s.updateObjectMetadata))
	mux.Handle("DELETE /api/v1/object/{namespace}/{key}", http.HandlerFunc(s.deleteObject))
	mux.Handle("POST /api/v1/object/{namespace}/{key}/invalidate", http.HandlerFunc(s.invalidateObject))
	mux.Handle("GET /api/v1/stats", http.HandlerFunc(s.getStats))
	mux.Handle("GET /api/v1/namespaces", http.HandlerFunc(s.getNamespaces))
	return s, nil
}

func (d *APIV1) String() string { return "default" }

func (d *APIV1) statObject(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}

	if !d.authorizeObject(w, r, namespace, key) {
		return
	}

	namespacedCache := d.cache.Namespace(namespace)
	headers, err := namespacedCache.Stat(r.Context(), key, httputil.ConditionalOptions(r)...)
	if httputil.ServeCacheStat(w, headers, err) {
		return
	}
	if errors.Is(err, os.ErrNotExist) {
		http.Error(w, "Cache object not found", http.StatusNotFound)
		return
	}
	d.httpError(w, http.StatusInternalServerError, err, "Failed to open cache object", "key", key)
}

func (d *APIV1) getObject(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}

	if !d.authorizeObject(w, r, namespace, key) {
		return
	}

	namespacedCache := d.cache.Namespace(namespace)
	cr, headers, err := namespacedCache.Open(r.Context(), key, httputil.ConditionalOptions(r)...)
	if handled, _, serveErr := httputil.ServeCacheHit(w, headers, cr, err); handled {
		if serveErr != nil {
			d.logger.ErrorContext(r.Context(), "Failed to serve cache object", "error", serveErr, "key", key)
		}
		return
	}
	if errors.Is(err, os.ErrNotExist) {
		http.Error(w, "Cache object not found", http.StatusNotFound)
		return
	}
	d.httpError(w, http.StatusInternalServerError, err, "Failed to open cache object", "key", key)
}

func (d *APIV1) putObject(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}

	if !d.authorizeObject(w, r, namespace, key) {
		return
	}

	ttl, err := parseTTLHeader(r)
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid Time-To-Live header format, must be in Go duration format eg. 1h")
		return
	}

	// Extract and filter headers from request
	headers := apiObjectHeaders(r.Header)
	var opts []cache.Option
	if etag := headers.Get(cache.ETagKey); etag != "" {
		rawETag, err := cache.RawETagFromHeader(etag)
		if err != nil {
			d.httpError(w, http.StatusBadRequest, err, "Invalid ETag header")
			return
		}
		opts = append(opts, cache.WithETag(rawETag))
		headers.Del(cache.ETagKey)
	}

	namespacedCache := d.cache.Namespace(namespace)
	cw, err := namespacedCache.Create(r.Context(), key, headers, ttl, opts...)
	if err != nil {
		d.httpError(w, http.StatusInternalServerError, err, "Failed to create cache writer", "key", key)
		return
	}

	if _, err := io.Copy(cw, r.Body); err != nil {
		d.httpError(w, http.StatusInternalServerError, errors.Join(err, cw.Abort(err)), "Failed to copy request body to cache writer")
		return
	}

	if err := cw.Close(); err != nil {
		d.httpError(w, http.StatusInternalServerError, err, "Failed to close cache writer")
		return
	}
}

func (d *APIV1) updateObjectMetadata(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}
	if !d.authorizeObject(w, r, namespace, key) {
		return
	}
	ttl, err := parseTTLHeader(r)
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid Time-To-Live header format, must be in Go duration format eg. 1h")
		return
	}
	headers := apiObjectHeaders(r.Header)
	if headers.Get(cache.ETagKey) != "" {
		http.Error(w, "ETag cannot be updated", http.StatusBadRequest)
		return
	}

	err = d.cache.Namespace(namespace).UpdateMetadata(r.Context(), key, headers, ttl, httputil.ConditionalOptions(r)...)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, os.ErrNotExist):
		http.Error(w, "Cache object not found", http.StatusNotFound)
	case errors.Is(err, cache.ErrPreconditionFailed):
		http.Error(w, "Precondition failed", http.StatusPreconditionFailed)
	default:
		d.httpError(w, http.StatusInternalServerError, err, "Failed to update cache object metadata", "key", key)
	}
}

func parseTTLHeader(r *http.Request) (time.Duration, error) {
	ttlh := r.Header.Get("Time-To-Live")
	if ttlh == "" {
		return 0, nil
	}
	ttl, err := time.ParseDuration(ttlh)
	return ttl, errors.WithStack(err)
}

func apiObjectHeaders(headers http.Header) http.Header {
	skip := slices.Concat(httputil.TransportHeaders, httputil.CredentialHeaders,
		gitobject.MetadataHeaders, gomodobject.MetadataHeaders)
	return httputil.FilterHeaders(headers, skip...)
}

func (d *APIV1) deleteObject(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}

	if !d.authorizeObject(w, r, namespace, key) {
		return
	}

	namespacedCache := d.cache.Namespace(namespace)
	err = namespacedCache.Delete(r.Context(), key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "Cache object not found", http.StatusNotFound)
			return
		}
		d.httpError(w, http.StatusInternalServerError, err, "Failed to delete cache object", "key", key)
		return
	}
}

func (d *APIV1) invalidateObject(w http.ResponseWriter, r *http.Request) {
	namespace, err := cache.ParseNamespace(r.PathValue("namespace"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid namespace")
		return
	}
	key, err := cache.ParseKey(r.PathValue("key"))
	if err != nil {
		d.httpError(w, http.StatusBadRequest, err, "Invalid key")
		return
	}

	if !d.authorizeObject(w, r, namespace, key) {
		return
	}

	namespacedCache := d.cache.Namespace(namespace)
	if err := namespacedCache.Invalidate(r.Context(), key); err != nil {
		d.httpError(w, http.StatusInternalServerError, err, "Failed to invalidate cache object", "key", key)
		return
	}
}

func (d *APIV1) getStats(w http.ResponseWriter, r *http.Request) {
	stats, err := d.cache.Stats(r.Context())
	if err != nil {
		if errors.Is(err, cache.ErrStatsUnavailable) {
			d.httpError(w, http.StatusNotImplemented, err, "Stats not available for this cache backend")
			return
		}
		d.httpError(w, http.StatusInternalServerError, err, "Failed to get cache stats")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(stats); err != nil {
		d.logger.ErrorContext(r.Context(), "Failed to encode stats response", "error", err)
	}
}

func (d *APIV1) getNamespaces(w http.ResponseWriter, r *http.Request) {
	namespaces, err := d.cache.ListNamespaces(r.Context())
	if err != nil {
		d.httpError(w, http.StatusInternalServerError, err, "Failed to list namespaces")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(namespaces); err != nil {
		d.logger.ErrorContext(r.Context(), "Failed to encode namespaces response", "error", err)
	}
}

// SetAuthzHTTPClient replaces the HTTP client used for upstream authorization probes.
func (d *APIV1) SetAuthzHTTPClient(client *http.Client) {
	d.authz.SetHTTPClient(client)
	d.ociAuthz.SetHTTPClient(client)
}

// authorizeObject applies the namespace's access control, writing any denial response itself.
//
// A caller naming a strategy's namespace reaches its objects directly, bypassing the strategy's
// handlers; those objects were fetched with cachew's credentials under guessable keys.
func (d *APIV1) authorizeObject(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool { //nolint:privatedoc // documents the authorization bypass this guards
	// Compared case-insensitively: a case-insensitive filesystem collates "GIT" and "git".
	//
	// Otherwise a differently cased spelling reaches a reserved namespace's files without its controls.
	switch {
	case strings.EqualFold(string(namespace), gitobject.Namespace):
		return d.authorizeGitObject(w, r, namespace, key)

	case strings.EqualFold(string(namespace), gomodobject.Namespace):
		return d.authorizeModuleObject(w, r, namespace, key)

	case strings.EqualFold(string(namespace), ociNamespace):
		return d.authorizeOCIObject(w, r, namespace, key)

	default:
		return d.authorizeStrategyObject(w, r, namespace, key)
	}
}

// uncheckedStrategyNamespaces are strategy-owned namespaces served without a check of this API's own.
//
// Listed so adding a strategy does not silently open its cache; namespaces no strategy owns are
// general storage ("cachew save") and stay open. Unchecked today, not guaranteed never to need one.
//
//nolint:gochecknoglobals // the list is the API's own configuration, not state
var uncheckedStrategyNamespaces = []string{"apiv1", "artifactory", "github-releases", "hermit", "host", "proxy"}

// authorizeStrategyObject refuses strategy-owned namespaces with no authorization rule.
//
// Denying by default refuses a newly registered strategy until its authorization is decided.
// It reports absence, like the other denials, so the client is not told the object exists.
func (d *APIV1) authorizeStrategyObject(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool { //nolint:privatedoc // documents the deny-by-default policy
	if slices.ContainsFunc(uncheckedStrategyNamespaces, func(ns string) bool {
		return strings.EqualFold(string(namespace), ns)
	}) {
		return true
	}
	// Registered strategy names are lower case; folded for the same reason authorizeObject compares case-insensitively.
	if d.strategies == nil || !d.strategies.Exists(strings.ToLower(string(namespace))) {
		return true
	}
	d.logger.WarnContext(r.Context(), "Refusing access to a strategy namespace with no authorization rule",
		"method", r.Method, "namespace", namespace, "key", key)
	http.Error(w, "Cache object not found", http.StatusNotFound)
	return false
}

func (d *APIV1) authorizeGitObject(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		// Only the git strategy writes these; a writer would control what every consumer restores.
		//
		// Git objects are strategy-local by design: a remote tier populated over this API would
		// need its own authenticated write path, not this one relaxed.
		d.logger.WarnContext(r.Context(), "Refusing mutation of reserved git namespace",
			"method", r.Method, "namespace", namespace, "key", key)
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	}
	// Escape hatch for public-only deployments, like disable-upstream-authz for the /git/ routes.
	//
	// Kept separate because they protect separate entry points; neither should silently turn off the other.
	if d.config.DisableGitObjectAuthz {
		return true
	}
	return d.authorizeGitRead(w, r, namespace, key)
}

// authorizeModuleObject serves private-module objects only to clients upstream accepts, as /gomod/ does.
//
// Keys are guessable hashes of module paths. Writes stay open for the remote tier: rewriting the
// metadata also replaces the content it describes, so a writer cannot unlock private source.
func (d *APIV1) authorizeModuleObject(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return true
	}
	ctx := r.Context()
	headers, err := d.cache.Namespace(namespace).Stat(ctx, key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "Cache object not found", http.StatusNotFound)
			return false
		}
		d.httpError(w, http.StatusInternalServerError, err, "Failed to stat cache object", "key", key)
		return false
	}
	modulePath, private, ok := gomodobject.Module(key, headers)
	if !ok {
		// Fails closed: objects predating this metadata may be private module source.
		d.logger.WarnContext(ctx, "Refusing read of module object with no verifiable module metadata", "key", key)
		http.Error(w, "Cache object not found", http.StatusNotFound)
		return false
	}
	if !private {
		return true
	}

	upstream := gomodobject.GitURL(modulePath)
	outcome, err := d.authz.Authorize(ctx, upstream, r.Header.Get("Authorization"))
	if err != nil {
		d.logger.WarnContext(ctx, "Upstream authorization probe failed, denying module object read",
			"upstream", upstream, "error", err)
	}
	if !outcome.Allowed() {
		d.logger.InfoContext(ctx, "Denying module object read", "upstream", upstream, "outcome", string(outcome))
		d.respondObjectDenial(w, outcome)
		return false
	}
	return true
}

// authorizeOCIObject gates an OCI object read on access to its source repository, as the registry routes do.
//
// Writes stay open for the remote tier, but a metadata-only update may not set the repository: that
// would relabel a private object as a public repository's without replacing its content.
func (d *APIV1) authorizeOCIObject(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
	case http.MethodPatch:
		if apiObjectHeaders(r.Header).Get(OCITargetHeader) == "" {
			return true
		}
		d.logger.WarnContext(r.Context(), "Refusing metadata update relabelling an OCI object", "key", key)
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	default:
		return true
	}
	ctx := r.Context()
	headers, err := d.cache.Namespace(namespace).Stat(ctx, key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "Cache object not found", http.StatusNotFound)
			return false
		}
		d.httpError(w, http.StatusInternalServerError, err, "Failed to stat cache object", "key", key)
		return false
	}
	target := headers.Get(OCITargetHeader)
	if target == "" {
		// Objects cached before repositories were recorded may be private, so they fail closed.
		d.logger.WarnContext(ctx, "Refusing read of OCI object with no repository metadata", "key", key)
		http.Error(w, "Cache object not found", http.StatusNotFound)
		return false
	}
	outcome, err := d.ociAuthz.Authorize(ctx, target, r.Header.Get("Authorization"))
	if err != nil {
		d.logger.WarnContext(ctx, "Upstream authorization probe failed, denying OCI object read",
			"upstream", target, "error", err)
	}
	if !outcome.Allowed() {
		d.logger.InfoContext(ctx, "Denying OCI object read", "upstream", target, "outcome", string(outcome))
		d.respondObjectDenial(w, outcome)
		return false
	}
	return true
}

// authorizeGitRead gates a git object read on the same client authorization the /git/ routes apply.
//
// Objects whose repository cannot be established are reported absent: nothing to authorize against.
func (d *APIV1) authorizeGitRead(w http.ResponseWriter, r *http.Request, namespace cache.Namespace, key cache.Key) bool {
	ctx := r.Context()
	// Use the request's namespace, not the canonical spelling, so the authorized object is the one served.
	headers, err := d.cache.Namespace(namespace).Stat(ctx, key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "Cache object not found", http.StatusNotFound)
			return false
		}
		d.httpError(w, http.StatusInternalServerError, err, "Failed to stat cache object", "key", key)
		return false
	}
	upstream, ok := gitobject.Repository(key, headers)
	if !ok {
		d.logger.WarnContext(ctx, "Refusing read of git object with no verifiable repository metadata", "key", key)
		http.Error(w, "Cache object not found", http.StatusNotFound)
		return false
	}

	outcome, err := d.authz.Authorize(ctx, upstream, r.Header.Get("Authorization"))
	if err != nil {
		d.logger.WarnContext(ctx, "Upstream authorization probe failed, denying git object read",
			"upstream", upstream, "error", err)
	}
	if !outcome.Allowed() {
		d.logger.InfoContext(ctx, "Denying git object read", "upstream", upstream, "outcome", string(outcome))
		d.respondObjectDenial(w, outcome)
		return false
	}
	return true
}

// respondObjectDenial reports a refusal about the client as absence (404).
//
// Keys are guessable, so a distinct refusal would confirm a private repo is mirrored; a 404 also lets
// a tier fall through to upstream. Non-client outcomes keep their status as an operator signal.
func (d *APIV1) respondObjectDenial(w http.ResponseWriter, outcome repoauthz.Outcome) { //nolint:privatedoc // documents why denials read as absence
	switch outcome {
	case repoauthz.OutcomeNoCredentials, repoauthz.OutcomeRejected:
		http.Error(w, "Cache object not found", http.StatusNotFound)

	case repoauthz.OutcomeProbeError, repoauthz.OutcomeInternalError, repoauthz.OutcomeInvalidTarget,
		repoauthz.OutcomePublic, repoauthz.OutcomeAllowed:
		repoauthz.Respond(w, outcome)
	}
}

func (d *APIV1) httpError(w http.ResponseWriter, code int, err error, message string, args ...any) {
	args = append(args, "error", err)
	d.logger.Error(message, args...)
	http.Error(w, message, code)
}
