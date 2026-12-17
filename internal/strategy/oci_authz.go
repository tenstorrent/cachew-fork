package strategy

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/alecthomas/errors"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"

	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
)

// OCITargetHeader is object metadata naming the upstream repository a cached OCI object was pulled from.
//
// It is in canonical form because handler metadata is built as a literal http.Header.
const OCITargetHeader = "X-Cachew-Oci-Target"

// ociNamespace is the cache namespace of the oci strategy's objects: its registered name.
const ociNamespace = "oci"

// newOCIAuthorizer returns an Authorizer for OCI repositories, trusting a client's grant for grantTTL.
func newOCIAuthorizer(grantTTL time.Duration) *repoauthz.Authorizer {
	return repoauthz.NewProbeAuthorizer(nil, probeOCIRepository, 0, grantTTL)
}

// ociTarget is the single derivation of the authorization target naming repository on upstream.
//
// Routes and the object API share it so the repository authorized is always the repository served.
func ociTarget(upstream *url.URL, repository string) string {
	return upstream.Scheme + "://" + upstream.Host + "/" + repository
}

func parseOCITarget(target string) (name.Repository, error) {
	u, err := url.Parse(target)
	if err != nil {
		return name.Repository{}, errors.Wrapf(err, "parse OCI target %q", target)
	}
	repository := strings.TrimPrefix(u.Path, "/")
	if (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" || u.User != nil || u.RawQuery != "" ||
		u.Fragment != "" || !ociRepositoryPattern.MatchString(repository) {
		return name.Repository{}, errors.Errorf("invalid OCI target %q", target)
	}
	var opts []name.Option
	if u.Scheme == schemeHTTP {
		opts = append(opts, name.Insecure)
	}
	registry, err := name.NewRegistry(u.Host, opts...)
	if err != nil {
		return name.Repository{}, errors.Wrapf(err, "invalid OCI target registry %q", u.Host)
	}
	return registry.Repo(repository), nil
}

// probeOCIRepository proves read access to a repository by listing its tags with the given credentials.
//
// It runs the registry's own token flow, so a Basic credential is exchanged at the upstream realm exactly as a docker
// client would, and a Bearer credential is presented as-is. Only a 200 grants; refusals at the token endpoint or the
// registry deny rather than error, so an anonymous probe of a private repository reads as "requires auth".
func probeOCIRepository(ctx context.Context, client *http.Client, target, authorization string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, repoauthz.ProbeTimeout)
	defer cancel()

	repo, err := parseOCITarget(target)
	if err != nil {
		return false, err
	}
	auth, ok := ociAuthenticator(authorization)
	if !ok {
		return false, nil
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	rt, err := transport.NewWithContext(ctx, repo.Registry, auth, base, []string{repo.Scope(transport.PullScope)})
	if err != nil {
		return false, ociProbeRefusal(err)
	}
	probeURL := url.URL{Scheme: repo.Scheme(), Host: repo.RegistryStr(), Path: "/v2/" + repo.RepositoryStr() + "/tags/list",
		RawQuery: "n=1"}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL.String(), nil)
	if err != nil {
		return false, errors.Wrap(err, "build OCI authorization probe request")
	}
	// A redirect could land on a host that answers 200 to anyone, so it is not followed and does not grant.
	probeClient := &http.Client{Transport: rt, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	resp, err := probeClient.Do(req)
	if err != nil {
		return false, ociProbeRefusal(err)
	}
	_ = resp.Body.Close() //nolint:errcheck // only the status matters
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return false, nil
	default:
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			return false, nil
		}
		return false, errors.Errorf("OCI authorization probe: unexpected status %d", resp.StatusCode)
	}
}

// ociProbeRefusal turns a token-flow refusal into a denial, keeping anything else as an error that fails closed.
//
// 404 is a refusal, not an error: registries answer it for private repositories to hide that they exist.
func ociProbeRefusal(err error) error {
	if terr, ok := errors.AsType[*transport.Error](err); ok {
		switch terr.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return nil
		}
	}
	return errors.Wrap(err, "OCI authorization probe")
}

// ociAuthenticator converts the client's Authorization header into credentials for the upstream token flow.
//
// An unrecognised scheme is reported rather than sent anonymously, which would turn a bad credential into a
// public-access probe.
func ociAuthenticator(authorization string) (authn.Authenticator, bool) {
	if authorization == "" {
		return authn.Anonymous, true
	}
	scheme, credential, _ := strings.Cut(authorization, " ")
	credential = strings.TrimSpace(credential)
	switch {
	case strings.EqualFold(scheme, "Basic"):
		decoded, err := base64.StdEncoding.DecodeString(credential)
		if err != nil {
			return nil, false
		}
		username, password, ok := strings.Cut(string(decoded), ":")
		if !ok {
			return nil, false
		}
		return &authn.Basic{Username: username, Password: password}, true

	case strings.EqualFold(scheme, "Bearer") && credential != "":
		return authn.FromConfig(authn.AuthConfig{RegistryToken: credential}), true
	}
	return nil, false
}

// authorize decides whether the client may pull from the request's repository, writing the denial itself.
//
// Every pull is gated before the cache is consulted: cachew pulls with its own credentials, so cached private content
// would otherwise reach any client. private reports whether the repository requires authentication.
func (o *OCI) authorize(w http.ResponseWriter, r *http.Request, repository string) (private, ok bool) {
	if o.disableAuthz {
		return false, true
	}
	ctx := r.Context()
	target := ociTarget(o.upstream, repository)
	outcome, err := o.authz.Authorize(ctx, target, r.Header.Get("Authorization"))
	if err != nil {
		logging.FromContext(ctx).WarnContext(ctx, "Upstream authorization probe failed, denying", "upstream", target,
			"error", err)
	}
	if !outcome.Allowed() {
		logging.FromContext(ctx).InfoContext(ctx, "Denying OCI pull", "upstream", target, "outcome", string(outcome))
		respondOCIDenial(w, outcome)
		return false, false
	}
	return outcome == repoauthz.OutcomeAllowed, true
}

// respondOCIDenial writes a denial in the Distribution API's error format, which docker clients display.
func respondOCIDenial(w http.ResponseWriter, outcome repoauthz.Outcome) {
	status, code, message := http.StatusServiceUnavailable, "UNAVAILABLE", "upstream authorization check failed"
	switch outcome {
	case repoauthz.OutcomeNoCredentials:
		// Challenge so docker retries with the credentials it holds for this host.
		w.Header().Set("WWW-Authenticate", ociChallenge)
		status, code, message = http.StatusUnauthorized, "UNAUTHORIZED", "authentication required"

	case repoauthz.OutcomeRejected:
		status, code, message = http.StatusForbidden, "DENIED", "requested access to the resource is denied"

	case repoauthz.OutcomePublic, repoauthz.OutcomeAllowed:
		return

	case repoauthz.OutcomeProbeError, repoauthz.OutcomeInternalError, repoauthz.OutcomeInvalidTarget:
	}
	writeOCIError(w, status, code, message)
}

// ociChallenge asks for Basic credentials, which cachew exchanges at the upstream token realm on the client's behalf.
const ociChallenge = `Basic realm="cachew"`

func writeOCIError(w http.ResponseWriter, status int, code, message string) {
	type ociError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string][]ociError{"errors": {{Code: code, Message: message}}}) //nolint:errcheck,errchkjson // client gone
}
