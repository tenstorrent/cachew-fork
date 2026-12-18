package gomod

import (
	"net/http"
	"path"
	"strings"

	"golang.org/x/mod/module"

	"github.com/tenstorrent/internal-cachew/internal/gomodobject"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
)

// authorizeModuleRead gates private module reads on the client's own credentials, closing the confused-deputy hole.
//
// It sits in front of goproxy, not in the Fetcher, because cached modules never reach the fetcher. The escape
// hatch disables only this; classification stays live because the private marking persists into every cache tier.
func (s *Strategy) authorizeModuleRead(next http.Handler) http.Handler {
	if s.config.DisablePrivateModuleAuthz {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		modulePath, private := s.privateModulePath(r.URL.Path)
		if !private {
			next.ServeHTTP(w, r)
			return
		}

		ctx := r.Context()
		logger := logging.FromContext(ctx)
		upstream := gomodobject.GitURL(modulePath)
		outcome, err := s.authz.Authorize(ctx, upstream, r.Header.Get("Authorization"))
		if err != nil {
			logger.WarnContext(ctx, "Upstream authorization probe failed, denying private module read",
				"upstream", upstream, "error", err)
		}
		if !outcome.Allowed() {
			logger.InfoContext(ctx, "Denying private module read", "upstream", upstream, "outcome", string(outcome))
			repoauthz.Respond(w, outcome)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// privateModulePath reports the private module path a goproxy request path addresses, if any.
//
// Every candidate spelling is tested and any match requires authorization, so disagreeing with
// goproxy's parsing can only deny a request goproxy would serve, never the reverse.
func (s *Strategy) privateModulePath(urlPath string) (string, bool) { //nolint:privatedoc // documents the fail-closed parsing invariant
	if s.private == nil {
		return "", false
	}
	for _, candidate := range modulePathCandidates(urlPath) {
		if s.private.IsPrivate(candidate) {
			return candidate, true
		}
	}
	return "", false
}

func (s *Strategy) privateModuleName(name string) bool {
	_, private := s.privateModulePath("/" + name)
	return private
}

func modulePathCandidates(urlPath string) []string {
	var candidates []string
	for _, p := range []string{urlPath, path.Clean(urlPath)} {
		escaped, _, ok := strings.Cut(strings.TrimPrefix(p, "/"), "/@")
		if !ok || escaped == "" {
			continue
		}
		candidates = append(candidates, escaped)
		if unescaped, err := module.UnescapePath(escaped); err == nil && unescaped != escaped {
			candidates = append(candidates, unescaped)
		}
	}
	return candidates
}
