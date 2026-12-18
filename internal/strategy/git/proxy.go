package git

import (
	"net/http"
	"net/http/httputil"
	"strings"

	"github.com/tenstorrent/internal-cachew/internal/githubapp"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

func (s *Strategy) forwardToUpstream(w http.ResponseWriter, r *http.Request, host, pathValue string) {
	logger := logging.FromContext(r.Context())

	logger.DebugContext(r.Context(), "Forwarding to upstream", "method", r.Method, "host", host, "path", pathValue)

	s.proxy.ServeHTTP(w, r)
}

func (s *Strategy) newUpstreamProxy(transport http.RoundTripper) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite:   s.rewriteUpstream,
		Transport: transfer.NewTransport(transport, "git"),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logging.FromContext(r.Context()).ErrorContext(r.Context(), "Upstream request failed", "error", err)
			w.WriteHeader(http.StatusBadGateway)
		},
	}
}

// rewriteUpstream retargets an outbound proxy request at its upstream.
//
// Rewrite strips inbound forwarding headers, so X-Forwarded-For is carried across to keep the chain upstreams see.
// SetXForwarded's Host and Proto are dropped because they would expose cachew's own address to every upstream.
func (s *Strategy) rewriteUpstream(pr *httputil.ProxyRequest) { //nolint:privatedoc // explains the forwarding-header handling
	pr.Out.Header["X-Forwarded-For"] = pr.In.Header["X-Forwarded-For"]
	pr.SetXForwarded()
	pr.Out.Header.Del("X-Forwarded-Host")
	pr.Out.Header.Del("X-Forwarded-Proto")
	s.directUpstream(pr.Out)
}

// directUpstream retargets a cachew request at the upstream it proxies for.
//
// App credentials are attached only where the client is already authorized for this repo (see mayUseServiceCredentials).
// On pass-through paths the client's Authorization is left as it arrived, absent included, so upstream authorizes the client.
func (s *Strategy) directUpstream(req *http.Request) {
	pathValue := req.PathValue("path")

	req.URL.Scheme = "https"
	req.URL.Host = req.PathValue("host")
	req.URL.Path = "/" + pathValue
	req.Host = req.URL.Host

	if s.serviceToken == nil || req.URL.Host != "github.com" || !mayUseServiceCredentials(req, pathValue) {
		return
	}
	org, _, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	if org == "" {
		return
	}
	ctx := req.Context()
	token, installationID, err := s.serviceToken(ctx, org)
	if err != nil || token == "" {
		return
	}
	req.SetBasicAuth("x-access-token", token)
	if installationID != "" {
		*req = *req.WithContext(githubapp.WithInstallationCooldown(ctx, installationID))
	}
	logging.FromContext(ctx).DebugContext(ctx, "Injecting GitHub App auth into upstream request", "org", org)
}
