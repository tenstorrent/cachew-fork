package strategy_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/opencontainers/go-digest"

	"github.com/tenstorrent/internal-cachew/internal/cache"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/strategy"
)

const (
	authzPublicRepo  = "org/public"
	authzPrivateRepo = "org/private"
	authzClientPAT   = "alice-pat"
	authzChallenge   = `Basic realm="cachew"`
)

var authzBlob = []byte("private layer") //nolint:gochecknoglobals

// tokenRegistry is a GHCR-like registry: Basic credentials are exchanged for a token, anonymous tokens read only
// public repositories, and a raw personal access token is also accepted as a Bearer token.
type tokenRegistry struct {
	server *httptest.Server

	mu           sync.Mutex
	clientTokens int
	serviceFills map[string]int
}

func newTokenRegistry(t *testing.T) *tokenRegistry {
	t.Helper()
	f := &tokenRegistry{serviceFills: map[string]int{}}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}

func (f *tokenRegistry) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/token" {
		f.serveToken(w, r)
		return
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	full := token == "service-token" || token == "alice-token" || token == authzClientPAT
	if !full && token != "anon-token" {
		f.challenge(w)
		return
	}
	if r.URL.Path == "/v2/" {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/v2/")
	repo, kind, reference := splitOCIPath(rest)
	if repo != authzPublicRepo && repo != authzPrivateRepo {
		http.NotFound(w, r)
		return
	}
	if repo == authzPrivateRepo && !full {
		f.challenge(w)
		return
	}
	if token == "service-token" {
		f.serviceFills[r.URL.Path]++
	}
	switch kind {
	case "tags":
		_, _ = fmt.Fprintf(w, `{"name":%q,"tags":["latest"]}`, repo)
	case "manifests":
		body := fmt.Sprintf(`{"manifest":%q}`, repo)
		w.Header().Set("Content-Type", ociManifestType)
		w.Header().Set("Docker-Content-Digest", digest.FromString(body).String())
		_, _ = w.Write([]byte(body))
	case "blobs":
		if repo != authzPrivateRepo || reference != digest.FromBytes(authzBlob).String() {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(authzBlob)
	default:
		http.NotFound(w, r)
	}
}

func (f *tokenRegistry) serveToken(w http.ResponseWriter, r *http.Request) {
	username, password, ok := r.BasicAuth()
	token := "anon-token"
	switch {
	case !ok:
	case username == "cachew" && password == "service-password":
		token = "service-token"
	case username == "alice" && password == authzClientPAT:
		f.clientTokens++
		token = "alice-token"
	default:
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"token": token, "expires_in": 300})
}

func (f *tokenRegistry) challenge(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="fake"`, f.server.URL))
	w.WriteHeader(http.StatusUnauthorized)
}

func splitOCIPath(rest string) (repo, kind, reference string) {
	parts := strings.Split(rest, "/")
	if len(parts) < 3 {
		return "", "", ""
	}
	return strings.Join(parts[:len(parts)-2], "/"), parts[len(parts)-2], parts[len(parts)-1]
}

func newAuthzOCIMux(t *testing.T, f *tokenRegistry, c cache.Cache, grantTTL time.Duration) *http.ServeMux {
	t.Helper()
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	if c == nil {
		memory, err := cache.NewMemory(ctx, cache.MemoryConfig{MaxTTL: time.Hour})
		assert.NoError(t, err)
		t.Cleanup(func() { _ = memory.Close() })
		c = memory
	}
	mux := http.NewServeMux()
	_, err := strategy.NewOCI(ctx, strategy.OCIConfig{
		Registry:        "example.io",
		Upstream:        f.server.URL,
		Username:        "cachew",
		Password:        "service-password",
		TagTTL:          time.Hour,
		BlobChunkSizeMB: 32,
		BlobConcurrency: 4,
		ClientGrantTTL:  grantTTL,
	}, c, mux, newTestSpools(t))
	assert.NoError(t, err)
	return mux
}

func basicAuth(username, password string) http.Header {
	return http.Header{"Authorization": {"Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))}}
}

func ociPaths(repo string) []string {
	paths := []string{"/oci/example.io/v2/" + repo + "/manifests/latest", "/oci/example.io/v2/" + repo + "/tags/list"}
	if repo == authzPrivateRepo {
		paths = append(paths, "/oci/example.io/v2/"+repo+"/blobs/"+digest.FromBytes(authzBlob).String())
	}
	return paths
}

func TestOCIClientAuthz(t *testing.T) {
	tests := []struct {
		name   string
		repo   string
		warm   bool
		header http.Header
		want   int
	}{
		{name: "PublicAnonymous", repo: authzPublicRepo, want: http.StatusOK},
		{name: "PublicAnonymousWarm", repo: authzPublicRepo, warm: true, want: http.StatusOK},
		{name: "PublicBadCredentials", repo: authzPublicRepo, header: basicAuth("alice", "wrong"), want: http.StatusOK},
		{name: "PrivateBasic", repo: authzPrivateRepo, header: basicAuth("alice", authzClientPAT), want: http.StatusOK},
		{name: "PrivateBearer", repo: authzPrivateRepo, header: http.Header{"Authorization": {"Bearer " + authzClientPAT}},
			want: http.StatusOK},
		{name: "PrivateAnonymous", repo: authzPrivateRepo, want: http.StatusUnauthorized},
		{name: "PrivateAnonymousWarm", repo: authzPrivateRepo, warm: true, want: http.StatusUnauthorized},
		{name: "PrivateWrongPassword", repo: authzPrivateRepo, header: basicAuth("alice", "wrong"), want: http.StatusForbidden},
		{name: "PrivateWrongPasswordWarm", repo: authzPrivateRepo, warm: true, header: basicAuth("alice", "wrong"),
			want: http.StatusForbidden},
		{name: "PrivateWrongBearerWarm", repo: authzPrivateRepo, warm: true,
			header: http.Header{"Authorization": {"Bearer stolen"}}, want: http.StatusForbidden},
		{name: "PrivateUnknownScheme", repo: authzPrivateRepo, header: http.Header{"Authorization": {"Token " + authzClientPAT}},
			want: http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newTokenRegistry(t)
			mux := newAuthzOCIMux(t, f, nil, 0)
			if tt.warm {
				for _, path := range ociPaths(tt.repo) {
					assert.Equal(t, http.StatusOK, serveOCI(t, mux, http.MethodGet, path, basicAuth("alice", authzClientPAT)).Code, path)
				}
			}
			for _, path := range ociPaths(tt.repo) {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					w := serveOCI(t, mux, method, path, tt.header)
					assert.Equal(t, tt.want, w.Code, "%s %s", method, path)
					if tt.want == http.StatusUnauthorized {
						assert.Equal(t, authzChallenge, w.Header().Get("WWW-Authenticate"))
					}
					if tt.want != http.StatusOK {
						assert.NotContains(t, w.Body.String(), string(authzBlob))
						assert.NotContains(t, w.Body.String(), "manifest")
					}
				}
			}
		})
	}
}

func TestOCIPrivateBlobUnreachableThroughPublicRepository(t *testing.T) {
	f := newTokenRegistry(t)
	mux := newAuthzOCIMux(t, f, nil, 0)
	blobPath := "/blobs/" + digest.FromBytes(authzBlob).String()

	private := serveOCI(t, mux, http.MethodGet, "/oci/example.io/v2/"+authzPrivateRepo+blobPath, basicAuth("alice", authzClientPAT))
	assert.Equal(t, http.StatusOK, private.Code)

	public := serveOCI(t, mux, http.MethodGet, "/oci/example.io/v2/"+authzPublicRepo+blobPath, nil)
	assert.Equal(t, http.StatusNotFound, public.Code)
	assert.NotContains(t, public.Body.String(), string(authzBlob))
}

func TestOCIPingChallenge(t *testing.T) {
	tests := []struct {
		name          string
		header        http.Header
		want          int
		wantChallenge string
	}{
		{name: "Anonymous", want: http.StatusUnauthorized, wantChallenge: authzChallenge},
		{name: "WithCredentials", header: basicAuth("alice", authzClientPAT), want: http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := newAuthzOCIMux(t, newTokenRegistry(t), nil, 0)
			w := serveOCI(t, mux, http.MethodGet, "/oci/example.io/v2/", tt.header)
			assert.Equal(t, tt.want, w.Code)
			assert.Equal(t, tt.wantChallenge, w.Header().Get("WWW-Authenticate"))
			assert.Equal(t, "registry/2.0", w.Header().Get("Docker-Distribution-Api-Version"))
		})
	}
}

func TestOCIClientGrantCache(t *testing.T) {
	tests := []struct {
		name          string
		grantTTL      time.Duration
		wantExchanges int
	}{
		{name: "Cached", grantTTL: time.Minute, wantExchanges: 1},
		{name: "Uncached", grantTTL: 0, wantExchanges: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newTokenRegistry(t)
			mux := newAuthzOCIMux(t, f, nil, tt.grantTTL)
			path := "/oci/example.io/v2/" + authzPrivateRepo + "/manifests/latest"
			for range 3 {
				assert.Equal(t, http.StatusOK, serveOCI(t, mux, http.MethodGet, path, basicAuth("alice", authzClientPAT)).Code)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			assert.Equal(t, tt.wantExchanges, f.clientTokens)
			assert.Equal(t, 1, f.serviceFills["/v2/"+authzPrivateRepo+"/manifests/latest"])
		})
	}
}

func TestAPIV1OCIObjectAuthz(t *testing.T) {
	f := newTokenRegistry(t)
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	root, err := cache.NewMemory(ctx, cache.MemoryConfig{MaxTTL: time.Hour})
	assert.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })

	oci := newAuthzOCIMux(t, f, root.Namespace("oci"), 0)
	blobDigest := digest.FromBytes(authzBlob).String()
	assert.Equal(t, http.StatusOK, serveOCI(t, oci, http.MethodGet,
		"/oci/example.io/v2/"+authzPrivateRepo+"/blobs/"+blobDigest, basicAuth("alice", authzClientPAT)).Code)
	manifestDigest := digest.FromString(fmt.Sprintf(`{"manifest":%q}`, authzPublicRepo)).String()
	assert.Equal(t, http.StatusOK, serveOCI(t, oci, http.MethodGet,
		"/oci/example.io/v2/"+authzPublicRepo+"/manifests/"+manifestDigest, nil).Code)
	legacy := cache.NewKey("example.io/blobs/" + blobDigest)
	seedObject(ctx, t, root.Namespace("oci"), legacy, http.Header{}, string(authzBlob))

	api := http.NewServeMux()
	_, err = strategy.NewAPIV1(ctx, strategy.APIV1Config{}, root.Namespace("apiv1"), api, nil, nil)
	assert.NoError(t, err)

	privateKey := cache.NewKey("example.io/" + authzPrivateRepo + "/blobs/" + blobDigest)
	publicKey := cache.NewKey("example.io/" + authzPublicRepo + "/manifests/" + manifestDigest)
	tests := []struct {
		name   string
		method string
		key    cache.Key
		header http.Header
		want   int
	}{
		{name: "PrivateWithCredentials", method: http.MethodGet, key: privateKey, header: basicAuth("alice", authzClientPAT),
			want: http.StatusOK},
		{name: "PrivateAnonymous", method: http.MethodGet, key: privateKey, want: http.StatusNotFound},
		{name: "PrivateWrongPassword", method: http.MethodHead, key: privateKey, header: basicAuth("alice", "wrong"),
			want: http.StatusNotFound},
		{name: "PublicAnonymous", method: http.MethodGet, key: publicKey, want: http.StatusOK},
		{name: "LegacyWithoutRepository", method: http.MethodGet, key: legacy, header: basicAuth("alice", authzClientPAT),
			want: http.StatusNotFound},
		{name: "RelabelRefused", method: http.MethodPatch, key: privateKey,
			header: http.Header{strategy.OCITargetHeader: {f.server.URL + "/" + authzPublicRepo}}, want: http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := serveOCI(t, api, tt.method, "/api/v1/object/oci/"+tt.key.String(), tt.header)
			assert.Equal(t, tt.want, w.Code)
			assert.Equal(t, "", w.Header().Get("WWW-Authenticate"))
		})
	}
}
