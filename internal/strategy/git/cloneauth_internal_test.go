package git

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/errors"

	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz/authztest"
)

// privateUpstream answers like a host serving a private repository: anonymous requests get 401, credentialed ones the repository.
type privateUpstream struct{ calls int }

func (p *privateUpstream) RoundTrip(r *http.Request) (*http.Response, error) {
	p.calls++
	rec := httptest.NewRecorder()
	if r.Header.Get("Authorization") == "" {
		rec.WriteHeader(http.StatusUnauthorized)
	} else {
		authztest.WriteAdvertisement(rec)
	}
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}

func TestRecordCloneAuthFailure(t *testing.T) {
	tests := []struct {
		name        string
		transport   http.RoundTripper
		wantBackoff bool
	}{
		{name: "AuthRequired", transport: &stubTransport{status: http.StatusUnauthorized}, wantBackoff: true},
		{name: "PublicRepo", transport: &stubTransport{status: http.StatusOK}},
		{name: "ProbeError", transport: &stubTransport{err: errors.New("unreachable")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
			manager, err := gitclone.NewManager(ctx, gitclone.Config{MirrorRoot: t.TempDir()}, nil)
			assert.NoError(t, err)
			repo, err := manager.GetOrCreate(ctx, "https://example.invalid/org/repo")
			assert.NoError(t, err)
			s := &Strategy{
				cloneManager: manager,
				authz:        repoauthz.NewAuthorizer(&http.Client{Transport: tt.transport}, time.Minute),
			}

			s.recordCloneAuthFailure(ctx, repo)

			assert.Equal(t, tt.wantBackoff, s.cloneBackingOff(repo))
		})
	}
}

func TestEmptyMirrorRequestDuringCloneBackoff(t *testing.T) {
	tests := []struct {
		name      string
		backoff   bool
		wantClone bool
	}{
		{name: "NoBackoff", wantClone: true},
		{name: "BackingOff", backoff: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
			manager, err := gitclone.NewManager(ctx, gitclone.Config{MirrorRoot: t.TempDir()}, nil)
			assert.NoError(t, err)
			repo, err := manager.GetOrCreate(ctx, "https://example.invalid/org/repo")
			assert.NoError(t, err)
			if tt.backoff {
				repo.RecordCloneAuthFailure()
			}

			upstream := &privateUpstream{}
			scheduler := &capturingScheduler{}
			s := &Strategy{
				cloneManager: manager,
				authz:        repoauthz.NewAuthorizer(&http.Client{Transport: upstream}, time.Minute),
				metrics:      newGitMetrics(ctx, Config{}, logging.FromContext(ctx)),
				scheduler:    scheduler,
			}
			s.proxy = s.newUpstreamProxy(upstream)

			r := httptest.NewRequestWithContext(ctx, http.MethodGet,
				"/git/example.invalid/org/repo/info/refs?service=git-upload-pack", nil)
			r.SetPathValue("host", "example.invalid")
			r.SetPathValue("path", "org/repo/info/refs")
			r.Header.Set("Authorization", basicAuthHeader("user", "token"))
			w := httptest.NewRecorder()
			s.handleRequest(w, r)

			assert.Equal(t, http.StatusOK, w.Code)
			_, cloneQueued := scheduler.jobs["clone"]
			assert.Equal(t, tt.wantClone, cloneQueued)
			assert.Equal(t, gitclone.StateEmpty, repo.State())
		})
	}
}
