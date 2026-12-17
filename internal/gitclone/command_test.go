package gitclone //nolint:testpackage // Internal functions need to be tested

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alecthomas/assert/v2"
)

func TestGetInsteadOfDisableArgsForURL(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name      string
		targetURL string
		skipTest  bool
	}{
		{
			name:      "EmptyURL",
			targetURL: "",
			skipTest:  false,
		},
		{
			name:      "GitHubURL",
			targetURL: "https://github.com/user/repo",
			skipTest:  true, // Skip actual git config test
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.skipTest {
				t.Skip("Requires git config setup")
			}

			args, err := getInsteadOfDisableArgsForURL(ctx, tt.targetURL)
			assert.NoError(t, err)
			if tt.targetURL == "" {
				assert.Equal(t, 0, len(args))
			}
		})
	}
}

func TestGitCommand(t *testing.T) {
	ctx := context.Background()

	repo := &Repository{
		upstreamURL:        "https://github.com/user/repo",
		credentialProvider: nil,
	}

	cmd, err := repo.GitCommand(ctx, "version")
	assert.NoError(t, err)

	assert.NotZero(t, cmd)
	assert.Equal(t, "git", cmd.Args[0])
	assert.Equal(t, "version", cmd.Args[len(cmd.Args)-1])
	assert.True(t, slices.Contains(cmd.Args, "http.followRedirects=false"))
}

func TestGitCommandRefusesRedirects(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		http.Error(w, "unreachable", http.StatusInternalServerError)
	}))
	t.Cleanup(target.Close)
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/other/repo/info/refs?"+r.URL.RawQuery, http.StatusFound)
	}))
	t.Cleanup(redirector.Close)

	repo := &Repository{upstreamURL: redirector.URL + "/org/repo"}
	cmd, err := repo.GitCommand(t.Context(), "ls-remote", repo.upstreamURL)
	assert.NoError(t, err)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	assert.Error(t, cmd.Run())
	assert.Equal(t, int32(0), targetHits.Load())
}

func TestGitCommandWithEmptyURL(t *testing.T) {
	ctx := context.Background()

	repo := &Repository{
		upstreamURL:        "",
		credentialProvider: nil,
	}

	cmd, err := repo.GitCommand(ctx, "version")
	assert.NoError(t, err)

	assert.NotZero(t, cmd)
	assert.Equal(t, "git", cmd.Args[0])
	assert.Equal(t, "version", cmd.Args[len(cmd.Args)-1])
}

type mockCredentialProvider struct {
	token string
	err   error
}

func (m *mockCredentialProvider) GetTokenForURL(_ context.Context, _ string) (string, error) {
	return m.token, m.err
}

func TestGitCommandWithCredentialProvider(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name         string
		upstreamURL  string
		token        string
		expectHelper bool
	}{
		{
			name:         "WithValidToken",
			upstreamURL:  "https://github.com/user/repo",
			token:        "ghp_test123456",
			expectHelper: true,
		},
		{
			name:         "WithTokenContainingSingleQuote",
			upstreamURL:  "https://github.com/user/repo",
			token:        "token'with'quotes",
			expectHelper: true,
		},
		{
			name:         "WithSCPStyleURL",
			upstreamURL:  "git@github.com:user/repo",
			token:        "ghp_test123456",
			expectHelper: true,
		},
		{
			name:         "WithEmptyToken",
			upstreamURL:  "https://github.com/user/repo",
			token:        "",
			expectHelper: false,
		},
		{
			name:         "WithGitHubInPathOfOtherHost",
			upstreamURL:  "https://evil.example/github.com/repo",
			token:        "ghp_test123456",
			expectHelper: false,
		},
		{
			name:         "WithGitHubAsSubdomainOfOtherHost",
			upstreamURL:  "https://github.com.evil.example/user/repo",
			token:        "ghp_test123456",
			expectHelper: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &Repository{
				upstreamURL: tt.upstreamURL,
				credentialProvider: &mockCredentialProvider{
					token: tt.token,
				},
			}

			cmd, err := repo.GitCommand(ctx, "version")
			assert.NoError(t, err)
			assert.NotZero(t, cmd)

			found := slices.ContainsFunc(cmd.Args, func(arg string) bool {
				return strings.HasPrefix(arg, "credential.helper=") && strings.Contains(arg, "username=x-access-token")
			})
			assert.Equal(t, tt.expectHelper, found)
		})
	}
}
