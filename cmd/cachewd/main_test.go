package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/hcl/v2"
)

func TestCheckHermitForwardTarget(t *testing.T) {
	tests := []struct {
		name    string
		config  string
		vars    map[string]string
		bind    string
		wantErr bool
	}{
		{name: "DefaultURLOnDefaultBind", config: `strategy hermit {}`, bind: "127.0.0.1:8080"},
		{name: "DefaultURLOnWildcardBind", config: `strategy hermit {}`, bind: ":8080"},
		{name: "DefaultURLOnUnspecifiedBind", config: `strategy hermit {}`, bind: "0.0.0.0:8080"},
		{name: "DefaultURLOnOtherPort", config: `strategy hermit {}`, bind: "127.0.0.1:9090", wantErr: true},
		{name: "DefaultURLOnOtherAddress", config: `strategy hermit {}`, bind: "10.0.0.5:8080", wantErr: true},
		{
			name:    "ExplicitDefaultURLOnOtherPort",
			config:  `strategy hermit { github-base-url = "http://127.0.0.1:8080/github.com" }`,
			bind:    ":9090",
			wantErr: true,
		},
		{
			name:    "ExpandedDefaultURLOnOtherPort",
			config:  `strategy hermit { github-base-url = "${BASE}" }`,
			vars:    map[string]string{"BASE": "http://127.0.0.1:8080/github.com"},
			bind:    ":9090",
			wantErr: true,
		},
		{
			name:   "CustomURLOnOtherPort",
			config: `strategy hermit { github-base-url = "http://127.0.0.1:9090/github.com" }`,
			bind:   ":9090",
		},
		{name: "NoHermitOnOtherPort", config: `strategy git {}`, bind: ":9090"},
		{name: "UnparseableBind", config: `strategy hermit {}`, bind: "nonsense"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ast, err := hcl.Parse(strings.NewReader(tt.config))
			assert.NoError(t, err)
			err = checkHermitForwardTarget(ast, tt.vars, tt.bind)
			assert.Equal(t, tt.wantErr, err != nil)
		})
	}
}

func TestPprofMountedOnlyWhenEnabled(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		want    int
	}{
		{name: "Disabled", want: http.StatusNotFound},
		{name: "Enabled", enabled: true, want: http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			if tt.enabled {
				handlePprof(mux)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/pprof/cmdline", nil))
			assert.Equal(t, tt.want, rec.Code)
		})
	}
}
