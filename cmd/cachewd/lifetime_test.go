package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alecthomas/assert/v2"

	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

func TestSeedLifetimeTotals(t *testing.T) {
	tests := []struct {
		name       string
		seeds      []url.Values
		wantStatus int
		want       transfer.TotalsSnapshot
	}{
		{
			name:       "SeedsOnce",
			seeds:      []url.Values{{"served-bytes": {"1000"}, "upstream-received-bytes": {"20"}}},
			wantStatus: http.StatusOK,
			want:       transfer.TotalsSnapshot{ServedBytes: 1000, UpstreamReceivedBytes: 20, Seeded: true},
		},
		{
			name: "RefusesASecondSeed",
			seeds: []url.Values{
				{"served-bytes": {"1000"}, "upstream-received-bytes": {"20"}},
				{"served-bytes": {"1000"}, "upstream-received-bytes": {"20"}},
			},
			wantStatus: http.StatusConflict,
			want:       transfer.TotalsSnapshot{ServedBytes: 1000, UpstreamReceivedBytes: 20, Seeded: true},
		},
		{
			name:       "RejectsAMissingCount",
			seeds:      []url.Values{{"served-bytes": {"1000"}}},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "RejectsANegativeCount",
			seeds:      []url.Values{{"served-bytes": {"-5"}, "upstream-received-bytes": {"0"}}},
			wantStatus: http.StatusBadRequest,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx, _ := logging.Configure(t.Context(), logging.Config{})
			totals, _, err := transfer.OpenTotals(filepath.Join(t.TempDir(), lifetimeTotalsFile))
			assert.NoError(t, err)
			mux := http.NewServeMux()
			handleLifetimeTotals(mux, totals)

			var status int
			for _, form := range tt.seeds {
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/admin/lifetime-totals/seed",
					strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				recorder := httptest.NewRecorder()
				mux.ServeHTTP(recorder, req)
				status = recorder.Code
			}

			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, httptest.NewRequestWithContext(ctx, http.MethodGet, "/admin/lifetime-totals", nil))
			var got transfer.TotalsSnapshot
			assert.NoError(t, json.NewDecoder(recorder.Body).Decode(&got))

			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.want, got)
		})
	}
}
