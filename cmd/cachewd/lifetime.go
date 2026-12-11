package main

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/alecthomas/errors"

	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

// handleLifetimeTotals registers the admin endpoints that read the lifetime
// byte totals and seed them once with history from before they existed.
func handleLifetimeTotals(mux *http.ServeMux, totals *transfer.Totals) {
	mux.HandleFunc("GET /admin/lifetime-totals", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(totals.Snapshot()) //nolint:errcheck
	})

	mux.HandleFunc("POST /admin/lifetime-totals/seed", func(w http.ResponseWriter, r *http.Request) {
		served, err := byteCount(r, "served-bytes")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		received, err := byteCount(r, "upstream-received-bytes")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		err = totals.Seed(served, received)
		if errors.Is(err, transfer.ErrAlreadySeeded) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		logging.FromContext(r.Context()).InfoContext(r.Context(), "Lifetime totals seeded",
			"served_bytes", served, "upstream_received_bytes", received)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(totals.Snapshot()) //nolint:errcheck
	})
}

func byteCount(r *http.Request, name string) (int64, error) {
	n, err := strconv.ParseInt(r.FormValue(name), 10, 64)
	if err != nil || n < 0 {
		return 0, errors.Errorf("%s must be a non-negative integer, got %q", name, r.FormValue(name))
	}
	return n, nil
}
