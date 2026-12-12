package transfer_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/alecthomas/assert/v2"

	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

func openTotals(t *testing.T, path string) *transfer.Totals {
	t.Helper()
	totals, reset, err := transfer.OpenTotals(path)
	assert.NoError(t, err)
	assert.False(t, reset)
	return totals
}

func TestTotalsSurviveReopening(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "lifetime-totals.json")
	t.Cleanup(transfer.ResetInstalled)
	setupReader(t)

	first := openTotals(t, path)
	first.Install()
	transfer.RecordServed(t.Context(), "git", 700)
	transfer.RecordReceived(t.Context(), transfer.SourceGit, "git", 30)
	assert.NoError(t, first.Save())

	second := openTotals(t, path)
	second.Install()
	transfer.RecordServed(t.Context(), "git", 300)

	assert.Equal(t, transfer.TotalsSnapshot{ServedBytes: 1000, UpstreamReceivedBytes: 30}, second.Snapshot())
}

func TestTotalsArePublishedAsLifetimeCounters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lifetime-totals.json")
	assert.NoError(t, os.WriteFile(path, []byte(`{"served_bytes":5000,"upstream_received_bytes":40}`), 0o600))
	t.Cleanup(transfer.ResetInstalled)
	reader := setupReader(t)

	totals := openTotals(t, path)
	totals.Install()
	transfer.RecordReceived(t.Context(), transfer.SourceHTTP, "git", 2)

	assert.Equal(t, map[string]int64{"": 5000}, sums(t, reader, "cachew.lifetime.served_bytes_total", ""))
	assert.Equal(t, map[string]int64{"": 42}, sums(t, reader, "cachew.lifetime.upstream_received_bytes_total", ""))
}

func TestOpenTotalsMovesACorruptFileAside(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{name: "Unparseable", contents: "{not json"},
		{name: "NegativeCount", contents: `{"served_bytes":-1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "lifetime-totals.json")
			assert.NoError(t, os.WriteFile(path, []byte(tt.contents), 0o600))

			totals, reset, err := transfer.OpenTotals(path)
			assert.NoError(t, err)

			assert.True(t, reset)
			assert.Equal(t, transfer.TotalsSnapshot{}, totals.Snapshot())
			kept, err := os.ReadFile(path + ".corrupt")
			assert.NoError(t, err)
			assert.Equal(t, tt.contents, string(kept))
		})
	}
}

func TestSeedAppliesOnceAcrossRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lifetime-totals.json")
	totals := openTotals(t, path)
	assert.NoError(t, totals.Seed(1000, 10))

	reopened := openTotals(t, path)
	err := reopened.Seed(1000, 10)

	assert.IsError(t, err, transfer.ErrAlreadySeeded)
	assert.Equal(t, transfer.TotalsSnapshot{ServedBytes: 1000, UpstreamReceivedBytes: 10, Seeded: true},
		reopened.Snapshot())
}

func TestSeedRejectsNegativeCounts(t *testing.T) {
	totals := openTotals(t, filepath.Join(t.TempDir(), "lifetime-totals.json"))

	assert.Error(t, totals.Seed(-1, 0))
	assert.Equal(t, transfer.TotalsSnapshot{}, totals.Snapshot())
}

func TestSeedCanBeRetriedAfterAFailedSave(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	totals := openTotals(t, filepath.Join(dir, "lifetime-totals.json"))
	assert.NoError(t, os.WriteFile(dir, nil, 0o600))

	assert.Error(t, totals.Seed(1000, 10))
	assert.Equal(t, transfer.TotalsSnapshot{}, totals.Snapshot())

	assert.NoError(t, os.Remove(dir))
	assert.NoError(t, totals.Seed(1000, 10))
	assert.Equal(t, transfer.TotalsSnapshot{ServedBytes: 1000, UpstreamReceivedBytes: 10, Seeded: true},
		totals.Snapshot())
}
