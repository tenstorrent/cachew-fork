package gitclone

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

// packFileSizes swallows read errors because the sizes only feed a metric, which must never fail a clone or fetch.
func packFileSizes(repoPath string) map[string]int64 { //nolint:privatedoc // explains why errors are ignored
	entries, err := os.ReadDir(filepath.Join(repoPath, "objects", "pack"))
	if err != nil {
		return nil
	}
	sizes := make(map[string]int64, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".pack") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		sizes[entry.Name()] = info.Size()
	}
	return sizes
}

// recordReceivedPacks counts packs new since before as data received from upstream.
//
// Valid because mirrors never unpack and fetches exclude repack/prune, so new packs are the transfer.
// Thin packs are completed on receipt, so this slightly overstates wire bytes.
func recordReceivedPacks(ctx context.Context, before, after map[string]int64) { //nolint:privatedoc // documents the invariant the count relies on
	var received int64
	for name, size := range after {
		if _, existed := before[name]; !existed {
			received += size
		}
	}
	transfer.RecordReceived(ctx, transfer.SourceGit, "git", received)
}
