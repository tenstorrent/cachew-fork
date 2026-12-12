package transfer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/alecthomas/errors"
	"go.opentelemetry.io/otel"

	"github.com/tenstorrent/internal-cachew/internal/metrics"
)

// ErrAlreadySeeded is returned by [Totals.Seed] after the totals were seeded once.
var ErrAlreadySeeded = errors.New("lifetime totals were already seeded")

// installed receives every RecordServed and RecordReceived once [Totals.Install] runs.
//
//nolint:gochecknoglobals // Recording is package-level, like the global meter it records alongside.
var installed atomic.Pointer[Totals]

// Totals are the served and upstream-received byte totals across every process
// that has used the same file, unlike the process counters, which restart at
// zero.
type Totals struct {
	path     string
	served   atomic.Int64
	received atomic.Int64
	// mu serialises Save and Seed, so a seed cannot be lost to a concurrent save
	// and is never applied twice.
	mu     sync.Mutex
	seeded bool
}

// TotalsSnapshot is the persisted form of [Totals].
type TotalsSnapshot struct {
	ServedBytes           int64 `json:"served_bytes"`
	UpstreamReceivedBytes int64 `json:"upstream_received_bytes"`
	Seeded                bool  `json:"seeded"`
}

// OpenTotals restores the totals saved at path, starting from zero when there is
// no file. A file that does not parse is moved aside to path+".corrupt" and the
// totals start from zero; reset reports that this happened.
func OpenTotals(path string) (totals *Totals, reset bool, err error) {
	totals = &Totals{path: path}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return totals, false, nil
	}
	if err != nil {
		return nil, false, errors.Errorf("read lifetime totals: %w", err)
	}
	var snapshot TotalsSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil || snapshot.ServedBytes < 0 || snapshot.UpstreamReceivedBytes < 0 {
		if err := os.Rename(path, path+".corrupt"); err != nil {
			return nil, false, errors.Errorf("move aside corrupt lifetime totals: %w", err)
		}
		return totals, true, nil
	}
	totals.served.Store(snapshot.ServedBytes)
	totals.received.Store(snapshot.UpstreamReceivedBytes)
	totals.seeded = snapshot.Seeded
	return totals, false, nil
}

// Install makes t the totals every RecordServed and RecordReceived adds to, and
// publishes them as cachew.lifetime.* counters.
func (t *Totals) Install() {
	installed.Store(t)
	meter := otel.Meter("cachew.lifetime")
	metrics.NewObservableCounter(meter, "cachew.lifetime.served_bytes_total", "By",
		"Response body bytes written to clients, persisted across restarts", t.served.Load)
	metrics.NewObservableCounter(meter, "cachew.lifetime.upstream_received_bytes_total", "By",
		"Bytes received from upstream servers, persisted across restarts", t.received.Load)
}

// Snapshot returns the current totals.
func (t *Totals) Snapshot() TotalsSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.snapshot()
}

func (t *Totals) snapshot() TotalsSnapshot {
	return TotalsSnapshot{ServedBytes: t.served.Load(), UpstreamReceivedBytes: t.received.Load(), Seeded: t.seeded}
}

// Seed adds history recorded before these totals existed. It succeeds once per
// file, so a repeated seed cannot double count, and saves immediately.
func (t *Totals) Seed(servedBytes, upstreamReceivedBytes int64) error {
	if servedBytes < 0 || upstreamReceivedBytes < 0 {
		return errors.Errorf("seed byte counts must not be negative, got served=%d upstream=%d",
			servedBytes, upstreamReceivedBytes)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.seeded {
		return ErrAlreadySeeded
	}
	// Persist before committing so a failed save leaves the seed retryable.
	// Adding rather than storing keeps bytes recorded while the file is written.
	staged := t.snapshot()
	staged.ServedBytes += servedBytes
	staged.UpstreamReceivedBytes += upstreamReceivedBytes
	staged.Seeded = true
	if err := t.write(staged); err != nil {
		return err
	}
	t.served.Add(servedBytes)
	t.received.Add(upstreamReceivedBytes)
	t.seeded = true
	return nil
}

// Save writes the totals to their file, replacing it atomically.
func (t *Totals) Save() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.write(t.snapshot())
}

func (t *Totals) write(snapshot TotalsSnapshot) error {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return errors.Errorf("encode lifetime totals: %w", err)
	}
	dir := filepath.Dir(t.path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return errors.Errorf("create lifetime totals directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(t.path)+".*.tmp")
	if err != nil {
		return errors.Errorf("create lifetime totals temp file: %w", err)
	}
	defer os.Remove(tmp.Name()) //nolint:errcheck
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close() //nolint:errcheck
		return errors.Errorf("write lifetime totals: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close() //nolint:errcheck
		return errors.Errorf("sync lifetime totals: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return errors.Errorf("close lifetime totals: %w", err)
	}
	if err := os.Rename(tmp.Name(), t.path); err != nil {
		return errors.Errorf("replace lifetime totals: %w", err)
	}
	return nil
}
