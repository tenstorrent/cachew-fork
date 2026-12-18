package gitclone

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/alecthomas/errors"
)

// lastServedFile is the name of the record inside the mirror root.
//
// It lives on the mirrors' single-writer volume, not the shared metadata store, because the timestamps describe
// that volume's contents; wiping the mirror root then wipes the bookkeeping too.
const lastServedFile = ".last-served.json"

// lastServedGranularity is how stale a timestamp must be before it is rewritten.
//
// It keeps a disk write off every serve for an idle timer measured in days, like Linux's relatime.
const lastServedGranularity = time.Hour

// lastServedStore records when each mirror was last asked for by a client.
//
// Writes are write-through so an unclean shutdown loses at most lastServedGranularity of freshness.
type lastServedStore struct {
	path  string
	mu    sync.Mutex
	times map[string]time.Time
}

// loadLastServedStore treats a missing or corrupt record as empty rather than failing.
//
// The mirrors are intact; the worst case is delayed eviction, not lost data.
func loadLastServedStore(mirrorRoot string) *lastServedStore { //nolint:privatedoc // explains why corruption is tolerated
	s := &lastServedStore{
		path:  filepath.Join(mirrorRoot, lastServedFile),
		times: map[string]time.Time{},
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return s
	}
	var raw map[string]int64
	if err := json.Unmarshal(data, &raw); err != nil {
		return s
	}
	for url, unix := range raw {
		s.times[url] = time.Unix(unix, 0)
	}
	return s
}

func (s *lastServedStore) get(upstreamURL string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.times[upstreamURL]
}

// record stores now for upstreamURL unless already within lastServedGranularity, reporting whether it wrote.
func (s *lastServedStore) record(upstreamURL string, now time.Time) (bool, error) { //nolint:privatedoc // explains the write throttling
	s.mu.Lock()
	defer s.mu.Unlock()
	previous, existed := s.times[upstreamURL]
	if existed && now.Sub(previous) < lastServedGranularity {
		return false, nil
	}
	s.times[upstreamURL] = now
	if err := s.flushLocked(); err != nil {
		// The in-memory time throttles writes, so keeping an unpersisted one would suppress the next write too.
		if existed {
			s.times[upstreamURL] = previous
		} else {
			delete(s.times, upstreamURL)
		}
		return false, err
	}
	return true, nil
}

// seedMissing records now for each URL without a record, persisting it so unserved mirrors keep ageing.
//
// Otherwise deploys more frequent than mirror-ttl would reset the clock and the mirror would never be evicted.
// It flushes once per batch because startup seeds every mirror at once and a flush rewrites the whole file.
func (s *lastServedStore) seedMissing(upstreamURLs []string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var added []string
	for _, url := range upstreamURLs {
		if _, ok := s.times[url]; ok {
			continue
		}
		s.times[url] = now
		added = append(added, url)
	}
	if len(added) == 0 {
		return nil
	}
	if err := s.flushLocked(); err != nil {
		// Unpersisted seeds left in memory would make later seeding skip them and record() throttle against them.
		for _, url := range added {
			delete(s.times, url)
		}
		return err
	}
	return nil
}

// forget stops an evicted repository re-appearing as ancient if it is cloned again.
func (s *lastServedStore) forget(upstreamURL string) error { //nolint:privatedoc // explains why eviction must forget
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.times[upstreamURL]; !ok {
		return nil
	}
	delete(s.times, upstreamURL)
	return s.flushLocked()
}

func (s *lastServedStore) flushLocked() error {
	raw := make(map[string]int64, len(s.times))
	for url, t := range s.times {
		raw[url] = t.Unix()
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return errors.Wrap(err, "marshal last-served record")
	}
	// Write-and-rename because a torn file would reset every repository's idle clock.
	tmp, err := os.CreateTemp(filepath.Dir(s.path), lastServedFile+".*")
	if err != nil {
		return errors.Wrap(err, "create last-served temp file")
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return errors.Wrap(err, "write last-served record")
	}
	if err := tmp.Close(); err != nil {
		return errors.Wrap(err, "close last-served record")
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return errors.Wrap(err, "replace last-served record")
	}
	return nil
}
