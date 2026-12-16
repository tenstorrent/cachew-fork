package cache_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/errors"
	"go.etcd.io/bbolt"

	"github.com/tenstorrent/internal-cachew/internal/cache"
	"github.com/tenstorrent/internal-cachew/internal/logging"
)

func TestDiskEvictionBySize(t *testing.T) {
	tests := []struct {
		name     string
		readKey1 bool
		evicted  string
		retained []string
	}{
		{name: "EvictsLeastRecentlyWritten", evicted: "key1", retained: []string{"key2", "key3"}},
		{name: "ReadRefreshesRecency", readKey1: true, evicted: "key2", retained: []string{"key1", "key3"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "debug"})

			c, err := cache.NewDisk(ctx, cache.DiskConfig{
				Root:          dir,
				LimitMB:       1,
				MaxTTL:        time.Hour,
				EvictInterval: 50 * time.Millisecond,
			})
			assert.NoError(t, err)
			defer c.Close()

			data := make([]byte, 500*1024)
			write := func(name string) {
				w, err := c.Create(ctx, cache.NewKey(name), nil, time.Hour)
				assert.NoError(t, err)
				_, err = w.Write(data)
				assert.NoError(t, err)
				assert.NoError(t, w.Close())
				time.Sleep(10 * time.Millisecond)
			}

			write("key1")
			write("key2")
			if tt.readKey1 {
				r, _, err := c.Open(ctx, cache.NewKey("key1"))
				assert.NoError(t, err)
				assert.NoError(t, r.Close())
				time.Sleep(10 * time.Millisecond)
			}
			write("key3")

			time.Sleep(200 * time.Millisecond)

			_, _, err = c.Open(ctx, cache.NewKey(tt.evicted))
			assert.Error(t, err)
			for _, name := range tt.retained {
				r, _, err := c.Open(ctx, cache.NewKey(name))
				assert.NoError(t, err)
				assert.NoError(t, r.Close())
			}
		})
	}
}

func TestDiskEvictionKeepsRecentlyRead(t *testing.T) {
	dir := t.TempDir()
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "debug"})

	c, err := cache.NewDisk(ctx, cache.DiskConfig{
		Root:          dir,
		LimitMB:       1,
		MaxTTL:        time.Hour,
		EvictInterval: 50 * time.Millisecond,
	})
	assert.NoError(t, err)
	defer c.Close()

	read := cache.NewKey("read-key")
	unread := cache.NewKey("unread-key")
	overflow := cache.NewKey("overflow-key")

	// Two ~500KB entries stay under the 1MB limit, so nothing is evicted before
	// the read below. The spacing exceeds evict-interval, which is also the
	// window over which a read's LRU bump is throttled.
	writeDiskEntry(ctx, t, c, read)
	time.Sleep(60 * time.Millisecond)
	writeDiskEntry(ctx, t, c, unread)
	time.Sleep(60 * time.Millisecond)

	r, _, err := c.Open(ctx, read)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())
	time.Sleep(10 * time.Millisecond)

	writeDiskEntry(ctx, t, c, overflow)
	time.Sleep(200 * time.Millisecond)

	_, _, err = c.Open(ctx, unread)
	assert.Error(t, err)

	r, _, err = c.Open(ctx, read)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())

	r, _, err = c.Open(ctx, overflow)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())
}

func TestDiskEvictionMissingLastAccessed(t *testing.T) {
	dir := t.TempDir()
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "debug"})

	config := cache.DiskConfig{
		Root:          dir,
		LimitMB:       1,
		MaxTTL:        time.Hour,
		EvictInterval: 50 * time.Millisecond,
	}
	c, err := cache.NewDisk(ctx, config)
	assert.NoError(t, err)

	tracked := cache.NewKey("tracked-key")
	untracked := cache.NewKey("untracked-key")

	writeDiskEntry(ctx, t, c, tracked)
	time.Sleep(10 * time.Millisecond)
	writeDiskEntry(ctx, t, c, untracked)
	assert.NoError(t, c.Close())

	// Reproduce a database written before last access tracking existed, where the newest entry has no record.
	db, err := bbolt.Open(filepath.Join(dir, "metadata.db"), 0600, &bbolt.Options{Timeout: 5 * time.Second})
	assert.NoError(t, err)
	assert.NoError(t, db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte("lastaccessed"))
		if bucket == nil {
			return errors.New("last accessed bucket is missing")
		}
		return errors.WithStack(bucket.Delete([]byte(untracked.String())))
	}))
	assert.NoError(t, db.Close())

	c, err = cache.NewDisk(ctx, config)
	assert.NoError(t, err)
	defer c.Close()

	writeDiskEntry(ctx, t, c, cache.NewKey("overflow-key"))
	time.Sleep(200 * time.Millisecond)

	_, _, err = c.Open(ctx, untracked)
	assert.Error(t, err)

	r, _, err := c.Open(ctx, tracked)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())
}

func TestDiskEvictionAcrossNamespaces(t *testing.T) {
	dir := t.TempDir()
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "debug"})

	// Create cache with 1MB limit
	baseCache, err := cache.NewDisk(ctx, cache.DiskConfig{
		Root:          dir,
		LimitMB:       1,
		MaxTTL:        time.Hour,
		EvictInterval: 50 * time.Millisecond,
	})
	assert.NoError(t, err)
	defer baseCache.Close()

	// Create namespace views
	gitCache := baseCache.Namespace("git")
	gomodCache := baseCache.Namespace("gomod")

	// Create entries in different namespaces
	data := make([]byte, 500*1024)

	// git namespace
	gitKey := cache.NewKey("git-key")
	w, err := gitCache.Create(ctx, gitKey, nil, time.Hour)
	assert.NoError(t, err)
	_, err = w.Write(data)
	assert.NoError(t, err)
	assert.NoError(t, w.Close())
	time.Sleep(10 * time.Millisecond)

	// gomod namespace
	gomodKey := cache.NewKey("gomod-key")
	w, err = gomodCache.Create(ctx, gomodKey, nil, time.Hour)
	assert.NoError(t, err)
	_, err = w.Write(data)
	assert.NoError(t, err)
	assert.NoError(t, w.Close())
	time.Sleep(10 * time.Millisecond)

	// Another git entry to exceed limit
	gitKey2 := cache.NewKey("git-key2")
	w, err = gitCache.Create(ctx, gitKey2, nil, time.Hour)
	assert.NoError(t, err)
	_, err = w.Write(data)
	assert.NoError(t, err)
	assert.NoError(t, w.Close())

	// Wait for eviction
	time.Sleep(200 * time.Millisecond)

	// First git entry (oldest) should be evicted
	_, _, err = gitCache.Open(ctx, gitKey)
	assert.Error(t, err)

	// gomod entry should still exist
	r, _, err := gomodCache.Open(ctx, gomodKey)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())

	// Newer git entry should still exist
	r, _, err = gitCache.Open(ctx, gitKey2)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())
}

func writeDiskEntry(ctx context.Context, t *testing.T, c cache.Cache, key cache.Key) {
	t.Helper()
	w, err := c.Create(ctx, key, nil, time.Hour)
	assert.NoError(t, err)
	_, err = w.Write(make([]byte, 500*1024))
	assert.NoError(t, err)
	assert.NoError(t, w.Close())
}
