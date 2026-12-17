package cache

import (
	"net/http"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/tenstorrent/internal-cachew/internal/logging"
)

func TestUpdateMetadataExtendsExpiry(t *testing.T) {
	const maxTTL = time.Hour
	backends := []struct {
		name   string
		open   func(t *testing.T) Cache
		expiry func(t *testing.T, c Cache, key Key) time.Time
	}{
		{
			name: "Memory",
			open: func(t *testing.T) Cache {
				_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
				m, err := NewMemory(ctx, MemoryConfig{MaxTTL: maxTTL})
				assert.NoError(t, err)
				return m
			},
			expiry: func(t *testing.T, c Cache, key Key) time.Time {
				t.Helper()
				m := c.(*Memory) //nolint:forcetypeassert
				m.mu.RLock()
				defer m.mu.RUnlock()
				entry, ok := m.entries[m.namespace][key]
				assert.True(t, ok)
				return entry.expiresAt
			},
		},
		{
			name: "Disk",
			open: func(t *testing.T) Cache {
				_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
				d, err := NewDisk(ctx, DiskConfig{Root: t.TempDir(), MaxTTL: maxTTL})
				assert.NoError(t, err)
				return d
			},
			expiry: func(t *testing.T, c Cache, key Key) time.Time {
				t.Helper()
				d := c.(*Disk) //nolint:forcetypeassert
				expiresAt, err := d.db.getTTL(d.namespace, key)
				assert.NoError(t, err)
				return expiresAt
			},
		},
		{
			name: "S3",
			open: func(t *testing.T) Cache { return newS3(t) },
			expiry: func(t *testing.T, c Cache, key Key) time.Time {
				t.Helper()
				s := c.(*S3) //nolint:forcetypeassert
				meta, err := s.readMeta(t.Context(), s.namespace, key)
				assert.NoError(t, err)
				return meta.ExpiresAt
			},
		},
	}
	ttls := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{name: "ZeroMeansMaxTTL", ttl: 0, want: maxTTL},
		{name: "Explicit", ttl: 30 * time.Minute, want: 30 * time.Minute},
		{name: "CappedAtMaxTTL", ttl: 2 * maxTTL, want: maxTTL},
	}
	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			c := backend.open(t)
			defer c.Close()
			for _, tt := range ttls {
				t.Run(tt.name, func(t *testing.T) {
					ctx := t.Context()
					key := NewKey("update-metadata-expiry-" + tt.name)
					w, err := c.Create(ctx, key, nil, time.Minute)
					assert.NoError(t, err)
					_, err = w.Write([]byte("body"))
					assert.NoError(t, err)
					assert.NoError(t, w.Close())

					before := time.Now()
					assert.NoError(t, c.UpdateMetadata(ctx, key, http.Header{"X-Checked": {"yes"}}, tt.ttl))
					after := time.Now()

					// S3 rounds expiry up to the next whole second.
					got := backend.expiry(t, c, key)
					assert.False(t, got.Before(before.Add(tt.want)), "expiry %s is earlier than now+%s", got, tt.want)
					assert.False(t, got.After(after.Add(tt.want+time.Second)), "expiry %s is later than now+%s", got, tt.want)
				})
			}
		})
	}
}

func TestMemoryCreateCapsTTLAtMaxTTL(t *testing.T) {
	_, ctx, _ := logging.Configure(t.Context(), logging.Config{Level: "error"})
	m, err := NewMemory(ctx, MemoryConfig{MaxTTL: time.Hour})
	assert.NoError(t, err)
	defer m.Close()

	key := NewKey("create-caps-ttl")
	before := time.Now()
	w, err := m.Create(ctx, key, nil, 2*time.Hour)
	assert.NoError(t, err)
	assert.NoError(t, w.Close())

	m.mu.RLock()
	defer m.mu.RUnlock()
	got := m.entries[m.namespace][key].expiresAt
	assert.False(t, got.After(time.Now().Add(time.Hour)), "expiry %s exceeds MaxTTL", got)
	assert.False(t, got.Before(before.Add(time.Hour)), "expiry %s is short of MaxTTL", got)
}
