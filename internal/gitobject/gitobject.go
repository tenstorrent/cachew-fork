// Package gitobject derives cache keys and metadata for the git strategy's cached artefacts.
//
// It lives outside internal/strategy/git because internal/strategy needs it to authorize
// object reads, and internal/strategy/git imports internal/strategy.
package gitobject

import (
	"maps"
	"net/http"

	"github.com/tenstorrent/internal-cachew/internal/cache"
)

// Namespace is the git strategy's cache namespace: its registered name, which the registry namespaces by.
const Namespace = "git"

const (
	// UpstreamHeader is object metadata carrying the upstream repository URL an object was cached for.
	UpstreamHeader = "X-Cachew-Git-Upstream"
	// KindHeader is object metadata carrying the key suffix identifying which artefact an object holds.
	KindHeader = "X-Cachew-Git-Object"
)

// MetadataHeaders are the object metadata headers this package owns.
//
// Callers persisting client-supplied metadata must strip them so a client cannot claim a repository.
var MetadataHeaders = []string{UpstreamHeader, KindHeader} //nolint:gochecknoglobals

// An Object is a repository artefact's cache key paired with metadata recording its repository.
//
// Key and metadata are produced together so no git object is written without the repository
// that authorizing reads of it depends on.
type Object struct {
	// Key is the object's cache key.
	Key cache.Key
	// Upstream is the upstream repository URL the object was cached for.
	Upstream string
	// Kind is the key suffix identifying which artefact the object holds.
	Kind string
}

// Snapshot is a repository's working-tree snapshot archive.
func Snapshot(upstreamURL string) Object { return newObject(upstreamURL, "snapshot") }

// MirrorSnapshot is the archive of a repository's bare mirror.
func MirrorSnapshot(upstreamURL string) Object { return newObject(upstreamURL, "mirror-snapshot") }

// LFSSnapshot is the archive of a repository's fetched Git LFS objects.
func LFSSnapshot(upstreamURL string) Object { return newObject(upstreamURL, "lfs-snapshot") }

// Bundle is the git bundle carrying the commits between baseCommit and a repository's HEAD.
func Bundle(upstreamURL, baseCommit string) Object {
	return newObject(upstreamURL, "bundle."+baseCommit)
}

func newObject(upstreamURL, kind string) Object {
	return Object{Key: cache.NewKey(upstreamURL + "." + kind), Upstream: upstreamURL, Kind: kind}
}

// Headers returns the metadata recording this object's repository, merged over any caller headers.
func (o Object) Headers(base ...http.Header) http.Header {
	headers := http.Header{}
	for _, h := range base {
		maps.Copy(headers, h.Clone())
	}
	headers.Set(UpstreamHeader, o.Upstream)
	headers.Set(KindHeader, o.Kind)
	return headers
}

// Repository returns the upstream repository URL a cached object belongs to, if it can be established.
//
// Keys hash upstream and kind, so metadata that reproduces the key cannot relabel a private object as
// public. Otherwise ok is false and callers must fail closed.
func Repository(key cache.Key, headers http.Header) (upstreamURL string, ok bool) {
	upstream := headers.Get(UpstreamHeader)
	kind := headers.Get(KindHeader)
	if upstream == "" || kind == "" {
		return "", false
	}
	if cache.NewKey(upstream+"."+kind) != key {
		return "", false
	}
	return upstream, true
}
