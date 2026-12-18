// Package gomodobject derives cache keys and metadata for the gomod strategy's cached module files.
//
// It lives outside internal/strategy/gomod because internal/strategy needs it to authorize
// object reads, and internal/strategy/gomod imports internal/strategy.
package gomodobject

import (
	"maps"
	"net/http"
	"strconv"
	"strings"

	"golang.org/x/mod/module"

	"github.com/tenstorrent/internal-cachew/internal/cache"
)

// Namespace is the gomod strategy's cache namespace: its registered name, which the registry namespaces by.
const Namespace = "gomod"

const (
	// NameHeader is object metadata carrying the module proxy path, e.g. "example.com/mod/@v/v1.0.0.zip".
	NameHeader = "X-Cachew-Gomod-Name"
	// PrivateHeader is object metadata recording whether the module is private, so reads need authorizing.
	PrivateHeader = "X-Cachew-Gomod-Private"
)

// MetadataHeaders are the object metadata headers this package owns.
var MetadataHeaders = []string{NameHeader, PrivateHeader} //nolint:gochecknoglobals

// An Object is a cached module file's cache key paired with metadata recording its module.
//
// Key and metadata are produced together so no module file is written without the module
// that authorizing reads of it depends on.
type Object struct {
	// Key is the object's cache key.
	Key cache.Key
	// Name is the module proxy path the object was cached for.
	Name string
	// Private reports whether the module resolves to a private repository.
	Private bool
}

// New is the object holding the module proxy path name, cached from a private repository or not.
func New(name string, private bool) Object {
	return Object{Key: cache.NewKey(name), Name: name, Private: private}
}

// Headers returns the metadata recording this object's module, merged over any caller headers.
func (o Object) Headers(base ...http.Header) http.Header {
	headers := http.Header{}
	for _, h := range base {
		maps.Copy(headers, h.Clone())
	}
	headers.Set(NameHeader, o.Name)
	headers.Set(PrivateHeader, strconv.FormatBool(o.Private))
	return headers
}

// Module returns a cached object's module path, whether it is private, and whether that is known.
//
// Keys hash the proxy path, so metadata that reproduces the key cannot relabel a private module or
// flip Private without rewriting the content. Otherwise ok is false and callers must fail closed.
func Module(key cache.Key, headers http.Header) (modulePath string, private, ok bool) {
	name := headers.Get(NameHeader)
	rawPrivate := headers.Get(PrivateHeader)
	if name == "" || rawPrivate == "" {
		return "", false, false
	}
	if cache.NewKey(name) != key {
		return "", false, false
	}
	// An unparseable claim is treated as private rather than serving its object to anyone.
	private, err := strconv.ParseBool(rawPrivate)
	if err != nil {
		private = true
	}
	// The module proxy itself splits paths at the first "/@".
	escaped, _, found := strings.Cut(name, "/@")
	if !found || escaped == "" {
		return "", private, false
	}
	unescaped, err := module.UnescapePath(escaped)
	if err != nil {
		return "", private, false
	}
	return unescaped, private, true
}

// GitURL is the single derivation of the repository a module path names.
//
// Authorization and content resolution share it so the repository authorized is the one served.
func GitURL(modulePath string) string {
	return "https://" + modulePath
}
