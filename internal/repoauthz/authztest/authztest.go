// Package authztest serves ref advertisements that authorization probes accept, so fake git hosts grant like real ones.
package authztest

import "net/http"

// Advertisement is the smallest well-formed upload-pack ref advertisement: the service pkt-line, then a flush packet.
const Advertisement = "001e# service=git-upload-pack\n0000"

// ContentType is the media type a smart-HTTP server sends with Advertisement.
const ContentType = "application/x-git-upload-pack-advertisement"

// WriteAdvertisement responds as an upstream that serves the repository to the request's credentials.
func WriteAdvertisement(w http.ResponseWriter) {
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(Advertisement)) //nolint:errcheck // a test server has nowhere to report this
}
