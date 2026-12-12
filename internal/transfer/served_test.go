package transfer_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alecthomas/assert/v2"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

// sums returns the value of each int64 sum series of name, keyed by its label value.
func sums(t *testing.T, reader *sdkmetric.ManualReader, name, label string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	assert.NoError(t, reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				value, _ := dp.Attributes.Value(attribute.Key(label))
				out[value.AsString()] += dp.Value
			}
		}
	}
	return out
}

func firstSegment(r *http.Request) string {
	prefix, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return prefix
}

func TestCountServed(t *testing.T) {
	body := strings.Repeat("x", 1000)
	handler := transfer.CountServed(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body[:400])
		_, _ = io.WriteString(w, body[400:])
	}), firstSegment, "_liveness")

	tests := []struct {
		name   string
		method string
		paths  []string
		want   map[string]int64
	}{
		{name: "CountsEveryWriteByPrefix", method: http.MethodGet, paths: []string{"/git/a", "/git/b", "/gomod/c"},
			want: map[string]int64{"git": 2000, "gomod": 1000}},
		{name: "SkipsExcludedPrefixes", method: http.MethodGet, paths: []string{"/_liveness"}, want: map[string]int64{}},
		{name: "SkipsHeadRequests", method: http.MethodHead, paths: []string{"/git/a"}, want: map[string]int64{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := setupReader(t)
			for _, path := range tt.paths {
				handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), tt.method, path, nil))
			}
			assert.Equal(t, tt.want, sums(t, reader, "cachew.served_bytes_total", "prefix"))
		})
	}
}

func TestCountServedKeepsTheWriterFlushable(t *testing.T) {
	setupReader(t)
	var flushable bool
	handler := transfer.CountServed(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		flushable = ok
		if ok {
			flusher.Flush()
		}
	}), firstSegment)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/git/a", nil))

	assert.True(t, flushable)
	assert.True(t, recorder.Flushed)
}
