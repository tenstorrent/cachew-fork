package transfer

import (
	"context"
	"net/http"
	"slices"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/tenstorrent/internal-cachew/internal/metrics"
)

// RecordServed adds n response body bytes written to clients under prefix, the strategy's mount (git, gomod).
func RecordServed(ctx context.Context, prefix string, n int64) {
	if n <= 0 {
		return
	}
	if totals := installed.Load(); totals != nil {
		totals.served.Add(n)
	}
	counter := metrics.NewMetric[metric.Int64Counter](otel.Meter("cachew.served"),
		"cachew.served_bytes_total", "By",
		"Response body bytes written to clients since process start, by path prefix")
	counter.Add(ctx, n, metric.WithAttributes(attribute.String("prefix", prefix)))
}

// CountServed wraps next so response body bytes count as served under prefixOf(request), unless excluded.
//
// HEAD requests are never counted: net/http discards their bodies but Write still reports the bytes.
func CountServed(next http.Handler, prefixOf func(*http.Request) string, excluded ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix := prefixOf(r)
		if r.Method == http.MethodHead || slices.Contains(excluded, prefix) {
			next.ServeHTTP(w, r)
			return
		}
		counting := &countingWriter{ResponseWriter: w}
		defer func() { RecordServed(r.Context(), prefix, counting.n) }()
		next.ServeHTTP(counting, r)
	})
}

// countingWriter implements http.Flusher because the git spool type-asserts for it; the rest goes via Unwrap.
type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err //nolint:wrapcheck
}

func (w *countingWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush() //nolint:errcheck
}

func (w *countingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
