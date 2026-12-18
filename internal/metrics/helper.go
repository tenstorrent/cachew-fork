package metrics

import (
	"context"
	"reflect"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// LatencyBuckets spans sub-millisecond cache hits to multi-minute clone, repack and generation work.
//
// The OTel default boundaries stop at 10s, which makes p50/p90/avg unusable for cachew's git path.
func LatencyBuckets() []float64 {
	return []float64{
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
		1, 2.5, 5, 10, 30, 60, 120, 300, 600,
	}
}

// FastLatencyBuckets is for operations well under a minute, such as spool follower waits and ensure-refs.
func FastLatencyBuckets() []float64 {
	return []float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
		1, 2.5, 5, 10, 30,
	}
}

// ByteBuckets covers cachew payload sizes, from bundles of a few KiB to multi-GiB snapshot tarballs.
func ByteBuckets() []float64 {
	return []float64{
		1 << 10, // 1 KiB
		1 << 14, // 16 KiB
		1 << 16, // 64 KiB
		1 << 18, // 256 KiB
		1 << 20, // 1 MiB
		1 << 22, // 4 MiB
		1 << 24, // 16 MiB
		1 << 26, // 64 MiB
		1 << 28, // 256 MiB
		1 << 30, // 1 GiB
		1 << 32, // 4 GiB
		1 << 33, // 8 GiB
		1 << 34, // 16 GiB
		1 << 35, // 32 GiB
	}
}

// SmallCountBuckets is for small integer counts, such as mirror pack files, mostly 1–100 with a long tail.
func SmallCountBuckets() []float64 {
	return []float64{
		1, 2, 5, 10, 25, 50, 100, 250, 500, 1000,
	}
}

// BandwidthMbpsBuckets is for per-request throughput in MiB/s.
//
// It spans slow clients (a few MiB/s) to 100 Gbps server NICs (~12 GiB/s), with headroom past the maximum
// to spot misattribution.
func BandwidthMbpsBuckets() []float64 {
	return []float64{
		1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 15000,
	}
}

// NewHistogram creates a Float64Histogram with explicit bucket boundaries.
//
// Prefer it over NewMetric for histograms: the OTel SDK default boundaries stop at 10 seconds.
func NewHistogram(meter metric.Meter, path, unit, description string, buckets []float64) metric.Float64Histogram {
	h, err := meter.Float64Histogram(
		path,
		metric.WithUnit(unit),
		metric.WithDescription(description),
		metric.WithExplicitBucketBoundaries(buckets...),
	)
	if err != nil {
		panic(err)
	}
	return h
}

// NewConstGauge publishes a value fixed for the life of the process, such as whether a config flag is set.
//
// It is observable because instruments created before otel.SetMeterProvider are stubs that silently drop a one-off
// Record, whereas an observable registration is replayed against the real provider.
func NewConstGauge(
	meter metric.Meter, path, unit, description string, value int64, attrs ...attribute.KeyValue,
) metric.Int64ObservableGauge {
	return NewObservableGauge(meter, path, unit, description, func() int64 { return value }, attrs...)
}

// NewObservableGauge publishes whatever observe, which must not block, returns on every collection.
//
// Prefer it to an Int64Gauge for "current value of X": a synchronous gauge never publishes a steady state nobody
// Records, and this survives construction before metrics initialisation (see [NewConstGauge]).
func NewObservableGauge(
	meter metric.Meter, path, unit, description string, observe func() int64, attrs ...attribute.KeyValue,
) metric.Int64ObservableGauge {
	g, err := meter.Int64ObservableGauge(
		path,
		metric.WithUnit(unit),
		metric.WithDescription(description),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(observe(), metric.WithAttributes(attrs...))
			return nil
		}),
	)
	if err != nil {
		panic(err)
	}
	return g
}

// NewObservableCounter publishes the monotonic total observe, which must not block, returns on every collection.
//
// Use it for a total kept outside the meter, such as one restored from disk, which a synchronous counter could only
// replay as a single jump.
func NewObservableCounter(
	meter metric.Meter, path, unit, description string, observe func() int64, attrs ...attribute.KeyValue,
) metric.Int64ObservableCounter {
	c, err := meter.Int64ObservableCounter(
		path,
		metric.WithUnit(unit),
		metric.WithDescription(description),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(observe(), metric.WithAttributes(attrs...))
			return nil
		}),
	)
	if err != nil {
		panic(err)
	}
	return c
}

// RegisterObservableGauge is [NewObservableGauge] for an owner shorter-lived than the process, which unregisters on close.
//
// An instrument's own callback cannot be detached, so a closed owner would publish a stale value forever and a reopened
// one a duplicate series. observe is called on the collection path, so it must not block.
func RegisterObservableGauge(
	meter metric.Meter, path, unit, description string, observe func() int64, attrs ...attribute.KeyValue,
) metric.Registration {
	g, err := meter.Int64ObservableGauge(path, metric.WithUnit(unit), metric.WithDescription(description))
	if err != nil {
		panic(err)
	}
	registration, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(g, observe(), metric.WithAttributes(attrs...))
		return nil
	}, g)
	if err != nil {
		panic(err)
	}
	return registration
}

// NewMetric creates an OTel instrument of type OM, panicking if OM is unsupported or creation fails.
func NewMetric[OM any](meter metric.Meter, path, unit, description string) OM {
	u := metric.WithUnit(unit)
	d := metric.WithDescription(description)
	switch reflect.TypeFor[OM]().Name() {
	case "Int64Gauge":
		om, err := meter.Int64Gauge(path, u, d)
		if err != nil {
			panic(err)
		}
		return om.(OM)

	case "Int64Counter":
		om, err := meter.Int64Counter(path, u, d)
		if err != nil {
			panic(err)
		}
		return om.(OM)

	case "Float64Histogram":
		om, err := meter.Float64Histogram(path, u, d)
		if err != nil {
			panic(err)
		}
		return om.(OM)

	case "Float64Counter":
		om, err := meter.Float64Counter(path, u, d)
		if err != nil {
			panic(err)
		}
		return om.(OM)
	}
	panic("unsupported metric type")
}
