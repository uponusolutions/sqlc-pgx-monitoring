package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Decider decides for every traced operation at which level it is logged and
// whether it is logged at all. If it returns false, the operation is not
// logged and its span gets neither the error recorded nor a status set. If it
// returns true with slog.LevelError, the error is recorded on the span and the
// span status set to error. Any other level leaves the span untouched, so a
// Decider can log a failed operation, for example as slow, without marking its
// span as failed.
//
// Even if the Decider returns true, the operation is only logged if the
// configured logger is enabled for the returned level.
type Decider func(ctx context.Context, duration time.Duration, err error) (slog.Level, bool)

// DefaultDecider logs every operation: failed ones at slog.LevelError and
// successful ones at slog.LevelInfo.
func DefaultDecider(_ context.Context, _ time.Duration, err error) (slog.Level, bool) {
	if err != nil {
		return slog.LevelError, true
	}

	return slog.LevelInfo, true
}

type optionCtx struct {
	name                  string
	decider               Decider
	meterProvider         metric.MeterProvider
	tracerProvider        trace.TracerProvider
	logger                *slog.Logger
	logArgs               bool
	logArgsLenLimit       int
	includeSQLText        bool
	includeSpanNameSuffix bool
	bucketBoundaries      []float64
}

// Option configures the tracer created by NewDBTracer.
type Option func(*optionCtx)

// WithDecider sets the Decider. Defaults to DefaultDecider. A nil decider is
// ignored.
func WithDecider(decider Decider) Option {
	return func(oc *optionCtx) {
		if decider != nil {
			oc.decider = decider
		}
	}
}

// WithMeterProvider sets the OpenTelemetry meter provider used to create the
// metrics. Defaults to the global meter provider. A nil provider is ignored.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(oc *optionCtx) {
		if mp != nil {
			oc.meterProvider = mp
		}
	}
}

// WithLogger sets the logger operations are logged to. Defaults to
// slog.Default(). A nil logger is ignored.
func WithLogger(logger *slog.Logger) Option {
	return func(oc *optionCtx) {
		if logger != nil {
			oc.logger = logger
		}
	}
}

// WithTracerProvider sets the OpenTelemetry tracer provider used to create
// spans. Defaults to the global tracer provider. A nil provider is ignored.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(oc *optionCtx) {
		if tp != nil {
			oc.tracerProvider = tp
		}
	}
}

// WithLogArgs sets whether query arguments are logged. Defaults to true.
func WithLogArgs(enabled bool) Option {
	return func(oc *optionCtx) {
		oc.logArgs = enabled
	}
}

// WithLogArgsLenLimit sets the length in bytes after which logged string and
// []byte arguments are truncated. Defaults to 64. Values <= 0 use the
// default.
func WithLogArgsLenLimit(limit int) Option {
	return func(oc *optionCtx) {
		oc.logArgsLenLimit = limit
	}
}

// WithIncludeSQLText sets whether the SQL text is added to spans as the
// db.query.text attribute. Defaults to false.
func WithIncludeSQLText(includeSQLText bool) Option {
	return func(oc *optionCtx) {
		oc.includeSQLText = includeSQLText
	}
}

// WithIncludeSpanNameSuffix sets whether the sqlc query name is appended to
// span names, e.g. "postgresql.query GetUser". Defaults to false.
func WithIncludeSpanNameSuffix(includeSpanNameSuffix bool) Option {
	return func(oc *optionCtx) {
		oc.includeSpanNameSuffix = includeSpanNameSuffix
	}
}

// WithBucketBoundaries sets the explicit bucket boundaries, in seconds, of
// the db.client.operation.duration and pgx.pool.trace.acquire.duration
// histograms. An empty slice is ignored and the default boundaries
// (1ms up to 10s) are used.
func WithBucketBoundaries(boundaries ...float64) Option {
	return func(oc *optionCtx) {
		if len(boundaries) > 0 {
			oc.bucketBoundaries = boundaries
		}
	}
}
