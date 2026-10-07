package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type Decider func(ctx context.Context, duration time.Duration, err error) (slog.Level, bool)

type optionCtx struct {
	name                  string
	decider               Decider
	meterProvider         metric.MeterProvider
	traceProvider         trace.TracerProvider
	logger                *slog.Logger
	logArgs               bool
	logArgsLenLimit       int
	includeSQLText        bool
	includeSpanNameSuffix bool
}

type Option func(*optionCtx)

func WithDecider(shouldLog Decider) Option {
	return func(oc *optionCtx) {
		oc.decider = shouldLog
	}
}

func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(oc *optionCtx) {
		oc.meterProvider = mp
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(oc *optionCtx) {
		oc.logger = logger
	}
}

func WithTraceProvider(tp trace.TracerProvider) Option {
	return func(oc *optionCtx) {
		oc.traceProvider = tp
	}
}

func WithLogArgs(enabled bool) Option {
	return func(oc *optionCtx) {
		oc.logArgs = enabled
	}
}

func WithLogArgsLenLimit(limit int) Option {
	return func(oc *optionCtx) {
		oc.logArgsLenLimit = limit
	}
}

func WithIncludeSQLText(includeSQLText bool) Option {
	return func(oc *optionCtx) {
		oc.includeSQLText = includeSQLText
	}
}

func WithIncludeSpanNameSuffix(includeSpanNameSuffix bool) Option {
	return func(oc *optionCtx) {
		oc.includeSpanNameSuffix = includeSpanNameSuffix
	}
}
