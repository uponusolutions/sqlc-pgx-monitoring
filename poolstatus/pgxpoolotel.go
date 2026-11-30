// Package poolstatus exports pgxpool statistics as OpenTelemetry metrics.
package poolstatus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
)

const (
	// instrumentationName is the name of the instrumentation library.
	instrumentationName = "github.com/uponusolutions/sqlc-pgx-monitoring"
	// reasonKey is an attribute key for the reason a connection was closed (e.g., "lifetime", "idletime").
	reasonKey = attribute.Key("reason")
)

var (
	// reasonLifetime is an attribute for a connection closed due to exceeding its maximum lifetime.
	reasonLifetime = reasonKey.String("lifetime")
	// reasonIdleTime is an attribute for a connection closed due to exceeding its maximum idle time.
	reasonIdleTime = reasonKey.String("idletime")
)

// ErrPoolNameEmpty is returned by Register if the pool name is empty.
var ErrPoolNameEmpty = errors.New("pool name is empty")

// Stat is the subset of *pgxpool.Stat that is exported as metrics.
type Stat interface {
	AcquireCount() int64
	AcquireDuration() time.Duration
	AcquiredConns() int32
	CanceledAcquireCount() int64
	ConstructingConns() int32
	EmptyAcquireCount() int64
	EmptyAcquireWaitTime() time.Duration
	IdleConns() int32
	MaxConns() int32
	MaxIdleDestroyCount() int64
	MaxLifetimeDestroyCount() int64
	NewConnsCount() int64
	TotalConns() int32
}

// Stater provides pool statistics. It is implemented by *pgxpool.Pool.
type Stater interface {
	Stat() *pgxpool.Stat
}

type stater interface {
	Stat() Stat
}

// config holds the configuration for the metrics registration.
type config struct {
	meter      metric.Meter
	attributes []attribute.KeyValue
}

// Option is a function that configures the metrics registration.
type Option func(*config)

// WithMeterProvider sets the OpenTelemetry MeterProvider to be used for metrics.
// If not provided, the global MeterProvider will be used. A nil provider is
// ignored.
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(c *config) {
		if provider != nil {
			c.meter = provider.Meter(instrumentationName)
		}
	}
}

// WithAttributes adds a set of attributes to all registered metrics. Multiple
// calls accumulate attributes instead of replacing earlier ones.
func WithAttributes(attrs ...attribute.KeyValue) Option {
	return func(c *config) {
		c.attributes = append(c.attributes, attrs...)
	}
}

// Register registers metrics that observe the statistics of the pool.
//
// poolName is reported as the db.client.connection.pool.name attribute on all
// metrics and must be unique within the application. The OpenTelemetry
// semantic conventions recommend server.address:server.port/db.namespace.
//
// The returned registration should be unregistered once the pool is closed,
// otherwise the closed pool keeps being observed.
func Register(stater Stater, poolName string, opts ...Option) (metric.Registration, error) {
	return register(newStaterWrapper(stater), poolName, opts...)
}

func register(stater stater, poolName string, opts ...Option) (metric.Registration, error) {
	if poolName == "" {
		return nil, ErrPoolNameEmpty
	}

	cfg := &config{
		meter: otel.GetMeterProvider().Meter(instrumentationName),
	}
	for _, opt := range opts {
		opt(cfg)
	}

	usage, err := dbconv.NewClientConnectionCountObservable(cfg.meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create usage metric: %w", err)
	}

	maxConns, err := dbconv.NewClientConnectionMaxObservable(cfg.meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create max connections metric: %w", err)
	}

	constructingConns, err := cfg.meter.Int64ObservableUpDownCounter(
		"pgx.pool.connections.constructing",
		metric.WithDescription("Number of connections that are currently being constructed."),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create constructing connections metric: %w", err)
	}

	acquireCount, err := cfg.meter.Int64ObservableCounter(
		"pgx.pool.acquires",
		metric.WithDescription("Cumulative count of successful acquires from the pool."),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create acquire count metric: %w", err)
	}

	canceledAcquireCount, err := cfg.meter.Int64ObservableCounter(
		"pgx.pool.canceled_acquires",
		metric.WithDescription("Cumulative count of acquires from the pool that were canceled by a context."),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create canceled acquire count metric: %w", err)
	}

	waitedForAcquireCount, err := cfg.meter.Int64ObservableCounter(
		"pgx.pool.waited_for_acquires",
		metric.WithDescription("Cumulative count of acquires that waited for a resource to be released or constructed because the pool was empty."),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create waited for acquire count metric: %w", err)
	}

	connsCreated, err := cfg.meter.Int64ObservableCounter(
		"pgx.pool.connections.created",
		metric.WithDescription("Cumulative count of new connections opened."),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create connections created metric: %w", err)
	}

	connsDestroyed, err := cfg.meter.Int64ObservableCounter(
		"pgx.pool.connections.destroyed",
		metric.WithDescription("Cumulative count of connections destroyed, with a reason attribute."),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create connections destroyed metric: %w", err)
	}

	acquireTime, err := cfg.meter.Float64ObservableCounter(
		"pgx.pool.acquire.time",
		metric.WithDescription("Total duration of all successful acquires from the pool."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create acquire time metric: %w", err)
	}

	waitedForAcquireTime, err := cfg.meter.Float64ObservableCounter(
		"pgx.pool.acquire.wait.time",
		metric.WithDescription("The cumulative time successful acquires from the pool waited for a resource to be released or constructed because the pool was empty."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create acquire wait time metric: %w", err)
	}

	attrs := append([]attribute.KeyValue{usage.AttrClientConnectionPoolName(poolName)}, cfg.attributes...)
	obsOpts := metric.WithAttributeSet(attribute.NewSet(attrs...))
	stateUsed := metric.WithAttributes(usage.AttrClientConnectionState(dbconv.ClientConnectionStateUsed))
	stateIdle := metric.WithAttributes(usage.AttrClientConnectionState(dbconv.ClientConnectionStateIdle))
	destroyedLifetime := metric.WithAttributes(reasonLifetime)
	destroyedIdleTime := metric.WithAttributes(reasonIdleTime)

	reg, err := cfg.meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
			stats := stater.Stat()

			// Gauges
			o.ObserveInt64(usage.Inst(), int64(stats.AcquiredConns()), obsOpts, stateUsed)
			o.ObserveInt64(usage.Inst(), int64(stats.IdleConns()), obsOpts, stateIdle)
			o.ObserveInt64(maxConns.Inst(), int64(stats.MaxConns()), obsOpts)
			o.ObserveInt64(constructingConns, int64(stats.ConstructingConns()), obsOpts)

			// Counters
			o.ObserveInt64(acquireCount, stats.AcquireCount(), obsOpts)
			o.ObserveInt64(canceledAcquireCount, stats.CanceledAcquireCount(), obsOpts)
			o.ObserveInt64(waitedForAcquireCount, stats.EmptyAcquireCount(), obsOpts)
			o.ObserveInt64(connsCreated, stats.NewConnsCount(), obsOpts)

			o.ObserveInt64(connsDestroyed, stats.MaxLifetimeDestroyCount(), obsOpts, destroyedLifetime)
			o.ObserveInt64(connsDestroyed, stats.MaxIdleDestroyCount(), obsOpts, destroyedIdleTime)

			// Duration counters
			o.ObserveFloat64(acquireTime, stats.AcquireDuration().Seconds(), obsOpts)
			o.ObserveFloat64(waitedForAcquireTime, stats.EmptyAcquireWaitTime().Seconds(), obsOpts)

			return nil
		},
		usage.Inst(), maxConns.Inst(), constructingConns, acquireCount, canceledAcquireCount, waitedForAcquireCount,
		connsCreated, connsDestroyed, acquireTime, waitedForAcquireTime,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register metric callback: %w", err)
	}

	return reg, nil
}

type staterWrapper struct {
	s Stater
}

func (s *staterWrapper) Stat() Stat {
	return s.s.Stat()
}

func newStaterWrapper(stater Stater) stater {
	return &staterWrapper{
		s: stater,
	}
}
