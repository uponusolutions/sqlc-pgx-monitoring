package dbtracer

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

func (s *DBTracerSuite) newTracerWithLogBuffer(level slog.Level, opts ...Option) (Tracer, *bytes.Buffer) {
	s.T().Helper()

	buf := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: level}))

	tracer, err := NewDBTracer(s.defaultDBName, append([]Option{
		WithLogger(logger),
		WithMeterProvider(s.meterProvider),
		WithTracerProvider(s.tracerProvider),
	}, opts...)...)
	s.Require().NoError(err)

	return tracer, buf
}

func (s *DBTracerSuite) runQuery(tracer Tracer, err error) {
	s.T().Helper()

	ctx := tracer.TraceQueryStart(s.ctx, s.pgxConn, pgx.TraceQueryStartData{
		SQL:  s.defaultQuerySQL.statement,
		Args: []any{1},
	})
	tracer.TraceQueryEnd(ctx, s.pgxConn, pgx.TraceQueryEndData{Err: err})
}

func (s *DBTracerSuite) TestPgErrorMetricHasStatusCodeAndErrorType() {
	pgErr := &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: "duplicate key value"}
	s.runQuery(s.dbTracer, pgErr)

	points := s.getHistogramPoints()
	s.Require().Len(points, 1)

	expected := attribute.NewSet(
		semconv.DBSystemNamePostgreSQL,
		semconv.DBNamespace(s.defaultDBName),
		pgxOperationQuery,
		PGXStatusKey.String("ERROR"),
		semconv.DBResponseStatusCode("23505"),
		semconv.ErrorTypeKey.String("23505"),
		SQLCQueryNameKey.String(s.defaultQuerySQL.name),
		SQLCQueryCommandKey.String(s.defaultQuerySQL.command),
	)
	s.EqualAttributeSet(expected, points[0].Attributes)
}

func (s *DBTracerSuite) TestContextErrorMetricHasErrorType() {
	s.runQuery(s.dbTracer, context.DeadlineExceeded)

	points := s.getHistogramPoints()
	s.Require().Len(points, 1)

	errorType, ok := points[0].Attributes.Value(semconv.ErrorTypeKey)
	s.Require().True(ok)
	s.Equal(semconv.ErrorType(context.DeadlineExceeded).Value, errorType)

	_, ok = points[0].Attributes.Value(DBStatusCodeKey)
	s.False(ok)
}

func (s *DBTracerSuite) TestSuccessfulSpanStatusIsUnset() {
	s.runQuery(s.dbTracer, nil)

	spans := s.spanRecorder.Ended()
	s.Require().Len(spans, 1)
	s.Equal(codes.Unset, spans[0].Status().Code)
}

func (s *DBTracerSuite) TestDisabledLogLevelSkipsLogButRecordsSpanError() {
	// The logger only accepts records above error level, so nothing is logged.
	tracer, buf := s.newTracerWithLogBuffer(slog.LevelError + 1)

	s.runQuery(tracer, errors.New("boom"))

	s.Empty(buf.String())

	spans := s.spanRecorder.Ended()
	s.Require().Len(spans, 1)
	s.Equal(codes.Error, spans[0].Status().Code)
	s.Len(spans[0].Events(), 1)
}

func (s *DBTracerSuite) TestErrorBelowErrorLevelIsOnlyLogged() {
	// The Decider reports the error as a slow query only.
	tracer, buf := s.newTracerWithLogBuffer(slog.LevelInfo,
		WithDecider(func(context.Context, time.Duration, error) (slog.Level, bool) {
			return slog.LevelWarn, true
		}))
	pgErr := &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: "duplicate key value"}

	s.runQuery(tracer, pgErr)

	s.Contains(buf.String(), "level=WARN")
	s.Contains(buf.String(), "duplicate key value")

	spans := s.spanRecorder.Ended()
	s.Require().Len(spans, 1)
	s.Equal(codes.Unset, spans[0].Status().Code)
	s.Empty(spans[0].Events())
	s.Equal("23505", s.attributesToMap(spans[0].Attributes())[DBStatusCodeKey].AsString())
}

func (s *DBTracerSuite) TestLoggerLevelFiltersSuccessfulQueries() {
	tracer, buf := s.newTracerWithLogBuffer(slog.LevelWarn)

	s.runQuery(tracer, nil)
	s.Empty(buf.String())

	s.runQuery(tracer, errors.New("boom"))
	s.Contains(buf.String(), "level=ERROR")
	s.Contains(buf.String(), "error=boom")
	s.Contains(buf.String(), "queryName=get_users")
}

func (s *DBTracerSuite) TestLogArgsDisabledOmitsArgsAttribute() {
	tracer, buf := s.newTracerWithLogBuffer(slog.LevelInfo, WithLogArgs(false))

	s.runQuery(tracer, nil)

	s.NotEmpty(buf.String())
	s.NotContains(buf.String(), "args=")
}

func (s *DBTracerSuite) TestLogArgsEnabledIncludesArgsAttribute() {
	tracer, buf := s.newTracerWithLogBuffer(slog.LevelInfo)

	s.runQuery(tracer, nil)

	s.Contains(buf.String(), "args=[1]")
}

func (s *DBTracerSuite) TestNilOptionsAreIgnored() {
	tracer, err := NewDBTracer(s.defaultDBName,
		WithLogger(nil),
		WithDecider(nil),
		WithMeterProvider(nil),
		WithTracerProvider(nil),
		WithBucketBoundaries(),
	)
	s.Require().NoError(err)

	dt := tracer.(*dbTracer)
	s.NotNil(dt.logger)
	s.NotNil(dt.shouldLog)
	s.NotNil(dt.tracer)

	s.NotPanics(func() {
		ctx := tracer.TraceQueryStart(s.ctx, s.pgxConn, pgx.TraceQueryStartData{SQL: s.defaultQuerySQL.statement})
		tracer.TraceQueryEnd(ctx, s.pgxConn, pgx.TraceQueryEndData{})
	})
}

func (s *DBTracerSuite) TestWithBucketBoundaries() {
	// Use a dedicated meter provider: the SDK keeps the first registration of
	// an instrument, and the suite's provider already has default buckets.
	s.metricReader = sdkmetric.NewManualReader()
	s.meterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(s.metricReader))

	boundaries := []float64{0.1, 1, 30, 60}
	tracer, _ := s.newTracerWithLogBuffer(slog.LevelInfo, WithBucketBoundaries(boundaries...))

	s.runQuery(tracer, nil)
	ctx := tracer.TraceAcquireStart(s.ctx, s.pgxPool, pgxpool.TraceAcquireStartData{})
	tracer.TraceAcquireEnd(ctx, s.pgxPool, pgxpool.TraceAcquireEndData{})

	var histograms int
	for _, m := range s.getMetrics() {
		h, ok := m.Data.(metricdata.Histogram[float64])
		if !ok {
			continue
		}
		histograms++
		s.Require().Len(h.DataPoints, 1, m.Name)
		s.Equal(boundaries, h.DataPoints[0].Bounds, m.Name)
	}
	s.Equal(2, histograms)
}

func (s *DBTracerSuite) TestAcquireHistogramHasOperationAttribute() {
	ctx := s.dbTracer.TraceAcquireStart(s.ctx, s.pgxPool, pgxpool.TraceAcquireStartData{})
	s.dbTracer.TraceAcquireEnd(ctx, s.pgxPool, pgxpool.TraceAcquireEndData{})

	var found bool
	for _, m := range s.getMetrics() {
		if m.Name != "pgx.pool.trace.acquire.duration" {
			continue
		}
		found = true
		h := m.Data.(metricdata.Histogram[float64])
		s.Require().Len(h.DataPoints, 1)
		s.EqualAttributeSet(attribute.NewSet(
			semconv.DBSystemNamePostgreSQL,
			semconv.DBNamespace(s.defaultDBName),
			pgxPoolConnOperationAcquire,
			PGXStatusKey.String("OK"),
		), h.DataPoints[0].Attributes)
	}
	s.True(found)
}

func (s *DBTracerSuite) TestDecideRequiresEnabledLogger() {
	tracer, _ := s.newTracerWithLogBuffer(slog.LevelWarn)
	dt := tracer.(*dbTracer)

	dec := dt.decide(s.ctx, time.Millisecond, nil)
	s.Equal(slog.LevelInfo, dec.level)
	s.True(dec.record)
	s.False(dec.log)

	dec = dt.decide(s.ctx, time.Millisecond, errors.New("boom"))
	s.True(dec.record)
	s.True(dec.log)
}
