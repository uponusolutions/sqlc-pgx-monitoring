// Package dbtracer provides a tracer implementation for pgx and pgxpool that integrates with OpenTelemetry.
// dbtracer parses sqlc generated queries to extract query name and command type for better observability.
package dbtracer

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"

	"go.opentelemetry.io/otel/trace"
)

var ErrDatabaseNameEmpty = errors.New("database name is empty")

type Tracer interface {
	pgx.BatchTracer
	pgx.ConnectTracer
	pgx.CopyFromTracer
	pgx.QueryTracer
	pgx.PrepareTracer
	pgxpool.AcquireTracer
	pgxpool.ReleaseTracer
}

// dbTracer implements pgx.QueryTracer, pgx.BatchTracer, pgx.ConnectTracer, and pgx.CopyFromTracer
type dbTracer struct {
	logger          *slog.Logger
	shouldLog       Decider
	databaseName    string
	logArgs         bool
	logArgsLenLimit int

	dbOperationsHist metric.Float64Histogram

	acquireConnectionHist metric.Float64Histogram
	connAcquireCounter    metric.Int64Counter
	connReleaseCounter    metric.Int64Counter

	infoAttrs []attribute.KeyValue

	traceProvider         trace.TracerProvider
	traceLibraryName      string
	includeQueryText      bool
	includeSpanNameSuffix bool
}

func NewDBTracer(
	databaseName string,
	opts ...Option,
) (Tracer, error) {
	if databaseName == "" {
		return nil, ErrDatabaseNameEmpty
	}

	optCtx := optionCtx{
		name: "github.com/uponusolutions/sqlc-pgx-monitoring",
		decider: func(_ context.Context, _ time.Duration, _ error) (slog.Level, bool) {
			return slog.LevelInfo, true
		},
		meterProvider:   otel.GetMeterProvider(),
		traceProvider:   otel.GetTracerProvider(),
		logArgs:         true,
		logArgsLenLimit: 64,
		logger:          slog.Default(),
		includeSQLText:  false,
	}
	for _, opt := range opts {
		opt(&optCtx)
	}

	meter := optCtx.meterProvider.Meter(optCtx.name)

	histogram, err := dbconv.NewClientOperationDuration(meter,
		metric.WithExplicitBucketBoundaries(defaultBucketBoundaries...),
	)

	if err != nil {
		return nil, fmt.Errorf("initializing histogram meter: %w", err)
	}

	connAcquireHist, err := meter.Float64Histogram(
		"pgx.pool.trace.acquire.duration",
		metric.WithDescription("time taken to acquire a connection from the pool"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(defaultBucketBoundaries...),
	)
	if err != nil {
		return nil, fmt.Errorf("initializing trace connection acquire meter: %w", err)
	}

	connAcquireMeter, err := meter.Int64Counter(
		"pgx.pool.trace.acquire.count",
		metric.WithDescription("counter for acquiring connections from the pool"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, fmt.Errorf("initializing trace connection acquire meter: %w", err)
	}

	connReleaseMeter, err := meter.Int64Counter(
		"pgx.pool.trace.release.count",
		metric.WithDescription("counter for releasing connections back to the pool"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, fmt.Errorf("initializing trace connection release meter: %w", err)
	}

	infoSet := attribute.NewSet(
		semconv.DBSystemNamePostgreSQL,
		semconv.DBNamespace(databaseName),
	)

	return &dbTracer{
		logger:                optCtx.logger,
		databaseName:          databaseName,
		shouldLog:             optCtx.decider,
		logArgs:               optCtx.logArgs,
		logArgsLenLimit:       optCtx.logArgsLenLimit,
		dbOperationsHist:      histogram.Float64Histogram,
		traceProvider:         optCtx.traceProvider,
		traceLibraryName:      optCtx.name,
		includeQueryText:      optCtx.includeSQLText,
		includeSpanNameSuffix: optCtx.includeSpanNameSuffix,
		infoAttrs:             infoSet.ToSlice(),
		acquireConnectionHist: connAcquireHist,
		connAcquireCounter:    connAcquireMeter,
		connReleaseCounter:    connReleaseMeter,
	}, nil
}

type ctxKey int

const (
	_ ctxKey = iota
	dbTracerQueryCtxKey
	dbTracerBatchCtxKey
	dbTracerCopyFromCtxKey
	dbTracerConnectCtxKey
	dbTracerPrepareCtxKey
	dbTracerAcquireCtxKey
)

// setSpanStatus records the error on the span and sets the span status based
// on the decider's result. If the decider decided not to log (shouldLog is
// false), neither the error is recorded nor the status is set. The postgres
// error code attribute is always attached if available.
func (dt *dbTracer) setSpanStatus(span trace.Span, level slog.Level, shouldLog bool, err error) {
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			span.SetAttributes(DBStatusCodeKey.String(pgErr.Code))
		}
	}

	if !shouldLog {
		return
	}

	if err != nil {
		span.RecordError(err)
	}

	if level == slog.LevelError {
		var desc string
		if err != nil {
			desc = err.Error()
		}
		span.SetStatus(codes.Error, desc)
	} else {
		span.SetStatus(codes.Ok, "")
	}
}

func (dt *dbTracer) recordDBOperationHistogramMetric(ctx context.Context,
	pgxOperation string, qMD *queryMetadata, duration time.Duration, err error) {
	attrs := []attribute.KeyValue{
		PGXStatusKey.String(pgxStatusFromErr(err)),
		PGXOperationTypeKey.String(pgxOperation),
	}

	if qMD != nil {
		attrs = append(attrs, SQLCQueryNameKey.String(qMD.name),
			SQLCQueryCommandKey.String(qMD.command))
	}

	dt.dbOperationsHist.Record(ctx, duration.Seconds(),
		metric.WithAttributes(dt.infoAttrs...),
		metric.WithAttributes(attrs...))
}

func pgxStatusFromErr(err error) string {
	if err == nil {
		return "OK"
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Severity
	}

	return "UNKNOWN_ERROR"
}

func (dt *dbTracer) logQueryArgs(args []any) []any {
	if !dt.logArgs {
		return nil
	}

	logArgs := make([]any, 0, len(args))
	limit := dt.logArgsLenLimit
	if limit == 0 {
		limit = 64 // default limit if not set
	}

	for _, a := range args {
		switch v := a.(type) {
		case []byte:
			if len(v) <= limit {
				a = hex.EncodeToString(v)
			} else {
				a = fmt.Sprintf("%x (truncated %d bytes)", v[:limit], len(v)-limit)
			}
		case string:
			if len(v) > limit {
				var l int
				for w := 0; l < limit; l += w {
					_, w = utf8.DecodeRuneInString(v[l:])
				}

				if len(v) > l {
					a = fmt.Sprintf("%s (truncated %d bytes)", v[:l], len(v)-l)
				}
			}
		}

		logArgs = append(logArgs, a)
	}

	return logArgs
}

func (dt *dbTracer) spanName(operationName string, qMD *queryMetadata) string {
	if !dt.includeSpanNameSuffix || qMD == nil {
		return operationName
	}

	return fmt.Sprintf("%s %s", operationName, qMD.name)
}

func (dt *dbTracer) getTracer() trace.Tracer {
	return dt.traceProvider.Tracer(dt.traceLibraryName)
}

func extractConnectionID(conn *pgx.Conn) uint32 {
	if conn == nil {
		return 0
	}

	pgConn := conn.PgConn()
	if pgConn != nil {
		pid := pgConn.PID()
		return pid
	}
	return 0
}
