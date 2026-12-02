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

var _ Tracer = (*dbTracer)(nil)

type dbTracer struct {
	logger          *slog.Logger
	shouldLog       Decider
	logArgs         bool
	logArgsLenLimit int

	dbOperationsHist dbconv.ClientOperationDuration

	acquireConnectionHist metric.Float64Histogram
	connAcquireCounter    metric.Int64Counter
	connReleaseCounter    metric.Int64Counter

	infoAttrs []attribute.KeyValue

	tracer                trace.Tracer
	includeQueryText      bool
	includeSpanNameSuffix bool
}

// NewDBTracer creates a tracer that records spans, metrics and logs for pgx
// and pgxpool operations. databaseName is reported as the db.namespace
// attribute and must not be empty.
func NewDBTracer(
	databaseName string,
	opts ...Option,
) (Tracer, error) {
	if databaseName == "" {
		return nil, ErrDatabaseNameEmpty
	}

	optCtx := optionCtx{
		name:             "github.com/uponusolutions/sqlc-pgx-monitoring",
		decider:          DefaultDecider,
		meterProvider:    otel.GetMeterProvider(),
		tracerProvider:   otel.GetTracerProvider(),
		logArgs:          true,
		logArgsLenLimit:  defaultLogArgsLenLimit,
		logger:           slog.Default(),
		includeSQLText:   false,
		bucketBoundaries: defaultBucketBoundaries,
	}
	for _, opt := range opts {
		opt(&optCtx)
	}

	meter := optCtx.meterProvider.Meter(optCtx.name)

	histogram, err := dbconv.NewClientOperationDuration(meter,
		metric.WithExplicitBucketBoundaries(optCtx.bucketBoundaries...),
	)
	if err != nil {
		return nil, fmt.Errorf("initializing histogram meter: %w", err)
	}

	connAcquireHist, err := meter.Float64Histogram(
		"pgx.pool.trace.acquire.duration",
		metric.WithDescription("time taken to acquire a connection from the pool"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(optCtx.bucketBoundaries...),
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
		shouldLog:             optCtx.decider,
		logArgs:               optCtx.logArgs,
		logArgsLenLimit:       optCtx.logArgsLenLimit,
		dbOperationsHist:      histogram,
		tracer:                optCtx.tracerProvider.Tracer(optCtx.name),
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

func (dt *dbTracer) startSpan(
	ctx context.Context,
	name string,
	attrs []attribute.KeyValue,
	opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	opts = append(opts,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(dt.infoAttrs...),
		trace.WithAttributes(attrs...),
	)

	return dt.tracer.Start(ctx, name, opts...)
}

func sqlcAttributes(qMD *queryMetadata) []attribute.KeyValue {
	if qMD == nil {
		return nil
	}

	return []attribute.KeyValue{
		SQLCQueryNameKey.String(qMD.name),
		SQLCQueryCommandKey.String(qMD.command),
		semconv.DBOperationName(qMD.name),
	}
}

func (dt *dbTracer) queryAttributes(qMD *queryMetadata, sql string) []attribute.KeyValue {
	attrs := sqlcAttributes(qMD)
	if dt.includeQueryText {
		attrs = append(attrs, semconv.DBQueryText(sql))
	}

	return attrs
}

// decision is the outcome of the Decider for a single operation.
type decision struct {
	level slog.Level
	// record reports whether the error is recorded on the span and the span
	// status is set.
	record bool
	// log reports whether a log line is written. It is only true if record
	// is true and the logger is enabled for level.
	log bool
}

// decide runs the Decider for an operation and checks whether the logger is
// enabled for the resulting level, so log attributes are only built if they
// are actually written.
func (dt *dbTracer) decide(ctx context.Context, duration time.Duration, err error) decision {
	level, record := dt.shouldLog(ctx, duration, err)

	return decision{
		level:  level,
		record: record,
		log:    record && dt.logger.Enabled(ctx, level),
	}
}

// log writes a log line for an operation if the decision allows it. The
// error, if any, is appended as the "error" attribute.
func (dt *dbTracer) log(ctx context.Context, dec decision, msg string, err error, attrs ...slog.Attr) {
	if !dec.log {
		return
	}

	if err != nil {
		attrs = append(attrs, slog.Any("error", err))
	}

	dt.logger.LogAttrs(ctx, dec.level, msg, attrs...)
}

// setSpanStatus marks the span as failed if the Decider decided to log the
// operation at slog.LevelError: it records the error on the span and sets the
// span status to error. Following the OpenTelemetry spec for instrumentation
// libraries, the span is left untouched otherwise, so an error the Decider
// reports at a lower level, for example as a slow query, is only logged. The
// postgres error code attribute is always attached if available.
func (dt *dbTracer) setSpanStatus(span trace.Span, dec decision, err error) {
	if code := pgErrorCode(err); code != "" {
		span.SetAttributes(DBStatusCodeKey.String(code))
	}

	if !dec.record || dec.level != slog.LevelError {
		return
	}

	var desc string
	if err != nil {
		span.RecordError(err)
		desc = err.Error()
	}
	span.SetStatus(codes.Error, desc)
}

// pgErrorCode returns the SQLSTATE code of err if it wraps a *pgconn.PgError,
// otherwise an empty string.
func pgErrorCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}

	return ""
}

func (dt *dbTracer) recordDBOperationHistogramMetric(ctx context.Context,
	pgxOperation string, qMD *queryMetadata, duration time.Duration, err error) {
	attrs := []attribute.KeyValue{
		PGXStatusKey.String(pgxStatusFromErr(err)),
		PGXOperationTypeKey.String(pgxOperation),
	}

	if err != nil {
		if code := pgErrorCode(err); code != "" {
			attrs = append(attrs,
				dt.dbOperationsHist.AttrResponseStatusCode(code),
				dt.dbOperationsHist.AttrErrorType(dbconv.ErrorTypeAttr(code)),
			)
		} else {
			attrs = append(attrs, semconv.ErrorType(err))
		}
	}

	if qMD != nil {
		attrs = append(attrs, SQLCQueryNameKey.String(qMD.name),
			SQLCQueryCommandKey.String(qMD.command))
	}

	dt.dbOperationsHist.Inst().Record(ctx, duration.Seconds(),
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

// appendArgsAttr appends the query arguments as the "args" attribute if
// argument logging is enabled.
func (dt *dbTracer) appendArgsAttr(attrs []slog.Attr, args []any) []slog.Attr {
	if !dt.logArgs {
		return attrs
	}

	return append(attrs, slog.Any("args", dt.logQueryArgs(args)))
}

// logQueryArgs formats query arguments for logging, hex encoding []byte
// values and truncating long strings and []byte values.
func (dt *dbTracer) logQueryArgs(args []any) []any {
	logArgs := make([]any, 0, len(args))
	limit := dt.logArgsLenLimit
	if limit <= 0 {
		limit = defaultLogArgsLenLimit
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
