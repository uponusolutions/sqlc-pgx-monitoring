package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

type traceBatchData struct {
	startTime    time.Time // 24 bytes
	lastQueryEnd time.Time // 24 bytes
	qMD          *queryMetadata
}

var (
	pgxOperationBatch      = PGXOperationTypeKey.String("batch")
	pgxOperationBatchQuery = PGXOperationTypeKey.String("batch.query")
)

func (dt *dbTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, batch pgx.TraceBatchStartData) context.Context {
	// sqlc does not allow mixing different queries in the same batch, so every
	// queued query shares the same operation name. We derive it from the first
	// query and use it to name the batch span, matching the per-query spans.
	var batchQMD *queryMetadata
	if batch.Batch != nil && len(batch.Batch.QueuedQueries) > 0 {
		batchQMD = queryMetadataFromSQL(batch.Batch.QueuedQueries[0].SQL)
	}

	ctx, span := dt.getTracer().Start(ctx, dt.spanName("postgresql.batch", batchQMD),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(dt.infoAttrs...),
		trace.WithAttributes(pgxOperationBatch))

	if batchQMD != nil {
		span.SetAttributes(
			SQLCQueryNameKey.String(batchQMD.name),
			SQLCQueryCommandKey.String(batchQMD.command),
			semconv.DBOperationName(batchQMD.name),
		)
	}

	now := time.Now()

	return context.WithValue(ctx, dbTracerBatchCtxKey, &traceBatchData{
		startTime:    now,
		lastQueryEnd: now,
		qMD:          batchQMD,
	})
}

func (dt *dbTracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	traceData, ok := ctx.Value(dbTracerBatchCtxKey).(*traceBatchData)
	if !ok || traceData == nil {
		return
	}

	// pgx reads batch results sequentially, so a single query starts when the
	// previous query's result arrived (or when the batch started).
	start := traceData.lastQueryEnd
	now := time.Now()
	interval := now.Sub(start)
	traceData.lastQueryEnd = now

	qMD := queryMetadataFromSQL(data.SQL)

	_, span := dt.getTracer().Start(ctx, dt.spanName("postgresql.batch.query", qMD),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithTimestamp(start),
		trace.WithAttributes(dt.infoAttrs...),
		trace.WithAttributes(pgxOperationBatchQuery))
	defer span.End(trace.WithTimestamp(now))

	if qMD != nil {
		span.SetAttributes(
			SQLCQueryNameKey.String(qMD.name),
			SQLCQueryCommandKey.String(qMD.command),
			semconv.DBOperationName(qMD.name),
		)
	}

	if dt.includeQueryText {
		span.SetAttributes(semconv.DBQueryText(data.SQL))
	}

	var logAttrs []slog.Attr
	level, shouldLog := dt.shouldLog(ctx, interval, data.Err)

	dt.setSpanStatus(span, level, shouldLog, data.Err)

	if data.Err != nil {
		logAttrs = append(logAttrs, slog.String("error", data.Err.Error()))
	} else {
		logAttrs = append(logAttrs, slog.String("commandTag", data.CommandTag.String()))
	}

	if shouldLog {
		logAttrs = append(logAttrs, slog.String("sql", data.SQL),
			slog.Any("args", dt.logQueryArgs(data.Args)),
			slog.Duration("time", interval),
			slog.Uint64("pid", uint64(extractConnectionID(conn))),
		)

		dt.logger.LogAttrs(ctx, level,
			"batch query",
			logAttrs...,
		)
	}
}

func (dt *dbTracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	traceData, ok := ctx.Value(dbTracerBatchCtxKey).(*traceBatchData)
	if !ok || traceData == nil {
		return
	}
	interval := time.Since(traceData.startTime)

	span := trace.SpanFromContext(ctx)
	defer span.End()

	dt.recordDBOperationHistogramMetric(ctx, "batch", traceData.qMD, interval, data.Err)

	var logAttrs []slog.Attr
	level, shouldLog := dt.shouldLog(ctx, interval, data.Err)

	dt.setSpanStatus(span, level, shouldLog, data.Err)

	if data.Err != nil {
		logAttrs = append(logAttrs, slog.String("error", data.Err.Error()))
	}

	if shouldLog {
		logAttrs = append(logAttrs, slog.Duration("interval", interval),
			slog.Uint64("pid", uint64(extractConnectionID(conn))),
		)

		dt.logger.LogAttrs(ctx, level,
			"batch end",
			logAttrs...,
		)
	}
}
