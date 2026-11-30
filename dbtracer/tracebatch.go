package dbtracer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
)

var errBatchQueryNotExecuted = errors.New("batch query not executed")

type traceBatchData struct {
	span         trace.Span
	startTime    time.Time
	lastQueryEnd time.Time
	qMD          *queryMetadata
	queuedSQL    []string
	queryIndex   int
	ended        bool
}

var (
	pgxOperationBatch      = PGXOperationTypeKey.String("batch")
	pgxOperationBatchQuery = PGXOperationTypeKey.String("batch.query")
)

func (dt *dbTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	// sqlc does not allow mixing different queries in the same batch, so every
	// queued query shares the same operation name. We derive it from the first
	// query and use it to name the batch span, matching the per-query spans.
	var queuedSQL []string
	if data.Batch != nil {
		queuedSQL = make([]string, len(data.Batch.QueuedQueries))
		for i, q := range data.Batch.QueuedQueries {
			queuedSQL[i] = q.SQL
		}
	}

	var batchQMD *queryMetadata
	if len(queuedSQL) > 0 {
		batchQMD = queryMetadataFromSQL(queuedSQL[0])
	}

	ctx, span := dt.startSpan(ctx, dt.spanName("postgresql.batch", batchQMD),
		append(sqlcAttributes(batchQMD), pgxOperationBatch))

	now := time.Now()

	return context.WithValue(ctx, dbTracerBatchCtxKey, &traceBatchData{
		span:         span,
		startTime:    now,
		lastQueryEnd: now,
		qMD:          batchQMD,
		queuedSQL:    queuedSQL,
	})
}

func (dt *dbTracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	traceData, ok := ctx.Value(dbTracerBatchCtxKey).(*traceBatchData)
	if !ok || traceData == nil || traceData.ended {
		return
	}

	// pgx reads batch results sequentially, so a single query starts when the
	// previous query's result arrived (or when the batch started).
	start := traceData.lastQueryEnd
	now := time.Now()
	interval := now.Sub(start)
	traceData.lastQueryEnd = now
	traceData.queryIndex++

	dec := dt.decide(ctx, interval, data.Err)
	dt.recordBatchQuerySpan(ctx, data.SQL, start, now, dec, data.Err)

	if !dec.log {
		return
	}

	var logAttrs []slog.Attr
	if data.Err == nil {
		logAttrs = append(logAttrs, slog.String("commandTag", data.CommandTag.String()))
	}
	logAttrs = append(logAttrs,
		slog.String("sql", data.SQL),
		slog.Duration("time", interval),
		slog.Uint64("pid", uint64(extractConnectionID(conn))),
	)

	logAttrs = dt.appendArgsAttr(logAttrs, data.Args)

	dt.log(ctx, dec, "batch query", data.Err, logAttrs...)
}

func (dt *dbTracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	traceData, ok := ctx.Value(dbTracerBatchCtxKey).(*traceBatchData)
	// pgx calls TraceBatchEnd twice when SendBatch fails early: once from
	// SendBatch itself and once more when the batch results are closed.
	if !ok || traceData == nil || traceData.ended {
		return
	}
	traceData.ended = true

	now := time.Now()
	interval := now.Sub(traceData.startTime)
	dt.recordDBOperationHistogramMetric(ctx, "batch", traceData.qMD, interval, data.Err)

	// pgx stops reporting queued queries after the first failure. Record the
	// remaining ones as failed so it is visible which queries did not run.
	if traceData.queryIndex < len(traceData.queuedSQL) {
		pendingErr := data.Err
		if pendingErr == nil {
			pendingErr = errBatchQueryNotExecuted
		}
		dec := dt.decide(ctx, 0, pendingErr)
		for _, sql := range traceData.queuedSQL[traceData.queryIndex:] {
			dt.recordBatchQuerySpan(ctx, sql, traceData.lastQueryEnd, now, dec, pendingErr)
		}
		traceData.queryIndex = len(traceData.queuedSQL)
	}

	dec := dt.decide(ctx, interval, data.Err)
	dt.setSpanStatus(traceData.span, dec, data.Err)
	traceData.span.End()

	dt.log(ctx, dec, "batch end", data.Err,
		slog.Duration("time", interval),
		slog.Uint64("pid", uint64(extractConnectionID(conn))),
	)
}

func (dt *dbTracer) recordBatchQuerySpan(
	ctx context.Context,
	sql string,
	start, end time.Time,
	dec decision,
	err error,
) {
	qMD := queryMetadataFromSQL(sql)

	_, span := dt.startSpan(ctx, dt.spanName("postgresql.batch.query", qMD),
		append(dt.queryAttributes(qMD, sql), pgxOperationBatchQuery),
		trace.WithTimestamp(start))

	dt.setSpanStatus(span, dec, err)
	span.End(trace.WithTimestamp(end))
}
