package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

type traceCopyFromData struct {
	span        trace.Span
	columnNames []string
	startTime   time.Time
	tableName   pgx.Identifier
}

var pgxOperationCopyFrom = PGXOperationTypeKey.String("copy_from")

func (dt *dbTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	ctx, span := dt.startSpan(ctx, "postgresql.copy_from", []attribute.KeyValue{
		pgxOperationCopyFrom,
		semconv.DBCollectionName(data.TableName.Sanitize()),
	})

	return context.WithValue(ctx, dbTracerCopyFromCtxKey, &traceCopyFromData{
		span:        span,
		startTime:   time.Now(),
		tableName:   data.TableName,
		columnNames: data.ColumnNames,
	})
}

func (dt *dbTracer) TraceCopyFromEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	traceData, ok := ctx.Value(dbTracerCopyFromCtxKey).(*traceCopyFromData)
	if !ok || traceData == nil {
		return
	}

	interval := time.Since(traceData.startTime)
	dt.recordDBOperationHistogramMetric(ctx, "copy_from", nil, interval, data.Err)

	dec := dt.decide(ctx, interval, data.Err)
	dt.setSpanStatus(traceData.span, dec, data.Err)
	traceData.span.End()

	if !dec.log {
		return
	}

	var logAttrs []slog.Attr
	if data.Err == nil {
		logAttrs = append(logAttrs, slog.Int64("rowCount", data.CommandTag.RowsAffected()))
	}
	logAttrs = append(logAttrs,
		slog.Any("tableName", traceData.tableName),
		slog.Any("columnNames", traceData.columnNames),
		slog.Duration("time", interval),
		slog.Uint64("pid", uint64(extractConnectionID(conn))),
	)

	dt.log(ctx, dec, "copy_from", data.Err, logAttrs...)
}
