package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

var (
	pgxPoolConnOperationAcquire = PGXPoolConnOperationKey.String("acquire")
)

type traceAcquireData struct {
	startTime time.Time
}

// TraceAcquireStart implements Tracer.
func (dt *dbTracer) TraceAcquireStart(ctx context.Context, pool *pgxpool.Pool, data pgxpool.TraceAcquireStartData) context.Context {
	ctx, _ = dt.getTracer().Start(ctx, "pgxpool.acquire", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			dt.infoAttrs...,
		), trace.WithAttributes(pgxPoolConnOperationAcquire))

	return context.WithValue(ctx, dbTracerAcquireCtxKey, &traceAcquireData{
		startTime: time.Now(),
	})
}

// TraceAcquireEnd implements Tracer.
func (dt *dbTracer) TraceAcquireEnd(ctx context.Context, pool *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	traceData, ok := ctx.Value(dbTracerAcquireCtxKey).(*traceAcquireData)
	if !ok || traceData == nil {
		return
	}
	interval := time.Since(traceData.startTime)

	span := trace.SpanFromContext(ctx)
	defer span.End()

	var logAttrs []slog.Attr
	level, shouldLog := dt.shouldLog(ctx, interval, data.Err)

	dt.setSpanStatus(span, level, shouldLog, data.Err)

	if data.Err != nil {
		logAttrs = append(logAttrs, slog.String("error", data.Err.Error()))
	}
	dt.connAcquireCounter.Add(ctx, 1,
		metric.WithAttributes(dt.infoAttrs...),
		metric.WithAttributes(pgxPoolConnOperationAcquire),
	)

	dt.acquireConnectionHist.Record(ctx, interval.Seconds(),
		metric.WithAttributes(dt.infoAttrs...))

	if shouldLog {
		logAttrs = append(logAttrs, slog.Uint64("pid", uint64(extractConnectionID(data.Conn))))

		dt.logger.LogAttrs(ctx, level,
			"acquire connection",
			logAttrs...,
		)
	}
}
