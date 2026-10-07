package dbtracer

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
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
	traceData := ctx.Value(dbTracerAcquireCtxKey).(*traceAcquireData)
	if traceData == nil {
		return
	}
	interval := time.Since(traceData.startTime)

	span := trace.SpanFromContext(ctx)
	defer span.End()

	var logAttrs []slog.Attr
	level, shouldLog := dt.shouldLog(ctx, interval, data.Err)

	if data.Err != nil {
		span.RecordError(data.Err)
		logAttrs = append(logAttrs, slog.String("error", data.Err.Error()))
		if level == slog.LevelError {
			span.SetStatus(codes.Error, data.Err.Error())
		} else {
			span.SetStatus(codes.Ok, "")
		}
	} else {
		if level == slog.LevelError {
			span.SetStatus(codes.Error, "")
		} else {
			span.SetStatus(codes.Ok, "")
		}
	}
	dt.connAcquireCounter.Add(ctx, 1, metric.WithAttributes(
		pgxPoolConnOperationAcquire,
	))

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
