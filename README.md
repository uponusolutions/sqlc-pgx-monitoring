# sqlc-pgx-monitoring

![GitHub license](https://img.shields.io/badge/license-MIT-blue.svg)
[![Latest Release](https://img.shields.io/github/v/release/uponusolutions/sqlc-pgx-monitoring)](https://github.com/uponusolutions/sqlc-pgx-monitoring/releases/latest)
[![codecov](https://codecov.io/github/uponusolutions/sqlc-pgx-monitoring/graph/badge.svg)](https://codecov.io/github/uponusolutions/sqlc-pgx-monitoring)

`sqlc-pgx-monitoring` is a Go package that offers powerful query time monitoring and logging capabilities for applications using the popular `pgx` and `sqlc` libraries in Golang. If you want to gain insights into the performance of your PostgreSQL database queries and ensure the reliability of your application, this package is a valuable addition to your toolset.

## Features

- **Complete OpenTelemetry Support**: Built-in integration with OpenTelemetry for comprehensive observability, including metrics, traces, and spans for all database operations. Traces every database interaction including:

  - Individual queries
  - Batch operations
  - Prepared statements
  - Connection lifecycle
  - COPY FROM operations
  - Pool connection acquire/release operations

- **OpenTelemetry Semantic Convention**: Aligned with Otel's semantic convetions ([defined here](https://opentelemetry.io/docs/specs/semconv/database/)).

- **Pool Status Monitoring**: Comprehensive monitoring of pgxpool connection pools with OpenTelemetry metrics including:

  - Active/idle connection counts
  - Maximum connections
  - Pending connection requests
  - Connection acquire/release counts and durations
  - Connection creation and destruction metrics
  - Wait times for pool resource acquisition

- **Pool Acquire Traces**: Detailed tracing of connection pool acquire operations with:

  - Individual acquire/release traces and spans
  - Connection acquisition timing and duration
  - Error tracking for failed acquisitions
  - Connection lifecycle visibility

- **Modern Structured Logging**: Native support for Go's `slog` package, providing structured, leveled logging that's easy to parse and analyze.

- **Query Time Monitoring**: Keep a close eye on the execution times of your SQL queries to identify and optimize slow or resource-intensive database operations. It uses name declared in sqlc queries in the label for distinguishing queries from each other.

- **Detailed Logging**: Record detailed logs of executed queries, including name, parameters, timings, and outcomes, which can be invaluable for debugging and performance analysis.

- **Compatible with `pgx` and `sqlc`**: Designed to seamlessly integrate with the `pgx` database driver and the `sqlc` code generation tool, making it a great fit for projects using these technologies.

## Installation

To get started with `sqlc-pgx-monitoring`, you can simply use `go get`:

```shell
go get github.com/uponusolutions/sqlc-pgx-monitoring@latest
```

This will install the latest released version. You can also specify a particular version if needed:

```shell
go get github.com/uponusolutions/sqlc-pgx-monitoring@v1.9.0
```

## Usage

To begin using `sqlc-pgx-monitoring` in your Go project, follow these basic steps:

1. Import the package:

   ```go
   import "github.com/uponusolutions/sqlc-pgx-monitoring/dbtracer"
   ```

2. Before creating connection or connection pool, assign dbTracer in your connection config:

   ### pgx.Conn

   ```go
   tracer, err := dbtracer.NewDBTracer("database_name")
   if err != nil {
       return err
   }
   connConfig.Tracer = tracer
   ```

   ### pgxpool.Pool

   ```go
   tracer, err := dbtracer.NewDBTracer("database_name")
   if err != nil {
       return err
   }
   poolConfig.ConnConfig.Tracer = tracer // pgxpool also picks up the acquire and release hooks
   ```

### Available Options

The `NewDBTracer` function accepts various options to customize its behavior:

#### Logging Options

- `WithLogger(logger *slog.Logger)`: Sets a custom structured logger for query logging
- `WithDecider(decider Decider)`: Decides per operation whether to log and at which level, based on
  context, duration and error. When it returns `false`, the operation is neither logged nor is the span
  error recorded / span status set. A level of `slog.LevelError` marks the span as failed: the error is
  recorded on the span and the status set to error. Any other level only logs the operation and leaves the
  span untouched, as the OpenTelemetry spec asks of instrumentation libraries, so an expected error can
  still be logged as a slow query without failing its span. Defaults to
  `DefaultDecider`, which logs everything and uses `slog.LevelError` for failed operations. A line is only
  logged if the logger is enabled for the returned level; log attributes are not built otherwise.
- `WithLogArgs(enabled bool)`: Enables/disables logging of query arguments (the `args` attribute). Defaults to `true`.
- `WithLogArgsLenLimit(limit int)`: Sets the length in bytes after which logged string and `[]byte` arguments are truncated. Defaults to 64.

#### Telemetry Options

- `WithMeterProvider(mp metric.MeterProvider)`: Sets the OpenTelemetry meter provider for metrics
- `WithTracerProvider(tp trace.TracerProvider)`: Sets the OpenTelemetry tracer provider
- `WithBucketBoundaries(boundaries ...float64)`: Sets the histogram bucket boundaries in seconds for
  `db.client.operation.duration` and `pgx.pool.trace.acquire.duration`. Defaults to 1ms up to 10s.
- `WithIncludeSQLText(enabled bool)`: Adds the SQL statement to query, prepare and batch query spans as the `db.query.text` attribute
- `WithIncludeSpanNameSuffix(enabled bool)`: Appends the sqlc operation name to span names, so they read
  `postgresql.query GetUser`, `postgresql.batch GetUser`, and `postgresql.batch.query GetUser` instead of the
  generic `postgresql.query` / `postgresql.batch`. This makes queries and batches easy to tell apart when
  scrolling through spans in tools like Grafana or Jaeger.

Options given a `nil` logger, decider or provider are ignored and keep their defaults.

#### Example Usage

```go
logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
mp := metric.NewMeterProvider()
tp := trace.NewTracerProvider()

tracer, err := dbtracer.NewDBTracer(
    "database_name",
    dbtracer.WithLogger(logger),
    dbtracer.WithMeterProvider(mp),
    dbtracer.WithTracerProvider(tp),
    dbtracer.WithLogArgs(true),
    dbtracer.WithLogArgsLenLimit(1000),
    dbtracer.WithDecider(func(_ context.Context, _ time.Duration, err error) (slog.Level, bool) {
        if err != nil {
            return slog.LevelError, true // Only log when there's an error
        }
        return slog.LevelInfo, false
    }),
)
```

Metrics and logs do not depend on tracing: they are recorded even when the tracer provider does not record spans.

For a runnable setup refer to the [examples](examples) directory and [Verifying end to end](#verifying-end-to-end).

### Pool Status Monitoring

To enable comprehensive pool monitoring with OpenTelemetry metrics, you need to register the pool status monitor:

```go
import (
    "github.com/uponusolutions/sqlc-pgx-monitoring/poolstatus"
)

// After creating your pgxpool
pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
if err != nil {
    return nil, err
}

// Register pool status monitoring. The pool name is reported as the
// db.client.connection.pool.name attribute and must be unique within the application.
reg, err := poolstatus.Register(pool, "main")
if err != nil {
    log.Fatal("failed to register pool status monitoring:", err)
}
// Stop observing the pool once it is closed.
defer reg.Unregister()
```

You can also customize the monitoring with additional options:

```go
import (
    "go.opentelemetry.io/otel/attribute"
    "go.opentelemetry.io/otel/metric"
)

// Register with custom meter provider and attributes
reg, err := poolstatus.Register(pool, "main",
    poolstatus.WithMeterProvider(customMeterProvider),
    poolstatus.WithAttributes(
        attribute.String("service.name", "my-service"),
        attribute.String("db.instance", "production"),
    ),
)
```

This will automatically expose the following OpenTelemetry metrics:

- `db.client.connection.count` - Current connection usage, labeled with `db.client.connection.state` (`used`/`idle`)
- `db.client.connection.max` - Maximum number of connections
- `pgx.pool.connections.constructing` - Number of connections currently being constructed
- `pgx.pool.acquires` - Total successful connection acquisitions
- `pgx.pool.canceled_acquires` - Total canceled acquisitions
- `pgx.pool.waited_for_acquires` - Acquisitions that had to wait
- `pgx.pool.connections.created` - Total connections created
- `pgx.pool.connections.destroyed` - Total connections destroyed (with reason)
- `pgx.pool.acquire.time` - Cumulative time spent acquiring connections
- `pgx.pool.acquire.wait.time` - Cumulative time spent waiting for available connections

All pool status metrics carry the `db.client.connection.pool.name` attribute.

The tracer itself records `db.client.operation.duration` for every query, prepare, batch, copy_from and connect,
labeled with `pgx.operation.type`, `pgx.status` and the sqlc query name and command. Failed operations
additionally carry `error.type` (the SQLSTATE for PostgreSQL errors, the Go error type otherwise) and, for
PostgreSQL errors, `db.response.status_code`. For pool hooks the tracer records
`pgx.pool.trace.acquire.duration`, `pgx.pool.trace.acquire.count` (both labeled with `pgx.pool.operation` and
`pgx.status`) and `pgx.pool.trace.release.count`.

The pool status times are running totals, so they only give a mean. For acquire tail latency use
`pgx.pool.trace.acquire.duration`, a histogram with one sample per acquire:

```promql
histogram_quantile(0.99, sum by (le) (rate(pgx_pool_trace_acquire_duration_seconds_bucket[5m])))
```

## Verifying end to end

`examples/docker-compose.yml` runs Postgres, a [Grafana LGTM](https://github.com/grafana/docker-otel-lgtm) stack
(OpenTelemetry Collector, Prometheus, Tempo, Loki, Grafana) and a workload that exercises every signal:
sqlc `:one`/`:many`/`:exec` queries in a transaction, a unique violation, `:batchexec` and `:batchone` batches,
a batch that fails midway, `:copyfrom`, raw SQL, an explicit prepare, pool pressure, a canceled acquire and a
connection with a wrong password.

```shell
make verify        # docker compose up --build -d in examples/
make verify-down   # stop and remove the stack
```

Open http://localhost:3000/d/sqlc-pgx-monitoring. The dashboard shows query, operation and pool metrics,
Tempo tables of failed spans, batches, slow queries and pool spans, and the tracer logs in Loki, linked to their
traces. Set `GRAFANA_PORT`, `OTLP_GRPC_PORT` or `OTLP_HTTP_PORT` when the default ports are taken.

`make test-integration` runs the same scenarios against a throwaway Postgres with in-memory exporters;
Docker must be running.

### Tracing and Monitoring Visualization

### Tracing

![Tracing](./docs/tracing-1.png)
![Tracing](./docs/tracing-2.png)

### Monitoring

![Monitoring](./docs/monitoring.png)

## License

`sqlc-pgx-monitoring` is open-source software licensed under the [MIT License](LICENSE). Feel free to use, modify, and distribute it according to the terms of this license.

## Contributing

We welcome contributions from the community. If you have suggestions, bug reports, or want to contribute to the development of `sqlc-pgx-monitoring`, please refer to our [contribution guidelines](CONTRIBUTING.md).

Happy querying and monitoring with `sqlc-pgx-monitoring`!
