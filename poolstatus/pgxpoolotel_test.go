package poolstatus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
)

type mockStat struct {
	acquireCountVal            int64
	acquireDurationVal         time.Duration
	acquiredConnsVal           int32
	canceledAcquireCountVal    int64
	constructingConnsVal       int32
	emptyAcquireCountVal       int64
	emptyAcquireWaitTimeVal    time.Duration
	idleConnsVal               int32
	maxConnsVal                int32
	maxIdleDestroyCountVal     int64
	maxLifetimeDestroyCountVal int64
	newConnsCountVal           int64
	totalConnsVal              int32
}

// Implement the Stat interface
func (m *mockStat) AcquireCount() int64                 { return m.acquireCountVal }
func (m *mockStat) AcquireDuration() time.Duration      { return m.acquireDurationVal }
func (m *mockStat) AcquiredConns() int32                { return m.acquiredConnsVal }
func (m *mockStat) CanceledAcquireCount() int64         { return m.canceledAcquireCountVal }
func (m *mockStat) ConstructingConns() int32            { return m.constructingConnsVal }
func (m *mockStat) EmptyAcquireCount() int64            { return m.emptyAcquireCountVal }
func (m *mockStat) EmptyAcquireWaitTime() time.Duration { return m.emptyAcquireWaitTimeVal }
func (m *mockStat) IdleConns() int32                    { return m.idleConnsVal }
func (m *mockStat) MaxConns() int32                     { return m.maxConnsVal }
func (m *mockStat) MaxIdleDestroyCount() int64          { return m.maxIdleDestroyCountVal }
func (m *mockStat) MaxLifetimeDestroyCount() int64      { return m.maxLifetimeDestroyCountVal }
func (m *mockStat) NewConnsCount() int64                { return m.newConnsCountVal }
func (m *mockStat) TotalConns() int32                   { return m.totalConnsVal }

// mockStater implements the Stater interface for testing.
type mockStater struct {
	stats Stat
}

// Stat returns the mock stats, satisfying the Stater interface.
func (m *mockStater) Stat() Stat {
	return m.stats
}

// PoolStatusTestSuite groups all tests for the poolstatus package.
type PoolStatusTestSuite struct {
	suite.Suite
	reader   *metric.ManualReader
	provider *metric.MeterProvider
	stater   stater
	stats    *mockStat
	ctx      context.Context
}

func (s *PoolStatusTestSuite) SetupTest() {
	s.ctx = context.Background()
	s.reader = metric.NewManualReader()
	s.provider = metric.NewMeterProvider(metric.WithReader(s.reader))

	s.stats = &mockStat{
		acquiredConnsVal:           5,
		idleConnsVal:               2,
		maxConnsVal:                10,
		constructingConnsVal:       1,
		acquireCountVal:            100,
		canceledAcquireCountVal:    5,
		emptyAcquireCountVal:       20,
		newConnsCountVal:           8,
		maxLifetimeDestroyCountVal: 3,
		maxIdleDestroyCountVal:     4,
		acquireDurationVal:         1 * time.Second,
		emptyAcquireWaitTimeVal:    500 * time.Millisecond,
	}

	s.stater = &mockStater{stats: s.stats}
}

const testPoolName = "test-pool"

func TestPoolStatusSuite(t *testing.T) {
	suite.Run(t, new(PoolStatusTestSuite))
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_DefaultOptions() {
	_, err := register(s.stater, testPoolName, WithMeterProvider(s.provider))
	s.Require().NoError(err, "Register should not return an error")

	rm := s.collectMetrics()
	s.assertAllMetrics(rm.ScopeMetrics[0], s.stats, nil)
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_WithAttributes() {
	commonAttrs := []attribute.KeyValue{
		attribute.String("db.instance", "test-db"),
		attribute.String("service.name", "my-app"),
	}

	_, err := register(s.stater, testPoolName,
		WithMeterProvider(s.provider),
		WithAttributes(commonAttrs...),
	)
	s.Require().NoError(err, "Register should not return an error")

	rm := s.collectMetrics()
	s.assertAllMetrics(rm.ScopeMetrics[0], s.stats, commonAttrs)
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_WithAttributesAccumulate() {
	_, err := register(s.stater, testPoolName,
		WithMeterProvider(s.provider),
		WithAttributes(attribute.String("db.instance", "test-db")),
		WithAttributes(attribute.String("service.name", "my-app")),
	)
	s.Require().NoError(err, "Register should not return an error")

	rm := s.collectMetrics()
	s.assertAllMetrics(rm.ScopeMetrics[0], s.stats, []attribute.KeyValue{
		attribute.String("db.instance", "test-db"),
		attribute.String("service.name", "my-app"),
	})
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_ErrorOnRegistration() {
	mockProvider := &erroringMeterProvider{err: errors.New("registration failed")}

	_, err := register(s.stater, testPoolName, WithMeterProvider(mockProvider))

	s.Require().Error(err)
	s.Assert().ErrorContains(err, "failed to create usage metric")
	s.Assert().ErrorContains(err, "registration failed")
}

func (s *PoolStatusTestSuite) collectMetrics() metricdata.ResourceMetrics {
	s.T().Helper()
	var rm metricdata.ResourceMetrics
	err := s.reader.Collect(s.ctx, &rm)
	s.Require().NoError(err, "Collect should not return an error")
	s.Require().Len(rm.ScopeMetrics, 1, "should have one scope metric")
	return rm
}

func (s *PoolStatusTestSuite) assertAllMetrics(scopeMetrics metricdata.ScopeMetrics, stats Stat, commonAttrs []attribute.KeyValue) {
	s.T().Helper()
	assert.Equal(s.T(), "github.com/uponusolutions/sqlc-pgx-monitoring", scopeMetrics.Scope.Name)
	require.NotEmpty(s.T(), scopeMetrics.Metrics, "should have registered metrics")

	metrics := scopeMetrics.Metrics

	s.assertCountMetric(metrics, stats, commonAttrs)
	s.assertMaxConnsMetric(metrics, stats, commonAttrs)
	s.assertConstructingMetric(metrics, stats, commonAttrs)
	s.assertAcquireCountMetric(metrics, stats, commonAttrs)
	s.assertCanceledAcquireCountMetric(metrics, stats, commonAttrs)
	s.assertWaitedForAcquireCountMetric(metrics, stats, commonAttrs)
	s.assertConnsCreatedMetric(metrics, stats, commonAttrs)
	s.assertConnsDestroyedMetric(metrics, stats, commonAttrs)
	s.assertAcquireDurationMetric(metrics, stats, commonAttrs)
	s.assertWaitedForAcquireDurationMetric(metrics, stats, commonAttrs)
}

func (s *PoolStatusTestSuite) findMetric(name string, metrics []metricdata.Metrics) metricdata.Metrics {
	s.T().Helper()
	for _, m := range metrics {
		if m.Name == name {
			return m
		}
	}
	s.Require().Fail("metric not found", "metric with name '%s' was not found", name)
	return metricdata.Metrics{} // Unreachable
}

func (s *PoolStatusTestSuite) assertCommonAttributes(pointAttrs attribute.Set, commonAttrs []attribute.KeyValue) {
	s.T().Helper()
	poolName, ok := pointAttrs.Value("db.client.connection.pool.name")
	s.Require().True(ok, "pool name attribute not found")
	s.Assert().Equal(testPoolName, poolName.AsString())

	for _, attr := range commonAttrs {
		val, ok := pointAttrs.Value(attr.Key)
		s.Require().True(ok, "common attribute '%s' not found", attr.Key)
		s.Assert().Equal(attr.Value, val, "common attribute value for '%s' does not match", attr.Key)
	}
}

func (s *PoolStatusTestSuite) assertCountMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric(dbconv.ClientConnectionCount{}.Name(), metrics)
	s.Assert().Equal(dbconv.ClientConnectionCount{}.Description(), m.Description)
	s.Assert().Equal(dbconv.ClientConnectionCount{}.Unit(), m.Unit)

	sum, ok := m.Data.(metricdata.Sum[int64])
	s.Require().True(ok, "metric '%s' should be a Sum[int64]", m.Name)
	s.Require().Len(sum.DataPoints, 2, "usage metric should have 2 data points (used, idle)")

	var idlePoint, usedPoint metricdata.DataPoint[int64]
	for _, p := range sum.DataPoints {
		if state, ok := p.Attributes.Value("db.client.connection.state"); ok {
			if state.AsString() == "idle" {
				idlePoint = p
			} else if state.AsString() == "used" {
				usedPoint = p
			}
		}
	}
	s.Require().NotNil(idlePoint.Attributes, "idle data point not found")
	s.Assert().Equal(int64(stats.IdleConns()), idlePoint.Value)
	s.assertCommonAttributes(idlePoint.Attributes, attrs)

	s.Require().NotNil(usedPoint.Attributes, "used data point not found")
	s.Assert().Equal(int64(stats.AcquiredConns()), usedPoint.Value)
	s.assertCommonAttributes(usedPoint.Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertMaxConnsMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric(dbconv.ClientConnectionMax{}.Name(), metrics)
	s.Assert().Equal(dbconv.ClientConnectionMax{}.Description(), m.Description)
	gauge := s.getIntSumDataPoints(m)
	s.Assert().Equal(int64(stats.MaxConns()), gauge[0].Value)
	s.assertCommonAttributes(gauge[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertConstructingMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.connections.constructing", metrics)
	s.Assert().Equal("Number of connections that are currently being constructed.", m.Description)
	s.Assert().Equal("{connection}", m.Unit)
	gauge := s.getIntSumDataPoints(m)
	s.Assert().Equal(int64(stats.ConstructingConns()), gauge[0].Value)
	s.assertCommonAttributes(gauge[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertAcquireCountMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.acquires", metrics)
	s.Assert().Equal("Cumulative count of successful acquires from the pool.", m.Description)
	sum := s.getIntSumDataPoints(m)
	s.Assert().Equal(stats.AcquireCount(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertCanceledAcquireCountMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.canceled_acquires", metrics)
	s.Assert().Equal("Cumulative count of acquires from the pool that were canceled by a context.", m.Description)
	sum := s.getIntSumDataPoints(m)
	s.Assert().Equal(stats.CanceledAcquireCount(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertWaitedForAcquireCountMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.waited_for_acquires", metrics)
	s.Assert().Equal("Cumulative count of acquires that waited for a resource to be released or constructed because the pool was empty.", m.Description)
	sum := s.getIntSumDataPoints(m)
	s.Assert().Equal(stats.EmptyAcquireCount(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertConnsCreatedMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.connections.created", metrics)
	s.Assert().Equal("Cumulative count of new connections opened.", m.Description)
	sum := s.getIntSumDataPoints(m)
	s.Assert().Equal(stats.NewConnsCount(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertAcquireDurationMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.acquire.time", metrics)
	s.Assert().Equal("Total duration of all successful acquires from the pool.", m.Description)
	sum := s.getFloatSumDataPoints(m)
	s.Assert().Equal(stats.AcquireDuration().Seconds(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertWaitedForAcquireDurationMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.acquire.wait.time", metrics)
	s.Assert().Equal("The cumulative time successful acquires from the pool waited for a resource to be released or constructed because the pool was empty.", m.Description)
	sum := s.getFloatSumDataPoints(m)
	s.Assert().Equal(stats.EmptyAcquireWaitTime().Seconds(), sum[0].Value)
	s.assertCommonAttributes(sum[0].Attributes, attrs)
}

func (s *PoolStatusTestSuite) assertConnsDestroyedMetric(metrics []metricdata.Metrics, stats Stat, attrs []attribute.KeyValue) {
	s.T().Helper()
	m := s.findMetric("pgx.pool.connections.destroyed", metrics)
	s.Assert().Equal("Cumulative count of connections destroyed, with a reason attribute.", m.Description)
	s.Assert().Equal("{connection}", m.Unit)

	sum, ok := m.Data.(metricdata.Sum[int64])
	s.Require().True(ok, "metric '%s' should be a Sum[int64]", m.Name)
	s.Require().Len(sum.DataPoints, 2, "destroyed metric should have 2 data points (lifetime, idletime)")

	var lifetimePoint, idlePoint metricdata.DataPoint[int64]
	for _, p := range sum.DataPoints {
		if reason, ok := p.Attributes.Value("reason"); ok {
			if reason.AsString() == "lifetime" {
				lifetimePoint = p
			} else if reason.AsString() == "idletime" {
				idlePoint = p
			}
		}
	}
	s.Require().NotNil(lifetimePoint.Attributes, "lifetime point not found")
	s.Assert().Equal(stats.MaxLifetimeDestroyCount(), lifetimePoint.Value)
	s.assertCommonAttributes(lifetimePoint.Attributes, attrs)

	s.Require().NotNil(idlePoint.Attributes, "idletime point not found")
	s.Assert().Equal(stats.MaxIdleDestroyCount(), idlePoint.Value)
	s.assertCommonAttributes(idlePoint.Attributes, attrs)
}

func (s *PoolStatusTestSuite) getIntSumDataPoints(m metricdata.Metrics) []metricdata.DataPoint[int64] {
	s.T().Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	s.Require().True(ok, "metric '%s' should be a Sum[int64]", m.Name)
	s.Require().Len(sum.DataPoints, 1)
	return sum.DataPoints
}

func (s *PoolStatusTestSuite) getFloatSumDataPoints(m metricdata.Metrics) []metricdata.DataPoint[float64] {
	s.T().Helper()
	sum, ok := m.Data.(metricdata.Sum[float64])
	s.Require().True(ok, "metric '%s' should be a Sum[float64]", m.Name)
	s.Require().Len(sum.DataPoints, 1)
	return sum.DataPoints
}

type erroringMeterProvider struct {
	otelmetric.MeterProvider
	err error
}

func (p *erroringMeterProvider) Meter(name string, opts ...otelmetric.MeterOption) otelmetric.Meter {
	return &erroringMeter{err: p.err}
}

type erroringMeter struct {
	otelmetric.Meter
	err error
}

func (m *erroringMeter) Int64ObservableGauge(name string, options ...otelmetric.Int64ObservableGaugeOption) (otelmetric.Int64ObservableGauge, error) {
	return nil, m.err
}

func (m *erroringMeter) Int64ObservableUpDownCounter(
	name string,
	options ...otelmetric.Int64ObservableUpDownCounterOption,
) (otelmetric.Int64ObservableUpDownCounter, error) {
	return nil, m.err
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_EmptyPoolName() {
	reg, err := register(s.stater, "", WithMeterProvider(s.provider))
	s.Require().ErrorIs(err, ErrPoolNameEmpty)
	s.Nil(reg)
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_NilMeterProviderIsIgnored() {
	reg, err := register(s.stater, testPoolName, WithMeterProvider(nil))
	s.Require().NoError(err)
	s.Require().NoError(reg.Unregister())
}

func (s *PoolStatusTestSuite) TestRegisterMetrics_Unregister() {
	reg, err := register(s.stater, testPoolName, WithMeterProvider(s.provider))
	s.Require().NoError(err)

	rm := s.collectMetrics()
	s.Require().NotEmpty(rm.ScopeMetrics[0].Metrics)

	s.Require().NoError(reg.Unregister())

	var after metricdata.ResourceMetrics
	s.Require().NoError(s.reader.Collect(s.ctx, &after))
	for _, sm := range after.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				s.Empty(d.DataPoints, m.Name)
			case metricdata.Sum[float64]:
				s.Empty(d.DataPoints, m.Name)
			}
		}
	}
}
