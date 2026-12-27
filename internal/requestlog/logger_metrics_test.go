package requestlog

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/enterpilot/gomodel/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type requestLogHistogramSnapshot struct {
	count uint64
	sum   float64
}

func requestLogHistogramValue(t *testing.T, histogram prometheus.Histogram) requestLogHistogramSnapshot {
	t.Helper()
	metric := &dto.Metric{}
	require.NoError(t, histogram.Write(metric))
	return requestLogHistogramSnapshot{
		count: metric.GetHistogram().GetSampleCount(),
		sum:   metric.GetHistogram().GetSampleSum(),
	}
}

func TestRequestLogMetricsRegistered(t *testing.T) {
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	names := make(map[string]bool, len(families))
	for _, family := range families {
		names[family.GetName()] = true
	}
	for _, name := range []string{
		"gomodel_request_log_queue_entries",
		"gomodel_request_log_queue_capacity_entries",
		"gomodel_request_log_pending_entries",
		"gomodel_request_log_batches_in_flight",
		"gomodel_request_log_entries_enqueued_total",
		"gomodel_request_log_entries_written_total",
		"gomodel_request_log_entries_dropped_total",
		"gomodel_request_log_write_duration_seconds",
		"gomodel_request_log_batch_size_entries",
		"gomodel_request_log_queue_wait_duration_seconds",
	} {
		assert.True(t, names[name], "%s is not registered", name)
	}
	for _, reason := range []string{requestLogDropBufferFull, requestLogDropWriteFailed, requestLogDropLoggerClosed} {
		assert.GreaterOrEqual(t, testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(reason)), 0.0)
	}
}

func TestRequestLogDropCountsAndCoverage(t *testing.T) {
	queueBefore := testutil.ToFloat64(requestLogQueueEntries)
	pendingBefore := testutil.ToFloat64(requestLogPendingEntries)
	enqueuedBefore := testutil.ToFloat64(requestLogEntriesEnqueued)
	writtenBefore := testutil.ToFloat64(requestLogEntriesWritten)
	bufferFullBefore := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull))
	closedBefore := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropLoggerClosed))

	logger := &Logger{
		store:         &mockStore{},
		buffer:        make(chan *LogEntry, 1),
		jobs:          make(chan []*LogEntry),
		done:          make(chan struct{}),
		flushInterval: time.Hour,
	}
	logger.Write(&LogEntry{ID: "stored"})
	logger.Write(&LogEntry{ID: "buffer-full"})
	logger.closed.Store(true)
	logger.Write(&LogEntry{ID: "closed"})

	assert.InDelta(t, queueBefore+1, testutil.ToFloat64(requestLogQueueEntries), 0)
	assert.InDelta(t, pendingBefore+1, testutil.ToFloat64(requestLogPendingEntries), 0)
	assert.InDelta(t, enqueuedBefore+1, testutil.ToFloat64(requestLogEntriesEnqueued), 0)
	assert.InDelta(t, bufferFullBefore+1, testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull)), 0)
	assert.InDelta(t, closedBefore+1, testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropLoggerClosed)), 0)

	close(logger.done)
	logger.workerWG.Add(1)
	go logger.writeLoop()
	logger.wg.Add(1)
	logger.flushLoop()

	writtenDelta := testutil.ToFloat64(requestLogEntriesWritten) - writtenBefore
	bufferFullDelta := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull)) - bufferFullBefore
	closedDelta := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropLoggerClosed)) - closedBefore
	assert.InDelta(t, 1, writtenDelta, 0)
	assert.InDelta(t, 1.0/3.0, writtenDelta/(writtenDelta+bufferFullDelta+closedDelta), 0.000001)
	assert.InDelta(t, queueBefore, testutil.ToFloat64(requestLogQueueEntries), 0)
	assert.InDelta(t, pendingBefore, testutil.ToFloat64(requestLogPendingEntries), 0)
}

func TestRequestLogWriteResultMetrics(t *testing.T) {
	tests := []struct {
		name        string
		store       LogStore
		wantWritten float64
		wantDropped float64
	}{
		{name: "success", store: &mockStore{}, wantWritten: 2},
		{
			name: "partial success",
			store: failingStore{err: &FailedEntriesError{
				FailedIDs: []string{"bad"},
				errs:      []error{errors.New("write failed")},
			}},
			wantWritten: 1,
			wantDropped: 1,
		},
		{name: "unknown result", store: failingStore{err: errors.New("write failed")}, wantDropped: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writtenBefore := testutil.ToFloat64(requestLogEntriesWritten)
			droppedBefore := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropWriteFailed))
			pendingBefore := testutil.ToFloat64(requestLogPendingEntries)
			queueWaitBefore := requestLogHistogramValue(t, requestLogQueueWaitDuration)
			writeDurationBefore := requestLogHistogramValue(t, requestLogWriteDuration)
			batchSizeBefore := requestLogHistogramValue(t, requestLogBatchSize)

			entries := []*LogEntry{
				{ID: "good", enqueuedAt: time.Now()},
				{ID: "bad", enqueuedAt: time.Now()},
			}
			requestLogPendingEntries.Add(float64(len(entries)))
			logger := &Logger{store: tt.store}
			logger.flushBatch(entries)

			assert.InDelta(t, tt.wantWritten, testutil.ToFloat64(requestLogEntriesWritten)-writtenBefore, 0)
			assert.InDelta(t, tt.wantDropped, testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropWriteFailed))-droppedBefore, 0)
			assert.InDelta(t, pendingBefore, testutil.ToFloat64(requestLogPendingEntries), 0)
			queueWaitAfter := requestLogHistogramValue(t, requestLogQueueWaitDuration)
			assert.Equal(t, queueWaitBefore.count+2, queueWaitAfter.count)
			writeDurationAfter := requestLogHistogramValue(t, requestLogWriteDuration)
			assert.Equal(t, writeDurationBefore.count+1, writeDurationAfter.count)
			batchSizeAfter := requestLogHistogramValue(t, requestLogBatchSize)
			assert.Equal(t, batchSizeBefore.count+1, batchSizeAfter.count)
			assert.InDelta(t, 2, batchSizeAfter.sum-batchSizeBefore.sum, 0)
		})
	}
}

func TestRequestLogDirectFlushWithoutEnqueueHasNoQueueMetrics(t *testing.T) {
	pendingBefore := testutil.ToFloat64(requestLogPendingEntries)
	queueWaitBefore := requestLogHistogramValue(t, requestLogQueueWaitDuration)
	logger := &Logger{store: &mockStore{}}

	logger.flushBatch([]*LogEntry{{ID: "direct"}})

	assert.InDelta(t, pendingBefore, testutil.ToFloat64(requestLogPendingEntries), 0)
	queueWaitAfter := requestLogHistogramValue(t, requestLogQueueWaitDuration)
	assert.Equal(t, queueWaitBefore.count, queueWaitAfter.count)
}

type requestLogBlockingStore struct {
	started chan struct{}
	release chan struct{}
}

func (s *requestLogBlockingStore) WriteBatch(context.Context, []*LogEntry) error {
	s.started <- struct{}{}
	<-s.release
	return nil
}

func (s *requestLogBlockingStore) Flush(context.Context) error { return nil }
func (s *requestLogBlockingStore) Close() error                { return nil }

func TestNewSetsQueueCapacityMetric(t *testing.T) {
	tests := []struct {
		name       string
		bufferSize int
		want       float64
	}{
		{name: "configured", bufferSize: 42, want: 42},
		{name: "default", bufferSize: 0, want: DefaultBufferSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := testutil.ToFloat64(requestLogQueueCapacityEntries)
			t.Cleanup(func() { requestLogQueueCapacityEntries.Set(previous) })

			result, err := New(context.Background(), &config.Config{
				Logging: config.LogConfig{BufferSize: tt.bufferSize},
			}, nil)
			require.NoError(t, err)
			require.NoError(t, result.Close())

			assert.InDelta(t, tt.want, testutil.ToFloat64(requestLogQueueCapacityEntries), 0)
		})
	}
}

func TestRequestLogPendingIncludesInFlightWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queueBefore := testutil.ToFloat64(requestLogQueueEntries)
		pendingBefore := testutil.ToFloat64(requestLogPendingEntries)
		enqueuedBefore := testutil.ToFloat64(requestLogEntriesEnqueued)
		capacityBefore := testutil.ToFloat64(requestLogQueueCapacityEntries)
		store := &requestLogBlockingStore{started: make(chan struct{}, 1), release: make(chan struct{}, 1)}
		logger := NewLogger(store, Config{BufferSize: 7, FlushInterval: time.Second})
		defer func() { require.NoError(t, logger.Close()) }()

		assert.Equal(t, 7, cap(logger.buffer))
		assert.InDelta(t, capacityBefore, testutil.ToFloat64(requestLogQueueCapacityEntries), 0)
		logger.Write(&LogEntry{ID: "one"})
		time.Sleep(time.Second)
		<-store.started

		assert.InDelta(t, enqueuedBefore+1, testutil.ToFloat64(requestLogEntriesEnqueued), 0)
		assert.InDelta(t, queueBefore, testutil.ToFloat64(requestLogQueueEntries), 0)
		assert.InDelta(t, pendingBefore+1, testutil.ToFloat64(requestLogPendingEntries), 0)

		store.release <- struct{}{}
		synctest.Wait()
		assert.InDelta(t, pendingBefore, testutil.ToFloat64(requestLogPendingEntries), 0)
	})
}

type requestLogSleepingStore struct {
	delay time.Duration
	sleep func(time.Duration)
}

func (s *requestLogSleepingStore) WriteBatch(context.Context, []*LogEntry) error {
	s.sleep(s.delay)
	return nil
}

func (s *requestLogSleepingStore) Flush(context.Context) error { return nil }
func (s *requestLogSleepingStore) Close() error                { return nil }

func TestRequestLogQueueWaitAndWriteDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queueWaitBefore := requestLogHistogramValue(t, requestLogQueueWaitDuration)
		writeDurationBefore := requestLogHistogramValue(t, requestLogWriteDuration)
		logger := NewLogger(&requestLogSleepingStore{delay: 3 * time.Second, sleep: time.Sleep}, Config{
			BufferSize:    10,
			FlushInterval: 5 * time.Second,
		})
		defer func() { require.NoError(t, logger.Close()) }()

		logger.Write(&LogEntry{ID: "one"})
		time.Sleep(8 * time.Second)
		synctest.Wait()

		queueWaitAfter := requestLogHistogramValue(t, requestLogQueueWaitDuration)
		assert.Equal(t, queueWaitBefore.count+1, queueWaitAfter.count)
		assert.InDelta(t, 5, queueWaitAfter.sum-queueWaitBefore.sum, 0.000001)
		writeDurationAfter := requestLogHistogramValue(t, requestLogWriteDuration)
		assert.Equal(t, writeDurationBefore.count+1, writeDurationAfter.count)
		assert.InDelta(t, 3, writeDurationAfter.sum-writeDurationBefore.sum, 0.000001)
	})
}
