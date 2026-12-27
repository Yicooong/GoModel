package requestlog

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	requestLogDropBufferFull   = "buffer_full"
	requestLogDropWriteFailed  = "write_failed"
	requestLogDropLoggerClosed = "logger_closed"
)

var (
	requestLogQueueEntries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gomodel_request_log_queue_entries",
		Help: "Number of request log entries currently waiting in the logger channel",
	})
	requestLogQueueCapacityEntries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gomodel_request_log_queue_capacity_entries",
		Help: "Configured capacity of the request log logger channel in entries",
	})
	requestLogPendingEntries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gomodel_request_log_pending_entries",
		Help: "Number of queued request log entries not yet processed by a storage batch write",
	})
	requestLogBatchesInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gomodel_request_log_batches_in_flight",
		Help: "Number of request log storage batch writes currently in flight",
	})
	requestLogEntriesEnqueued = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gomodel_request_log_entries_enqueued_total",
		Help: "Total number of request log entries successfully added to the logger channel",
	})
	requestLogEntriesWritten = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gomodel_request_log_entries_written_total",
		Help: "Total number of request log entries successfully written to storage",
	})
	requestLogEntriesDropped = func() *prometheus.CounterVec {
		counter := promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "gomodel_request_log_entries_dropped_total",
			Help: "Total number of request log entries not written to storage, by reason",
		}, []string{"reason"})
		for _, reason := range []string{requestLogDropBufferFull, requestLogDropWriteFailed, requestLogDropLoggerClosed} {
			counter.WithLabelValues(reason)
		}
		return counter
	}()
	requestLogWriteDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "gomodel_request_log_write_duration_seconds",
		Help:    "Duration of request log storage batch writes in seconds",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	})
	requestLogBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "gomodel_request_log_batch_size_entries",
		Help:    "Number of request log entries in each storage batch write",
		Buckets: []float64{1, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
	})
	requestLogQueueWaitDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "gomodel_request_log_queue_wait_duration_seconds",
		Help:    "Time request log entries spend from successful enqueue until a storage batch write starts",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	})
)
