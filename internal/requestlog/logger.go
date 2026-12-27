package requestlog

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/enterpilot/gomodel/internal/storage"
)

// Logger provides async buffered logging with batch writes.
// It collects log entries in a channel and flushes them to storage
// either when the batch reaches its threshold or at regular intervals.
type Logger struct {
	store         LogStore
	config        Config
	buffer        chan *LogEntry
	jobs          chan []*LogEntry
	done          chan struct{}
	wg            sync.WaitGroup
	workerWG      sync.WaitGroup // tracks write workers; flushLoop waits on them
	writes        sync.WaitGroup // tracks in-flight Write calls
	flushInterval time.Duration
	workers       int
	closed        atomic.Bool
	liveMu        sync.RWMutex
	livePublisher LiveEventPublisher
	// writerID is stamped on every entry the logger flushes; see
	// LogEntry.Stamp.
	writerID string
	// dropWarn state rate-limits the buffer-full warning.
	lastDropWarnNano atomic.Int64
	dropsSinceWarn   atomic.Int64
}

// dropWarnInterval is the minimum time between buffer-full warnings.
const dropWarnInterval = 5 * time.Second

// NewLogger creates a new async buffered Logger.
// The logger starts a background goroutine for buffering entries and the
// configured number of workers that write batches concurrently.
func NewLogger(store LogStore, cfg Config) *Logger {
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = DefaultBufferSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 5 * time.Second
	}
	if cfg.BatchFlushThreshold <= 0 {
		cfg.BatchFlushThreshold = DefaultBatchFlushThreshold
	}
	if cfg.BatchWriteTimeout <= 0 {
		cfg.BatchWriteTimeout = DefaultBatchWriteTimeout
	}
	if cfg.WriteWorkers <= 0 {
		cfg.WriteWorkers = 1
	}
	if cfg.WriteWorkers > MaxWriteWorkers {
		cfg.WriteWorkers = MaxWriteWorkers
	}

	l := &Logger{
		store:         store,
		config:        cfg,
		buffer:        make(chan *LogEntry, cfg.BufferSize),
		jobs:          make(chan []*LogEntry, cfg.WriteWorkers),
		done:          make(chan struct{}),
		flushInterval: cfg.FlushInterval,
		workers:       cfg.WriteWorkers,
		writerID:      storage.WriterID(),
	}

	l.workerWG.Add(cfg.WriteWorkers)
	for range cfg.WriteWorkers {
		go l.writeLoop()
	}
	l.wg.Add(1)
	go l.flushLoop()

	return l
}

// Write queues a log entry for async writing.
// This method is non-blocking. If the buffer is full or the logger is closed,
// the entry is dropped and a warning is logged.
func (l *Logger) Write(entry *LogEntry) {
	if entry == nil {
		return
	}

	// Check if logger is shut down to avoid sending on closed channel
	if l.closed.Load() {
		requestLogEntriesDropped.WithLabelValues(requestLogDropLoggerClosed).Inc()
		return
	}

	// Track this write to prevent Close from closing buffer while we're sending
	l.writes.Add(1)
	defer l.writes.Done()

	// Double-check after registering - Close() may have set closed between first check and Add(1)
	if l.closed.Load() {
		requestLogEntriesDropped.WithLabelValues(requestLogDropLoggerClosed).Inc()
		return
	}

	l.PublishLiveEvent(LiveEventRequestLogCompleted, entry)
	entry.enqueuedAt = time.Now()
	requestLogQueueEntries.Inc()
	requestLogPendingEntries.Inc()
	select {
	case l.buffer <- entry:
		requestLogEntriesEnqueued.Inc()
	default:
		requestLogQueueEntries.Dec()
		requestLogPendingEntries.Dec()
		requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull).Inc()
		l.PublishLiveEvent(LiveEventRequestLogRemoved, entry)
		// Buffer full - drop entry and log a rate-limited warning
		l.warnBufferFull(entry)
	}
}

// warnBufferFull logs at most one warning per dropWarnInterval, with the
// number of entries dropped since the previous warning.
func (l *Logger) warnBufferFull(entry *LogEntry) {
	l.dropsSinceWarn.Add(1)
	now := time.Now().UnixNano()
	last := l.lastDropWarnNano.Load()
	if last != 0 && now-last < int64(dropWarnInterval) {
		return
	}
	if !l.lastDropWarnNano.CompareAndSwap(last, now) {
		return
	}
	dropped := l.dropsSinceWarn.Swap(0)
	requestID := entry.RequestID
	if requestID == "" {
		requestID = "unknown"
	}
	slog.Warn("request log buffer full, dropping entries",
		"dropped", dropped,
		"request_id", requestID,
		"requested_model", entry.RequestedModel,
	)
}

// SetLivePublisher attaches the optional realtime dashboard publisher.
func (l *Logger) SetLivePublisher(p LiveEventPublisher) {
	if l == nil {
		return
	}
	l.liveMu.Lock()
	defer l.liveMu.Unlock()
	l.livePublisher = p
}

// PublishLiveEvent publishes a compact lifecycle preview when live logs are enabled.
func (l *Logger) PublishLiveEvent(eventType string, entry *LogEntry) {
	if l == nil || entry == nil {
		return
	}
	l.liveMu.RLock()
	publisher := l.livePublisher
	l.liveMu.RUnlock()
	if publisher == nil {
		return
	}
	publisher.PublishRequestLogEvent(eventType, entry)
}

// HasLiveSubscribers reports whether the attached live publisher currently has
// connected dashboard subscribers. Used to skip building live body previews
// that nobody would receive; a publisher that cannot tell counts as subscribed.
func (l *Logger) HasLiveSubscribers() bool {
	if l == nil {
		return false
	}
	l.liveMu.RLock()
	publisher := l.livePublisher
	l.liveMu.RUnlock()
	if publisher == nil {
		return false
	}
	if reporter, ok := publisher.(LiveSubscriberReporter); ok {
		return reporter.HasLiveSubscribers()
	}
	return true
}

// Config returns the logger configuration
func (l *Logger) Config() Config {
	return l.config
}

// Close stops the logger and flushes remaining entries.
// This should be called during graceful shutdown.
// Close is idempotent - calling it multiple times is safe.
func (l *Logger) Close() error {
	// Make Close idempotent - if already closed, return immediately
	if l.closed.Swap(true) {
		return nil
	}

	// Wait for any in-flight Write calls to complete
	l.writes.Wait()

	// Signal the flush loop to stop
	close(l.done)

	// Wait for the flush loop to finish
	l.wg.Wait()

	// Close the store
	return l.store.Close()
}

// flushLoop collects buffered entries into batches and hands them to the
// write workers. It also owns shutdown: it drains the buffer, closes the job
// channel and waits for the workers before flushing the store.
func (l *Logger) flushLoop() {
	defer l.wg.Done()

	ticker := time.NewTicker(l.flushInterval)
	defer ticker.Stop()

	batch := make([]*LogEntry, 0, l.config.BatchFlushThreshold)

	for {
		select {
		case entry := <-l.buffer:
			requestLogQueueEntries.Dec()
			batch = append(batch, entry)
			// Dispatch when batch reaches threshold
			if len(batch) >= l.config.BatchFlushThreshold {
				l.dispatch(batch)
				batch = make([]*LogEntry, 0, l.config.BatchFlushThreshold)
			}

		case <-ticker.C:
			// Periodic flush
			if len(batch) > 0 {
				l.dispatch(batch)
				batch = make([]*LogEntry, 0, l.config.BatchFlushThreshold)
			}

		case <-l.done:
			// Shutdown: drain remaining entries from buffer using non-blocking loop.
			// Note: l.closed is already set by Close() before sending on l.done.
			// We do NOT close(l.buffer) — closing is unnecessary since flushLoop
			// exits via l.done, and closing creates a race with concurrent Write() calls.
			for {
				select {
				case entry := <-l.buffer:
					requestLogQueueEntries.Dec()
					batch = append(batch, entry)
				default:
					goto drainComplete
				}
			}
		drainComplete:
			// Final batch
			if len(batch) > 0 {
				l.dispatch(batch)
			}
			close(l.jobs)
			l.workerWG.Wait()
			// Flush the store
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := l.store.Flush(ctx); err != nil {
				slog.Error("failed to flush request log store", "error", err)
			}
			cancel()
			return
		}
	}
}

// dispatch sends one batch to the write workers. The bounded jobs channel
// applies backpressure when every worker is busy.
func (l *Logger) dispatch(batch []*LogEntry) {
	l.jobs <- batch
}

// writeLoop writes batches from the jobs channel.
func (l *Logger) writeLoop() {
	defer l.workerWG.Done()
	for batch := range l.jobs {
		l.flushBatch(batch)
	}
}

// flushBatch writes a batch of entries to the store. It may run on several
// workers at once.
func (l *Logger) flushBatch(batch []*LogEntry) {
	if len(batch) == 0 {
		return
	}

	timeout := l.config.BatchWriteTimeout
	if timeout <= 0 {
		timeout = DefaultBatchWriteTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// The batch is one write, so all of it carries one stamp. Other replicas
	// find it by that stamp to show it in their live log view.
	started := time.Now()
	stamp := &storage.WriteStamp{WriterID: l.writerID, WrittenAt: started.UnixMicro()}
	queuedEntries := 0
	requestLogBatchSize.Observe(float64(len(batch)))
	for _, entry := range batch {
		entry.Stamp = stamp
		if entry.enqueuedAt.IsZero() {
			continue
		}
		queuedEntries++
		requestLogQueueWaitDuration.Observe(started.Sub(entry.enqueuedAt).Seconds())
	}
	if queuedEntries > 0 {
		defer requestLogPendingEntries.Sub(float64(queuedEntries))
	}

	writeStarted := time.Now()
	requestLogBatchesInFlight.Inc()
	err := l.store.WriteBatch(ctx, batch)
	requestLogBatchesInFlight.Dec()
	requestLogWriteDuration.Observe(time.Since(writeStarted).Seconds())
	if err == nil {
		requestLogEntriesWritten.Add(float64(len(batch)))
		for _, entry := range batch {
			l.PublishLiveEvent(LiveEventRequestLogFlushed, entry)
		}
		return
	}

	// A store that names the entries it could not write stored the rest.
	failed, known := failedEntryIDs(err)
	if !known {
		requestLogEntriesDropped.WithLabelValues(requestLogDropWriteFailed).Add(float64(len(batch)))
		slog.Error("failed to write request log batch", "error", err, "count", len(batch))
		for _, entry := range batch {
			l.PublishLiveEvent(LiveEventRequestLogFailed, entry)
		}
		return
	}
	requestLogEntriesWritten.Add(float64(len(batch) - len(failed)))
	requestLogEntriesDropped.WithLabelValues(requestLogDropWriteFailed).Add(float64(len(failed)))
	slog.Error("failed to write some request log entries",
		"error", err,
		"failed", len(failed),
		"count", len(batch),
	)
	for _, entry := range batch {
		event := LiveEventRequestLogFlushed
		if _, ok := failed[entry.ID]; ok {
			event = LiveEventRequestLogFailed
		}
		l.PublishLiveEvent(event, entry)
	}
}

// failedEntryIDs returns the entries a store error names as not stored, and
// whether it names them at all. Both stores' partial-write errors do.
func failedEntryIDs(err error) (map[string]struct{}, bool) {
	var named interface{ FailedEntryIDs() ([]string, bool) }
	if !errors.As(err, &named) {
		return nil, false
	}
	ids, known := named.FailedEntryIDs()
	if !known {
		return nil, false
	}
	failed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		failed[id] = struct{}{}
	}
	return failed, true
}

// NoopLogger is a logger that does nothing (used when logging is disabled)
type NoopLogger struct{}

// Write does nothing
func (l *NoopLogger) Write(_ *LogEntry) {}

// Config returns an empty config
func (l *NoopLogger) Config() Config {
	return Config{Enabled: false}
}

// Close does nothing
func (l *NoopLogger) Close() error {
	return nil
}

// LoggerInterface defines the interface for loggers (both real and noop)
type LoggerInterface interface {
	Write(entry *LogEntry)
	Config() Config
	Close() error
}
