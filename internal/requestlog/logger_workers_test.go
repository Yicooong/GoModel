package requestlog

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/enterpilot/gomodel/internal/storage/sqlx/sqlxtest"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// concurrentWriteStore blocks every WriteBatch until release is closed and
// reports each call on started, so a test can prove several writes overlap.
type concurrentWriteStore struct {
	started chan struct{}
	release chan struct{}

	mu      sync.Mutex
	entries []*LogEntry
}

func (s *concurrentWriteStore) WriteBatch(_ context.Context, entries []*LogEntry) error {
	s.started <- struct{}{}
	<-s.release
	s.mu.Lock()
	s.entries = append(s.entries, entries...)
	s.mu.Unlock()
	return nil
}

func (s *concurrentWriteStore) Flush(context.Context) error { return nil }
func (s *concurrentWriteStore) Close() error                { return nil }

func (s *concurrentWriteStore) written() []*LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*LogEntry(nil), s.entries...)
}

func TestLoggerWritesBatchesConcurrently(t *testing.T) {
	store := &concurrentWriteStore{
		started: make(chan struct{}, 4),
		release: make(chan struct{}),
	}
	logger := NewLogger(store, Config{
		BufferSize:          16,
		BatchFlushThreshold: 1,
		FlushInterval:       time.Hour,
		WriteWorkers:        4,
	})
	for i := range 4 {
		logger.Write(&LogEntry{ID: fmt.Sprintf("entry-%d", i)})
	}
	for range 4 {
		select {
		case <-store.started:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for four concurrent batch writes")
		}
	}
	assert.InDelta(t, 4, testutil.ToFloat64(requestLogBatchesInFlight), 0)

	close(store.release)
	require.NoError(t, logger.Close())

	assert.Len(t, store.written(), 4)
	assert.InDelta(t, 0, testutil.ToFloat64(requestLogBatchesInFlight), 0)
}

func TestLoggerCloseDrainsWithMultipleWorkers(t *testing.T) {
	store := &mockStore{}
	logger := NewLogger(store, Config{
		BufferSize:          100,
		BatchFlushThreshold: 10,
		FlushInterval:       time.Hour,
		WriteWorkers:        4,
	})
	for i := range 25 {
		logger.Write(&LogEntry{ID: fmt.Sprintf("entry-%d", i)})
	}

	require.NoError(t, logger.Close())

	assert.Len(t, store.getEntries(), 25)
	assert.True(t, store.isClosed())
}

func TestNewLoggerWriteWorkers(t *testing.T) {
	tests := []struct {
		name       string
		configured int
		want       int
	}{
		{name: "default", configured: 0, want: 1},
		{name: "configured", configured: 3, want: 3},
		{name: "clamped", configured: MaxWriteWorkers + 10, want: MaxWriteWorkers},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := NewLogger(&mockStore{}, Config{
				WriteWorkers:  tt.configured,
				FlushInterval: time.Hour,
			})

			assert.Equal(t, tt.want, logger.workers)
			assert.Equal(t, tt.want, cap(logger.jobs))
			require.NoError(t, logger.Close())
		})
	}
}

func TestDefaultWriteWorkers(t *testing.T) {
	assert.Equal(t, DefaultWriteWorkers, defaultWriteWorkers(&mockStore{}))
	assert.Equal(t, 1, defaultWriteWorkers(&SQLStore{db: sqlxtest.NewSQLite(t)}))
}

func TestLoggerBufferFullWarningRateLimited(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	queueBefore := testutil.ToFloat64(requestLogQueueEntries)
	pendingBefore := testutil.ToFloat64(requestLogPendingEntries)
	bufferFullBefore := testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull))

	logger := &Logger{buffer: make(chan *LogEntry, 1)}
	t.Cleanup(func() {
		requestLogQueueEntries.Set(queueBefore)
		requestLogPendingEntries.Set(pendingBefore)
	})
	logger.Write(&LogEntry{ID: "queued"})
	for i := range 9 {
		logger.Write(&LogEntry{ID: fmt.Sprintf("dropped-%d", i)})
	}

	assert.Equal(t, 1, strings.Count(logs.String(), "request log buffer full"))
	assert.InDelta(t, bufferFullBefore+9, testutil.ToFloat64(requestLogEntriesDropped.WithLabelValues(requestLogDropBufferFull)), 0)
}
