package requestlog

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/enterpilot/gomodel/config"
	"github.com/enterpilot/gomodel/internal/storage"
	"github.com/enterpilot/gomodel/internal/storage/sqlx"
)

// Result holds the initialized request logger.
// The caller is responsible for calling Close() to release resources.
type Result struct {
	Logger LoggerInterface
}

// Close releases all resources held by the request logger.
// Safe to call multiple times.
func (r *Result) Close() error {
	if r.Logger != nil {
		if err := r.Logger.Close(); err != nil {
			return fmt.Errorf("logger close: %w", err)
		}
	}
	return nil
}

// New creates a request logger on the shared storage connection.
// The caller must call Result.Close() during shutdown.
//
// If logging is disabled in the config, returns a NoopLogger and never
// touches storage.
func New(ctx context.Context, cfg *config.Config, store storage.Storage) (*Result, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config is required")
	}
	loggerCfg := buildLoggerConfig(cfg.Logging)
	// Queue capacity is process configuration, so it is reported once at
	// startup rather than by each Logger instance.
	requestLogQueueCapacityEntries.Set(float64(loggerCfg.BufferSize))
	if !cfg.Logging.Enabled {
		return &Result{Logger: &NoopLogger{}}, nil
	}
	if store == nil {
		return nil, fmt.Errorf("storage is required when request logging is enabled")
	}

	logStore, err := createLogStore(ctx, store, cfg.Logging.RetentionDays, loggerCfg.MaxSQLParams)
	if err != nil {
		return nil, err
	}
	if loggerCfg.WriteWorkers <= 0 {
		loggerCfg.WriteWorkers = defaultWriteWorkers(logStore)
	}
	return &Result{Logger: NewLogger(logStore, loggerCfg)}, nil
}

// defaultWriteWorkers returns the automatic writer count for a store. SQLite
// has a single connection, so concurrent writers would only queue; PostgreSQL
// and MongoDB can run several batch writes at once.
func defaultWriteWorkers(store LogStore) int {
	if sqlStore, ok := store.(*SQLStore); ok && sqlStore.db != nil && sqlStore.db.Dialect() == sqlx.SQLite {
		return 1
	}
	return DefaultWriteWorkers
}

// createLogStore creates the appropriate LogStore for the given storage backend.
func createLogStore(ctx context.Context, store storage.Storage, retentionDays, maxSQLParams int) (LogStore, error) {
	return storage.ResolveSQLBackend[LogStore](
		ctx,
		store,
		func(db sqlx.DB) (LogStore, error) { return NewSQLStore(ctx, db, retentionDays, maxSQLParams) },
		func(db *mongo.Database) (LogStore, error) { return NewMongoDBStore(db, retentionDays) },
	)
}

// buildLoggerConfig creates a requestlog.Config from config.LogConfig.
func buildLoggerConfig(logCfg config.LogConfig) Config {
	imageScope := config.ResolveImageBodyScope(logCfg.LogImageBodiesScope)
	cfg := Config{
		Enabled:               logCfg.Enabled,
		LogBodies:             logCfg.LogBodies,
		LogAudioBodies:        logCfg.LogAudioBodies,
		LogEmbeddingBodies:    logCfg.LogEmbeddingBodies,
		LogImageInputs:        logCfg.LogImageBodies && imageScope.Inputs(),
		LogImageOutputs:       logCfg.LogImageBodies && imageScope.Outputs(),
		LogRevisionBodies:     logCfg.LogRevisionBodies,
		LogGuardrailSteps:     logCfg.LogGuardrailSteps,
		LogHeaders:            logCfg.LogHeaders,
		BufferSize:            logCfg.BufferSize,
		FlushInterval:         time.Duration(logCfg.FlushInterval) * time.Second,
		BatchFlushThreshold:   logCfg.BatchFlushThreshold,
		BatchWriteTimeout:     time.Duration(logCfg.BatchWriteTimeout) * time.Second,
		MaxSQLParams:          logCfg.MaxSQLParams,
		WriteWorkers:          logCfg.WriteWorkers,
		RetentionDays:         logCfg.RetentionDays,
		OnlyModelInteractions: logCfg.OnlyModelInteractions,
	}

	// Apply defaults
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
	if cfg.MaxSQLParams <= 0 {
		cfg.MaxSQLParams = DefaultMaxSQLParams
	}
	if cfg.MaxSQLParams > MaxSQLParamsLimit {
		cfg.MaxSQLParams = MaxSQLParamsLimit
	}
	if cfg.WriteWorkers > MaxWriteWorkers {
		cfg.WriteWorkers = MaxWriteWorkers
	}

	return cfg
}
