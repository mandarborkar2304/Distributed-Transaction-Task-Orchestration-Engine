// Worker is the high-performance Go task claim loop.
// It claims PENDING tasks via SELECT FOR UPDATE SKIP LOCKED, acquires Redis
// distributed lock leases, and manages heartbeat renewal via non-blocking tickers.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/cache"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/db"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/metrics"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/model"
)

const (
	batchSize         = 50
	heartbeatInterval = 10 * time.Second
	pollInterval      = 200 * time.Millisecond
	maxConcurrency    = 100 // max goroutines processing tasks simultaneously
)

var (
	totalProcessed     atomic.Int64
	registeredHandlers = []string{"compute_handler"}
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	dbDSN := envOr("DATABASE_DSN", "postgres://postgres:postgres@localhost:5432/orchestrator")
	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	workerID := envOr("WORKER_ID", uuid.NewString())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.New(ctx, dbDSN)
	if err != nil {
		logger.Error("DB connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	rc := cache.New(redisAddr)
	if err := rc.Ping(ctx); err != nil {
		logger.Error("Redis ping failed", "err", err)
		os.Exit(1)
	}
	defer rc.Close()

	logger.Info("Go worker started", "worker_id", workerID, "batch_size", batchSize, "concurrency", maxConcurrency)

	sem := make(chan struct{}, maxConcurrency) // concurrency limiter
	var wg sync.WaitGroup

	for {
		select {
		case <-ctx.Done():
			logger.Info("shutdown: waiting for in-flight tasks")
			wg.Wait()
			logger.Info("worker stopped cleanly", "total_processed", totalProcessed.Load())
			return
		default:
		}

		tasks, err := pool.ClaimPendingTasks(ctx, workerID, batchSize, registeredHandlers...)
		if err != nil {
			logger.Warn("claim failed", "err", err)
			time.Sleep(pollInterval)
			continue
		}
		if len(tasks) == 0 {
			time.Sleep(pollInterval)
			continue
		}

		metrics.WorkerTasksClaimed.Add(float64(len(tasks)))

		for _, t := range tasks {
			task := t // capture for goroutine
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				processTask(ctx, pool, rc, logger, workerID, task)
			}()
		}
	}
}

// processTask executes a single claimed task with a heartbeat ticker and Redis distributed lock.
func processTask(
	ctx context.Context,
	pool *db.Pool,
	rc *cache.Client,
	logger *slog.Logger,
	workerID string,
	task model.JobTask,
) {
	taskIDStr := task.ID.String()

	// Acquire Redis distributed lock (defense-in-depth against watchdog collision).
	acquired, err := rc.AcquireLock(ctx, taskIDStr, workerID)
	if err != nil || !acquired {
		logger.Warn("could not acquire Redis lock, skipping", "task_id", taskIDStr)
		return
	}
	// Release lock with an independent context so graceful shutdown still cleans up Redis.
	defer func() {
		relCtx, relCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer relCancel()
		if _, relErr := rc.ReleaseLock(relCtx, taskIDStr, workerID); relErr != nil {
			logger.Warn("ReleaseLock failed", "task_id", taskIDStr, "err", relErr)
		}
	}()

	metrics.ActiveWorkers.Inc()
	defer metrics.ActiveWorkers.Dec()

	// Heartbeat ticker: renews DB heartbeat_at and Redis lock TTL every 10s.
	heartbeatDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewed, hbErr := pool.RenewHeartbeat(ctx, task.ID, workerID)
				if hbErr != nil {
					logger.Warn("heartbeat renewal failed", "task_id", taskIDStr, "err", hbErr)
				} else if !renewed {
					logger.Warn("heartbeat fenced: lock lost", "task_id", taskIDStr)
					return
				}
				lockRenewed, lockErr := rc.RenewLock(ctx, taskIDStr, workerID)
				if lockErr != nil {
					logger.Warn("lock renewal failed", "task_id", taskIDStr, "err", lockErr)
				} else if !lockRenewed {
					logger.Warn("redis lock renewal fenced: owner changed", "task_id", taskIDStr)
					return
				}
			}
		}
	}()
	defer close(heartbeatDone)

	// Execute Go-native handler.
	execErr := executeHandler(ctx, task)

	// Use an independent context for status updates so in-flight tasks cleanly record outcome on shutdown.
	writeCtx, writeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer writeCancel()

	if execErr == nil {
		completed, err := pool.CompleteTask(writeCtx, task.ID, task.JobID, workerID)
		if err != nil {
			logger.Error("CompleteTask DB write failed", "task_id", taskIDStr, "err", err)
			return
		}
		if !completed {
			logger.Warn("CompleteTask fenced: task no longer owned by worker", "task_id", taskIDStr, "worker_id", workerID)
			return
		}
		metrics.WorkerTasksCompleted.WithLabelValues("completed").Inc()
		count := totalProcessed.Add(1)
		if count%1000 == 0 {
			logger.Info("tasks draining progress", "completed", count)
		}
	} else {
		errMsg := execErr.Error()
		var nextRunAt time.Time
		if task.RetryCount+1 < task.MaxRetries {
			nextRunAt = time.Now().UTC().Add(exponentialBackoff(task.RetryCount))
		}
		updated, err := pool.FailTask(writeCtx, task.ID, task.JobID, workerID, errMsg, task.RetryCount, task.MaxRetries, nextRunAt)
		if err != nil {
			logger.Error("FailTask DB write failed", "task_id", taskIDStr, "err", err)
			return
		}
		if !updated {
			logger.Warn("FailTask fenced: task no longer owned by worker", "task_id", taskIDStr, "worker_id", workerID)
			return
		}
		if task.RetryCount+1 >= task.MaxRetries {
			metrics.WorkerTasksCompleted.WithLabelValues("dead_letter").Inc()
			logger.Warn("task dead-lettered", "task_id", taskIDStr, "retries", task.RetryCount)
		} else {
			metrics.WorkerTasksCompleted.WithLabelValues("failed").Inc()
			logger.Warn("task failed, scheduled retry", "task_id", taskIDStr, "retry", task.RetryCount+1, "next_run_at", nextRunAt)
		}
	}
}

// executeHandler is the Go-native task dispatcher.
// Only handlers listed in registeredHandlers are claimed by this worker.
func executeHandler(_ context.Context, task model.JobTask) error {
	switch task.HandlerName {
	case "compute_handler":
		// Simulate compute work with configurable stage delay.
		time.Sleep(5 * time.Millisecond)
		return nil
	default:
		return fmt.Errorf("no Go handler registered for %q", task.HandlerName)
	}
}

// exponentialBackoff returns min(60s, 2^retry + jitter).
func exponentialBackoff(retry int) time.Duration {
	base := math.Pow(2, float64(retry))
	jitter := rand.Float64() // [0, 1)
	secs := math.Min(60.0, base+jitter)
	return time.Duration(secs * float64(time.Second))
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
