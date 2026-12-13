// Package db manages the pgxpool connection pool and all SQL operations.
package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/model"
)

// Pool is the shared pgxpool instance.
type Pool struct {
	pool *pgxpool.Pool
}

// New creates and validates a pgxpool with tuned settings for 20M-scale throughput.
// MaxConns: 150 (auto-capped by server max_connections).
// MinConns: 25  — pre-warm connections to avoid cold-start latency spikes.
// MaxConnLifetime: 30m — recycle connections before postgres idle timeout.
// MaxConnIdleTime: 5m  — return idle connections to OS promptly.
func New(ctx context.Context, dsn string) (*Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.ParseConfig: %w", err)
	}
	cfg.MaxConns = 150
	if v := os.Getenv("PGPOOL_MAX_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxConns = int32(n)
		}
	}
	cfg.MinConns = 25
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 60 * time.Second

	// Ensure MaxConns never exceeds PostgreSQL's actual max_connections (minus headroom)
	singleConn, err := pgx.Connect(ctx, dsn)
	if err == nil {
		var pgMaxConns int
		row := singleConn.QueryRow(ctx, "SHOW max_connections")
		if scanErr := row.Scan(&pgMaxConns); scanErr == nil && pgMaxConns > 0 {
			// For low-limit environments (e.g. CI runners with max_connections=100), allocate at most
			// 40% of available connections to a single pool instance so multiple pools (gateway + worker)
			// never starve each other or hit SQLSTATE 53300.
			var safeLimit int32
			if pgMaxConns <= 100 {
				safeLimit = int32(pgMaxConns * 4 / 10) // 40 max conns in 100-limit Postgres
			} else {
				safeLimit = int32(pgMaxConns - 25)
			}
			if safeLimit > 0 && cfg.MaxConns > safeLimit {
				cfg.MaxConns = safeLimit
			}
			if cfg.MinConns > cfg.MaxConns/2 {
				cfg.MinConns = cfg.MaxConns / 4
				if cfg.MinConns < 2 {
					cfg.MinConns = 2
				}
			}
		}
		_ = singleConn.Close(ctx)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.NewWithConfig: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("pgxpool ping: %w", err)
	}
	return &Pool{pool: pool}, nil
}

// Close shuts down the pool gracefully.
func (p *Pool) Close() {
	p.pool.Close()
}

// QueryRow wraps pgxpool.Pool.QueryRow.
func (p *Pool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return p.pool.QueryRow(ctx, sql, args...)
}

// Exec wraps pgxpool.Pool.Exec.
func (p *Pool) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := p.pool.Exec(ctx, sql, args...)
	return err
}

// RawPool returns the underlying *pgxpool.Pool.
func (p *Pool) RawPool() *pgxpool.Pool {
	return p.pool
}

// UpsertJob inserts a new job row using INSERT ... ON CONFLICT DO NOTHING RETURNING.
// Returns (job, true, nil) when a new row was created.
// Returns (job, false, nil) when the idempotency key already existed.
func (p *Pool) UpsertJob(ctx context.Context, key, jobType, handlerName string, payload map[string]any) (model.Job, bool, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return model.Job{}, false, fmt.Errorf("marshal payload: %w", err)
	}

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return model.Job{}, false, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Transactional outbox: insert job with idempotency guard.
	insertJobSQL := `
		INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
		VALUES (gen_random_uuid(), $1, $2, 'PENDING', now())
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, idempotency_key, job_type, status, created_at`

	row := tx.QueryRow(ctx, insertJobSQL, key, jobType)
	var job model.Job
	err = row.Scan(&job.ID, &job.IdempotencyKey, &job.JobType, &job.Status, &job.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		// Conflict: idempotency key already exists — fetch the existing row.
		if err2 := tx.Rollback(ctx); err2 != nil {
			return model.Job{}, false, err2
		}
		existing, fetchErr := p.fetchJobByKey(ctx, key)
		return existing, false, fetchErr
	}
	if err != nil {
		return model.Job{}, false, fmt.Errorf("insert job: %w", err)
	}

	// Insert the associated task in the same transaction (transactional outbox).
	insertTaskSQL := `
		INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
		VALUES (gen_random_uuid(), $1, $2, 'PENDING', $3, 0, 3, now(), now())`

	_, err = tx.Exec(ctx, insertTaskSQL, job.ID, handlerName, payloadBytes)
	if err != nil {
		return model.Job{}, false, fmt.Errorf("insert task: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return model.Job{}, false, fmt.Errorf("commit: %w", err)
	}
	return job, true, nil
}

// fetchJobByKey is used on idempotency conflict to return the existing job record.
func (p *Pool) fetchJobByKey(ctx context.Context, key string) (model.Job, error) {
	var job model.Job
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		row := p.pool.QueryRow(ctx,
			`SELECT id, idempotency_key, job_type, status, created_at FROM jobs WHERE idempotency_key = $1`, key)
		if err := row.Scan(&job.ID, &job.IdempotencyKey, &job.JobType, &job.Status, &job.CreatedAt); err == nil {
			return job, nil
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	return model.Job{}, fmt.Errorf("fetchJobByKey: %w", lastErr)
}

// GetJobByID retrieves a single job record by UUID.
func (p *Pool) GetJobByID(ctx context.Context, id uuid.UUID) (model.Job, bool, error) {
	var job model.Job
	row := p.pool.QueryRow(ctx,
		`SELECT id, idempotency_key, job_type, status, created_at FROM jobs WHERE id = $1`, id)
	err := row.Scan(&job.ID, &job.IdempotencyKey, &job.JobType, &job.Status, &job.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Job{}, false, nil
	}
	if err != nil {
		return model.Job{}, false, fmt.Errorf("get job by id: %w", err)
	}
	return job, true, nil
}

// ClaimPendingTasks claims up to batchSize ready PENDING tasks using SELECT FOR UPDATE SKIP LOCKED.
// If handlers are provided, only tasks matching one of those handler_name values are claimed.
// All claimed tasks are atomically flipped to RUNNING within the same transaction.
func (p *Pool) ClaimPendingTasks(ctx context.Context, workerID string, batchSize int, handlers ...string) ([]model.JobTask, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var (
		rows pgx.Rows
	)
	if len(handlers) > 0 {
		rows, err = tx.Query(ctx, `
			SELECT id, job_id, handler_name, status, payload, retry_count, max_retries,
			       next_run_at, locked_by, heartbeat_at, last_error, created_at, updated_at
			FROM job_tasks
			WHERE status = 'PENDING'
			  AND handler_name = ANY($2)
			  AND (next_run_at IS NULL OR next_run_at <= now())
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED`, batchSize, handlers)
	} else {
		rows, err = tx.Query(ctx, `
			SELECT id, job_id, handler_name, status, payload, retry_count, max_retries,
			       next_run_at, locked_by, heartbeat_at, last_error, created_at, updated_at
			FROM job_tasks
			WHERE status = 'PENDING'
			  AND (next_run_at IS NULL OR next_run_at <= now())
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED`, batchSize)
	}
	if err != nil {
		return nil, fmt.Errorf("query SKIP LOCKED: %w", err)
	}

	tasks, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.JobTask, error) {
		var t model.JobTask
		return t, row.Scan(
			&t.ID, &t.JobID, &t.HandlerName, &t.Status, &t.Payload,
			&t.RetryCount, &t.MaxRetries, &t.NextRunAt, &t.LockedBy, &t.HeartbeatAt,
			&t.LastError, &t.CreatedAt, &t.UpdatedAt,
		)
	})
	if err != nil {
		return nil, fmt.Errorf("collect rows: %w", err)
	}
	if len(tasks) == 0 {
		return nil, nil
	}

	// Atomically claim all fetched tasks.
	now := time.Now().UTC()
	ids := make([]uuid.UUID, len(tasks))
	for i, t := range tasks {
		ids[i] = t.ID
	}
	_, err = tx.Exec(ctx, `
		UPDATE job_tasks
		SET status = 'RUNNING', locked_by = $1, heartbeat_at = $2, updated_at = $2
		WHERE id = ANY($3)`, workerID, now, ids)
	if err != nil {
		return nil, fmt.Errorf("claim update: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim: %w", err)
	}

	for i := range tasks {
		owner := workerID
		hb := now
		tasks[i].Status = model.StatusRunning
		tasks[i].LockedBy = &owner
		tasks[i].HeartbeatAt = &hb
		tasks[i].UpdatedAt = now
	}
	return tasks, nil
}

// CompleteTask marks a task as COMPLETED and its parent job as COMPLETED, fenced on workerID.
// Returns (false, nil) if the task was already reclaimed or completed by another worker.
func (p *Pool) CompleteTask(ctx context.Context, taskID, jobID uuid.UUID, workerID string) (bool, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	tag, err := tx.Exec(ctx,
		`UPDATE job_tasks
		 SET status='COMPLETED', locked_by=NULL, heartbeat_at=NULL, next_run_at=NULL, updated_at=now()
		 WHERE id=$1 AND status='RUNNING' AND locked_by=$2`,
		taskID, workerID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	_, err = tx.Exec(ctx, `UPDATE jobs SET status='COMPLETED' WHERE id=$1`, jobID)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// FailTask increments retry_count and schedules next_run_at, or moves to DEAD_LETTER
// (and marks parent job FAILED), fenced on workerID.
// Returns (false, nil) if the task is no longer owned by workerID.
func (p *Pool) FailTask(ctx context.Context, taskID, jobID uuid.UUID, workerID, errMsg string, retryCount, maxRetries int, nextRunAt time.Time) (bool, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var tagRows int64
	if retryCount+1 >= maxRetries {
		tag, execErr := tx.Exec(ctx,
			`UPDATE job_tasks
			 SET status='DEAD_LETTER', last_error=$1, locked_by=NULL, heartbeat_at=NULL, next_run_at=NULL, updated_at=now()
			 WHERE id=$2 AND status='RUNNING' AND locked_by=$3`,
			errMsg, taskID, workerID)
		if execErr != nil {
			return false, execErr
		}
		tagRows = tag.RowsAffected()
		if tagRows == 0 {
			return false, nil
		}
		if _, err = tx.Exec(ctx, `UPDATE jobs SET status='FAILED' WHERE id=$1`, jobID); err != nil {
			return false, err
		}
	} else {
		tag, execErr := tx.Exec(ctx,
			`UPDATE job_tasks
			 SET status='PENDING', retry_count=retry_count+1, last_error=$1, next_run_at=$2, locked_by=NULL, heartbeat_at=NULL, updated_at=now()
			 WHERE id=$3 AND status='RUNNING' AND locked_by=$4`,
			errMsg, nextRunAt, taskID, workerID)
		if execErr != nil {
			return false, execErr
		}
		tagRows = tag.RowsAffected()
		if tagRows == 0 {
			return false, nil
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// RenewHeartbeat updates heartbeat_at for a running task only if still owned by workerID.
func (p *Pool) RenewHeartbeat(ctx context.Context, taskID uuid.UUID, workerID string) (bool, error) {
	tag, err := p.pool.Exec(ctx,
		`UPDATE job_tasks SET heartbeat_at=now(), updated_at=now()
		 WHERE id=$1 AND status='RUNNING' AND locked_by=$2`,
		taskID, workerID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// SeedTasks inserts count synthetic PENDING tasks via a batch pipeline for load testing.
func (p *Pool) SeedTasks(ctx context.Context, count int) error {
	batch := &pgx.Batch{}
	for i := 0; i < count; i++ {
		jobID := uuid.New()
		key := fmt.Sprintf("loadgen-%s", jobID)
		batch.Queue(
			`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
			 VALUES ($1, $2, 'loadgen', 'PENDING', now())`,
			jobID, key,
		)
		batch.Queue(
			`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
			 VALUES (gen_random_uuid(), $1, 'compute_handler', 'PENDING', '{}', 0, 3, now(), now())`,
			jobID,
		)
	}
	results := p.pool.SendBatch(ctx, batch)
	defer results.Close()
	for i := 0; i < count*2; i++ {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("seed batch row %d: %w", i, err)
		}
	}
	return nil
}
