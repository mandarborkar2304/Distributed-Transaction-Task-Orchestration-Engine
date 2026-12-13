package worker_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/cache"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/db"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/model"
)

func getTestDSN() string {
	if dsn := os.Getenv("DATABASE_DSN"); dsn != "" {
		return dsn
	}
	return "postgres://postgres:postgres@localhost:5432/orchestrator"
}

func getTestRedisAddr() string {
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		return addr
	}
	return "localhost:6379"
}

// TestWorkerSkipLockedContention verifies SELECT ... FOR UPDATE SKIP LOCKED
// across 10 concurrent worker goroutines contending for 50 seeded tasks.
// Asserts that no task is double-claimed (len(claimed) == len(unique)).
func TestWorkerSkipLockedContention(t *testing.T) {
	ctx := context.Background()

	pool, err := db.New(ctx, getTestDSN())
	if err != nil {
		t.Fatalf("connect DB failed: %v", err)
	}
	defer pool.Close()

	// Clean up any lingering pending tasks from prior runs to ensure test isolation
	_ = pool.Exec(ctx, `DELETE FROM jobs WHERE status = 'PENDING'`)

	// Seed 50 tasks under a unique parent job
	jobID := uuid.New()
	jobKey := fmt.Sprintf("worker-contention-%s", jobID)

	err = pool.Exec(ctx,
		`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
		 VALUES ($1, $2, 'test_contention', 'PENDING', now())`,
		jobID, jobKey)
	if err != nil {
		t.Fatalf("failed to insert parent job: %v", err)
	}

	const totalTasks = 50
	expectedTaskIDs := make(map[uuid.UUID]bool)
	for i := 0; i < totalTasks; i++ {
		taskID := uuid.New()
		expectedTaskIDs[taskID] = true
		err = pool.Exec(ctx,
			`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
			 VALUES ($1, $2, 'compute_handler', 'PENDING', '{}', 0, 3, now(), now())`,
			taskID, jobID)
		if err != nil {
			t.Fatalf("failed to insert task %d: %v", i, err)
		}
	}

	// 10 concurrent workers contending with SKIP LOCKED
	const numWorkers = 10
	var (
		wg         sync.WaitGroup
		claimMu    sync.Mutex
		allClaimed []model.JobTask
		barrier    = make(chan struct{})
	)

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerIndex int) {
			defer wg.Done()
			workerID := fmt.Sprintf("worker-goroutine-%d-%s", workerIndex, uuid.NewString())

			<-barrier // synchronize start

			for {
				tasks, err := pool.ClaimPendingTasks(ctx, workerID, 5)
				if err != nil {
					t.Errorf("worker %d claim failed: %v", workerIndex, err)
					return
				}
				if len(tasks) == 0 {
					// No more pending tasks available
					return
				}

				claimMu.Lock()
				allClaimed = append(allClaimed, tasks...)
				claimMu.Unlock()
			}
		}(w)
	}

	// Fire all workers simultaneously
	close(barrier)
	wg.Wait()

	// Filter tasks belonging to this test
	var seededClaimed []model.JobTask
	for _, task := range allClaimed {
		if expectedTaskIDs[task.ID] {
			seededClaimed = append(seededClaimed, task)
		}
	}

	// Verify all 50 seeded tasks were claimed
	if len(seededClaimed) != totalTasks {
		t.Fatalf("expected %d total claimed tasks, got %d", totalTasks, len(seededClaimed))
	}

	// Verify zero double-claims: len(seededClaimed) == len(unique claimed)
	seen := make(map[uuid.UUID]string) // taskID -> workerID
	for _, task := range seededClaimed {
		if task.Status != model.StatusRunning {
			t.Fatalf("expected claimed task %s to have status RUNNING, got %s", task.ID, task.Status)
		}
		if task.LockedBy == nil || *task.LockedBy == "" {
			t.Fatalf("expected claimed task %s to have non-empty LockedBy", task.ID)
		}
		lockedBy := *task.LockedBy
		if prevWorker, alreadyClaimed := seen[task.ID]; alreadyClaimed {
			t.Fatalf("FATAL INVARIANT VIOLATION: task %s was double-claimed by %s and %s",
				task.ID, prevWorker, lockedBy)
		}
		seen[task.ID] = lockedBy
	}

	if len(seen) != totalTasks {
		t.Fatalf("expected %d unique claimed task IDs, got %d", totalTasks, len(seen))
	}

	t.Logf("SKIP LOCKED Contention PASS: %d tasks cleanly claimed across %d workers with 0 double-claims",
		totalTasks, numWorkers)

	// Clean up seeded rows
	_ = pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, jobID)
}

// TestRedisDistributedLockLeaseAndLuaRelease verifies Redis distributed locking:
// 1. Worker A acquires lock.
// 2. Worker B fails to acquire lock.
// 3. Worker B fails to release Worker A's lock via atomic Lua CAS.
// 4. Worker A successfully releases lock.
// 5. Worker B can now acquire the lock.
func TestRedisDistributedLockLeaseAndLuaRelease(t *testing.T) {
	ctx := context.Background()
	rc := cache.New(getTestRedisAddr())
	defer rc.Close()

	if err := rc.Ping(ctx); err != nil {
		t.Fatalf("Redis ping failed: %v", err)
	}

	taskID := fmt.Sprintf("task-lock-test-%s", uuid.NewString())
	workerA := fmt.Sprintf("worker-A-%s", uuid.NewString())
	workerB := fmt.Sprintf("worker-B-%s", uuid.NewString())

	// 1. Worker A acquires lock
	ok, err := rc.AcquireLock(ctx, taskID, workerA)
	if err != nil || !ok {
		t.Fatalf("Worker A failed to acquire lock: ok=%v, err=%v", ok, err)
	}

	// 2. Worker B fails to acquire same lock or renew Worker A's lock
	ok, err = rc.AcquireLock(ctx, taskID, workerB)
	if err != nil {
		t.Fatalf("Worker B acquire check error: %v", err)
	}
	if ok {
		t.Fatalf("Worker B acquired lock held by Worker A! Mutual exclusion violated.")
	}

	renewed, err := rc.RenewLock(ctx, taskID, workerB)
	if err != nil {
		t.Fatalf("Worker B renew call error: %v", err)
	}
	if renewed {
		t.Fatalf("Worker B renewed Worker A's lock! Lua CAS ownership failed.")
	}

	renewed, err = rc.RenewLock(ctx, taskID, workerA)
	if err != nil || !renewed {
		t.Fatalf("Worker A failed to renew own lock: renewed=%v, err=%v", renewed, err)
	}

	// 3. Worker B attempts to release Worker A's lock (should be rejected by Lua CAS)
	released, err := rc.ReleaseLock(ctx, taskID, workerB)
	if err != nil {
		t.Fatalf("Worker B release call error: %v", err)
	}
	if released {
		t.Fatalf("Worker B released Worker A's lock! Lua CAS token ownership failed.")
	}

	// 4. Worker A releases own lock (should succeed)
	released, err = rc.ReleaseLock(ctx, taskID, workerA)
	if err != nil || !released {
		t.Fatalf("Worker A failed to release own lock: released=%v, err=%v", released, err)
	}

	// 5. Worker B can now acquire lock
	ok, err = rc.AcquireLock(ctx, taskID, workerB)
	if err != nil || !ok {
		t.Fatalf("Worker B failed to acquire lock after release: ok=%v, err=%v", ok, err)
	}

	// Clean up
	_, _ = rc.ReleaseLock(ctx, taskID, workerB)
}

// TestWorkerHeartbeatTickerUpdatesDB verifies the background heartbeat ticker
// properly updates heartbeat_at in PostgreSQL and renews Redis lock lease.
func TestWorkerHeartbeatTickerUpdatesDB(t *testing.T) {
	ctx := context.Background()

	pool, err := db.New(ctx, getTestDSN())
	if err != nil {
		t.Fatalf("connect DB failed: %v", err)
	}
	defer pool.Close()

	rc := cache.New(getTestRedisAddr())
	defer rc.Close()

	jobID := uuid.New()
	taskID := uuid.New()

	// Insert task with stale heartbeat (20 seconds ago)
	staleTime := time.Now().UTC().Add(-20 * time.Second)
	err = pool.Exec(ctx,
		`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
		 VALUES ($1, $2, 'heartbeat_test', 'PENDING', now())`,
		jobID, fmt.Sprintf("hb-test-%s", jobID))
	if err != nil {
		t.Fatalf("failed to insert job: %v", err)
	}
	defer func() {
		_ = pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, jobID)
	}()

	err = pool.Exec(ctx,
		`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, locked_by, heartbeat_at, created_at, updated_at)
		 VALUES ($1, $2, 'compute_handler', 'RUNNING', '{}', 0, 3, 'worker-hb-test', $3, now(), now())`,
		taskID, jobID, staleTime)
	if err != nil {
		t.Fatalf("failed to insert task: %v", err)
	}

	// Set initial Redis lock
	taskIDStr := taskID.String()
	_, _ = rc.AcquireLock(ctx, taskIDStr, "worker-hb-test")
	defer func() {
		_ = rc.DeleteLock(ctx, taskIDStr)
	}()

	// Simulate background heartbeat ticker
	ticker := time.NewTicker(50 * time.Millisecond)
	tickerDone := make(chan struct{})
	var (
		tickCount atomic.Int64
		tickerWg  sync.WaitGroup
	)

	tickerWg.Add(1)
	go func() {
		defer tickerWg.Done()
		for {
			select {
			case <-tickerDone:
				return
			case <-ticker.C:
				_, _ = pool.RenewHeartbeat(ctx, taskID, "worker-hb-test")
				_, _ = rc.RenewLock(ctx, taskIDStr, "worker-hb-test")
				tickCount.Add(1)
			}
		}
	}()

	// Allow 3 ticks
	time.Sleep(200 * time.Millisecond)
	ticker.Stop()
	close(tickerDone)
	tickerWg.Wait()

	if tickCount.Load() == 0 {
		t.Fatalf("heartbeat ticker did not fire")
	}

	// Verify database heartbeat_at was updated past staleTime
	var updatedHeartbeat time.Time
	row := pool.QueryRow(ctx, `SELECT heartbeat_at FROM job_tasks WHERE id = $1`, taskID)
	if err := row.Scan(&updatedHeartbeat); err != nil {
		t.Fatalf("failed to query updated heartbeat: %v", err)
	}

	if !updatedHeartbeat.After(staleTime.Add(10 * time.Second)) {
		t.Fatalf("heartbeat_at was not updated! Stale=%v, Updated=%v", staleTime, updatedHeartbeat)
	}

	t.Logf("Heartbeat ticker PASS: updated timestamp from %v to %v across %d ticks",
		staleTime.Format(time.RFC3339), updatedHeartbeat.Format(time.RFC3339), tickCount.Load())
}

// TestWorkerHandlerFilteringAndFencing verifies:
// 1. ClaimPendingTasks with handler filters leaves other handlers PENDING.
// 2. RenewHeartbeat and CompleteTask fence out non-owning workers.
func TestWorkerHandlerFilteringAndFencing(t *testing.T) {
	ctx := context.Background()

	pool, err := db.New(ctx, getTestDSN())
	if err != nil {
		t.Fatalf("connect DB failed: %v", err)
	}
	defer pool.Close()

	_ = pool.Exec(ctx, `DELETE FROM jobs WHERE status = 'PENDING'`)

	computeJobID := uuid.New()
	paymentJobID := uuid.New()
	computeTaskID := uuid.New()
	paymentTaskID := uuid.New()

	for _, j := range []struct {
		id  uuid.UUID
		key string
	}{
		{computeJobID, fmt.Sprintf("filter-compute-%s", computeJobID)},
		{paymentJobID, fmt.Sprintf("filter-payment-%s", paymentJobID)},
	} {
		if err := pool.Exec(ctx,
			`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
			 VALUES ($1, $2, 'test_filter', 'PENDING', now())`, j.id, j.key); err != nil {
			t.Fatalf("insert job failed: %v", err)
		}
	}
	defer func() {
		_ = pool.Exec(ctx, `DELETE FROM jobs WHERE id = ANY($1)`, []uuid.UUID{computeJobID, paymentJobID})
	}()

	if err := pool.Exec(ctx,
		`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
		 VALUES ($1, $2, 'compute_handler', 'PENDING', '{}', 0, 3, now(), now()),
		        ($3, $4, 'payment_handler', 'PENDING', '{}', 0, 3, now(), now())`,
		computeTaskID, computeJobID, paymentTaskID, paymentJobID); err != nil {
		t.Fatalf("insert tasks failed: %v", err)
	}

	claimed, err := pool.ClaimPendingTasks(ctx, "go-worker-owner", 10, "compute_handler")
	if err != nil {
		t.Fatalf("ClaimPendingTasks failed: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != computeTaskID {
		t.Fatalf("expected only compute_handler task %s to be claimed, got %+v", computeTaskID, claimed)
	}

	// payment_handler must remain PENDING for Python workers.
	var paymentStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM job_tasks WHERE id = $1`, paymentTaskID).Scan(&paymentStatus); err != nil {
		t.Fatalf("query payment task failed: %v", err)
	}
	if paymentStatus != "PENDING" {
		t.Fatalf("expected payment_handler task to stay PENDING, got %s", paymentStatus)
	}

	// Wrong worker must be fenced out of heartbeat and completion.
	renewed, err := pool.RenewHeartbeat(ctx, computeTaskID, "wrong-worker")
	if err != nil {
		t.Fatalf("RenewHeartbeat wrong worker error: %v", err)
	}
	if renewed {
		t.Fatalf("expected RenewHeartbeat for wrong-worker to be fenced out")
	}

	completed, err := pool.CompleteTask(ctx, computeTaskID, computeJobID, "wrong-worker")
	if err != nil {
		t.Fatalf("CompleteTask wrong worker error: %v", err)
	}
	if completed {
		t.Fatalf("expected CompleteTask for wrong-worker to be fenced out")
	}

	// Owning worker succeeds.
	completed, err = pool.CompleteTask(ctx, computeTaskID, computeJobID, "go-worker-owner")
	if err != nil || !completed {
		t.Fatalf("expected CompleteTask for owner to succeed, completed=%v err=%v", completed, err)
	}

	var jobStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, computeJobID).Scan(&jobStatus); err != nil {
		t.Fatalf("query compute job failed: %v", err)
	}
	if jobStatus != "COMPLETED" {
		t.Fatalf("expected parent job status COMPLETED, got %s", jobStatus)
	}
}

// TestFailTaskDeadLetterMarksParentJobFailed verifies that when Go's FailTask
// transitions a task to DEAD_LETTER, it also marks the parent job FAILED,
// and fences out non-owning workers.
func TestFailTaskDeadLetterMarksParentJobFailed(t *testing.T) {
	ctx := context.Background()

	pool, err := db.New(ctx, getTestDSN())
	if err != nil {
		t.Fatalf("connect DB failed: %v", err)
	}
	defer pool.Close()

	_ = pool.Exec(ctx, `DELETE FROM jobs WHERE status = 'PENDING'`)

	jobID := uuid.New()
	taskID := uuid.New()

	if err := pool.Exec(ctx,
		`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
		 VALUES ($1, $2, 'test_dlq', 'PENDING', now())`,
		jobID, fmt.Sprintf("dlq-test-%s", jobID)); err != nil {
		t.Fatalf("insert job failed: %v", err)
	}
	defer func() {
		_ = pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, jobID)
	}()

	if err := pool.Exec(ctx,
		`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
		 VALUES ($1, $2, 'compute_handler', 'PENDING', '{}', 2, 3, now(), now())`,
		taskID, jobID); err != nil {
		t.Fatalf("insert task failed: %v", err)
	}

	claimed, err := pool.ClaimPendingTasks(ctx, "go-worker-dlq", 5, "compute_handler")
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected 1 claimed task, got %d, err=%v", len(claimed), err)
	}

	// Wrong worker cannot fail/DLQ the task.
	updated, err := pool.FailTask(ctx, taskID, jobID, "wrong-worker", "boom", 2, 3, time.Time{})
	if err != nil {
		t.Fatalf("FailTask wrong worker error: %v", err)
	}
	if updated {
		t.Fatalf("expected FailTask for wrong-worker to be fenced out")
	}

	// Owning worker exhausts retries -> DEAD_LETTER + parent job FAILED.
	updated, err = pool.FailTask(ctx, taskID, jobID, "go-worker-dlq", "boom", 2, 3, time.Time{})
	if err != nil || !updated {
		t.Fatalf("expected FailTask for owner to succeed, updated=%v err=%v", updated, err)
	}

	var taskStatus, jobStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM job_tasks WHERE id = $1`, taskID).Scan(&taskStatus); err != nil {
		t.Fatalf("query task status failed: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, jobID).Scan(&jobStatus); err != nil {
		t.Fatalf("query job status failed: %v", err)
	}
	if taskStatus != "DEAD_LETTER" {
		t.Fatalf("expected task status DEAD_LETTER, got %s", taskStatus)
	}
	if jobStatus != "FAILED" {
		t.Fatalf("expected parent job status FAILED, got %s", jobStatus)
	}
}

// TestFailTaskNonBlockingBackoffSchedule verifies that FailTask schedules next_run_at
// without blocking the worker, and ClaimPendingTasks skips future-scheduled tasks until ready.
func TestFailTaskNonBlockingBackoffSchedule(t *testing.T) {
	ctx := context.Background()

	pool, err := db.New(ctx, getTestDSN())
	if err != nil {
		t.Fatalf("connect DB failed: %v", err)
	}
	defer pool.Close()

	_ = pool.Exec(ctx, `DELETE FROM jobs WHERE status = 'PENDING'`)

	jobID := uuid.New()
	taskID := uuid.New()

	if err := pool.Exec(ctx,
		`INSERT INTO jobs (id, idempotency_key, job_type, status, created_at)
		 VALUES ($1, $2, 'test_backoff', 'PENDING', now())`,
		jobID, fmt.Sprintf("backoff-test-%s", jobID)); err != nil {
		t.Fatalf("insert job failed: %v", err)
	}
	defer func() {
		_ = pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, jobID)
	}()

	if err := pool.Exec(ctx,
		`INSERT INTO job_tasks (id, job_id, handler_name, status, payload, retry_count, max_retries, created_at, updated_at)
		 VALUES ($1, $2, 'compute_handler', 'PENDING', '{}', 0, 3, now(), now())`,
		taskID, jobID); err != nil {
		t.Fatalf("insert task failed: %v", err)
	}

	claimed, err := pool.ClaimPendingTasks(ctx, "go-worker-backoff", 5, "compute_handler")
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected 1 claimed task, got %d, err=%v", len(claimed), err)
	}

	futureRun := time.Now().UTC().Add(1 * time.Hour)
	updated, err := pool.FailTask(ctx, taskID, jobID, "go-worker-backoff", "transient", 0, 3, futureRun)
	if err != nil || !updated {
		t.Fatalf("FailTask failed: updated=%v err=%v", updated, err)
	}

	// Must NOT be claimed while next_run_at is in the future.
	claimedNow, err := pool.ClaimPendingTasks(ctx, "go-worker-backoff-2", 5, "compute_handler")
	if err != nil {
		t.Fatalf("ClaimPendingTasks error: %v", err)
	}
	if len(claimedNow) != 0 {
		t.Fatalf("expected 0 claimed tasks while next_run_at is in future, got %d", len(claimedNow))
	}

	// Fast-forward next_run_at to past and verify re-claim.
	if err := pool.Exec(ctx, `UPDATE job_tasks SET next_run_at = now() - interval '1 second' WHERE id = $1`, taskID); err != nil {
		t.Fatalf("fast-forward next_run_at failed: %v", err)
	}
	reclaimed, err := pool.ClaimPendingTasks(ctx, "go-worker-backoff-2", 5, "compute_handler")
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("expected 1 reclaimed task after next_run_at elapsed, got %d, err=%v", len(reclaimed), err)
	}
	if reclaimed[0].RetryCount != 1 {
		t.Fatalf("expected retry_count=1, got %d", reclaimed[0].RetryCount)
	}
}

