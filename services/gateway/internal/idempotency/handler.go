// Package idempotency implements the HTTP ingestion handler with Redis fast-path
// deduplication and PostgreSQL transactional outbox persistence.
package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/cache"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/db"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/metrics"
	"github.com/mandarborkar2304/orchestrator/gateway/internal/model"
)

const (
	maxRequestBodyBytes = 1 << 20 // 1 MiB
	maxIdempKeyLen      = 128
	maxJobTypeLen       = 64
	maxHandlerNameLen   = 64
)

// NewHandler creates an http.HandlerFunc for POST /v1/jobs with two-tier idempotency.
func NewHandler(pool *db.Pool, rc *cache.Client, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Use a detached per-request context with its own timeout.
		// This prevents end-of-load-test program-level context cancellation
		// from poisoning in-flight PostgreSQL transactions with context.Canceled.
		reqCtx, reqCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer reqCancel()

		idempKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if idempKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Idempotency-Key header is missing"})
			metrics.RequestsTotal.WithLabelValues("POST", "400").Inc()
			return
		}
		if utf8.RuneCountInString(idempKey) > maxIdempKeyLen {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Idempotency-Key exceeds 128 characters"})
			metrics.RequestsTotal.WithLabelValues("POST", "400").Inc()
			return
		}

		// ── Tier 1: Redis fast-path ──────────────────────────────────────────────
		if cached, hit, err := rc.GetIdempotencyKey(reqCtx, idempKey); err == nil && hit {
			var resp model.JobResponse
			if jsonErr := json.Unmarshal([]byte(cached), &resp); jsonErr == nil {
				resp.Cached = true
				metrics.IdempotencyHitsTotal.Inc()
				metrics.RequestsTotal.WithLabelValues("POST", "202").Inc()
				metrics.LatencySeconds.WithLabelValues("create_job").Observe(time.Since(start).Seconds())
				writeJSON(w, http.StatusAccepted, resp)
				return
			}
		} else if err != nil && logger != nil {
			logger.Warn("redis fast-path error", "key", idempKey, "err", err)
		}

		// ── Parse & validate request body ────────────────────────────────────────
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		var req model.JobCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"detail": "request body exceeds 1 MiB limit"})
				metrics.RequestsTotal.WithLabelValues("POST", "413").Inc()
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "invalid JSON body"})
			metrics.RequestsTotal.WithLabelValues("POST", "400").Inc()
			return
		}
		req.JobType = strings.TrimSpace(req.JobType)
		req.HandlerName = strings.TrimSpace(req.HandlerName)
		if req.JobType == "" || req.HandlerName == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "job_type and handler_name are required"})
			metrics.RequestsTotal.WithLabelValues("POST", "400").Inc()
			return
		}
		if utf8.RuneCountInString(req.JobType) > maxJobTypeLen || utf8.RuneCountInString(req.HandlerName) > maxHandlerNameLen {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "job_type and handler_name must be at most 64 characters"})
			metrics.RequestsTotal.WithLabelValues("POST", "400").Inc()
			return
		}
		if req.Payload == nil {
			req.Payload = map[string]any{}
		}

		// ── Tier 2: Transactional outbox (PostgreSQL) ────────────────────────────
		job, isNew, err := pool.UpsertJob(reqCtx, idempKey, req.JobType, req.HandlerName, req.Payload)
		if err != nil {
			if logger != nil {
				logger.Error("UpsertJob failed", "key", idempKey, "err", err)
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "internal server error"})
			metrics.RequestsTotal.WithLabelValues("POST", "500").Inc()
			metrics.DBOperationsTotal.WithLabelValues("upsert_job", "error").Inc()
			return
		}
		if isNew {
			metrics.DBOperationsTotal.WithLabelValues("upsert_job", "inserted").Inc()
		} else {
			metrics.DBOperationsTotal.WithLabelValues("upsert_job", "conflict").Inc()
		}

		resp := model.JobResponse{
			JobID:  job.ID.String(),
			Status: job.Status,
			Cached: !isNew,
		}

		// Populate Redis cache for subsequent requests.
		if payload, err := json.Marshal(resp); err == nil {
			if err := rc.SetIdempotencyKey(reqCtx, idempKey, string(payload)); err != nil && logger != nil {
				logger.Warn("redis cache write error", "key", idempKey, "err", err)
			}
		}

		metrics.RequestsTotal.WithLabelValues("POST", "202").Inc()
		metrics.LatencySeconds.WithLabelValues("create_job").Observe(time.Since(start).Seconds())
		writeJSON(w, http.StatusAccepted, resp)
	}
}

// NewGetJobHandler creates an http.HandlerFunc for GET /v1/jobs/{id}.
func NewGetJobHandler(pool *db.Pool, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		jobID, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Invalid job ID format"})
			metrics.RequestsTotal.WithLabelValues("GET", "400").Inc()
			return
		}

		reqCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		job, found, err := pool.GetJobByID(reqCtx, jobID)
		if err != nil {
			if logger != nil {
				logger.Error("GetJobByID failed", "job_id", jobID.String(), "err", err)
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "internal server error"})
			metrics.RequestsTotal.WithLabelValues("GET", "500").Inc()
			return
		}
		if !found {
			writeJSON(w, http.StatusNotFound, map[string]string{"detail": "Job not found"})
			metrics.RequestsTotal.WithLabelValues("GET", "404").Inc()
			return
		}

		metrics.RequestsTotal.WithLabelValues("GET", "200").Inc()
		writeJSON(w, http.StatusOK, map[string]any{
			"id":              job.ID.String(),
			"idempotency_key": job.IdempotencyKey,
			"job_type":        job.JobType,
			"status":          job.Status,
			"created_at":      job.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}
