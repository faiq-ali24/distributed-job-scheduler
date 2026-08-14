-- name: CreateJob :one
INSERT INTO jobs (
  type,
  payload,
  run_at
)
VALUES ($1, $2, $3)
RETURNING id, type, payload, status, run_at, attempts, created_at;

-- name: GetJob :one
SELECT id, type, payload, status, run_at, attempts, created_at
FROM jobs
WHERE id = $1;

-- name: ClaimNextJob :one
WITH pending_job AS (
  SELECT id
  FROM jobs
  Where status = 'Pending' and run_at <= NOW()
  ORDER BY run_at, id LIMIT 1
  FOR UPDATE SKIP LOCKED
)

UPDATE jobs job
SET status = 'Running', attempts = job.attempts + 1
FROM pending_job
WHERE job.id = pending_job.id
RETURNING job.id, type, payload, status, run_at, attempts, created_at;

-- name: CompleteJob :execrows
UPDATE jobs job
SET status = 'Completed'
WHERE job.id = $1 AND job.status = 'Running';

-- name: FailJob :execrows
UPDATE jobs job
SET status = 'Failed'
WHERE job.id = $1 AND job.status = 'Running';
