-- name: CreateJob :one
INSERT INTO jobs (
  type,
  payload,
  run_at
)
VALUES ($1, $2, $3)
RETURNING id, type, payload, status, run_at, attempts, created_at, lease_token, lease_expires_at;

-- name: GetJob :one
SELECT id, type, payload, status, run_at, attempts, created_at, lease_token, lease_expires_at
FROM jobs
WHERE id = $1;

-- name: ClaimNextJob :one
WITH pending_job AS (
  SELECT id
  FROM jobs
  Where (
      status = 'Pending'
      AND run_at <= NOW() 
    )
    OR ( 
        status = 'Running'
        AND lease_expires_at IS NOT NULL
        AND lease_token IS NOT NULL
        AND lease_expires_at <= NOW()
      )
  ORDER BY run_at, id LIMIT 1
  FOR UPDATE SKIP LOCKED
)

UPDATE jobs job
SET 
  status = 'Running',
  attempts = job.attempts + 1,
  lease_token = gen_random_uuid(), 
  lease_expires_at = NOW() + (sqlc.arg(lease_seconds)::bigint * INTERVAL '1 second')
FROM pending_job
WHERE job.id = pending_job.id
RETURNING job.id, type, payload, status, run_at, attempts, created_at, lease_token, lease_expires_at;

-- name: RenewLeasedJob :execrows
UPDATE jobs job
SET 
  lease_expires_at = NOW() + (sqlc.arg(lease_seconds)::bigint * INTERVAL '1 second')
WHERE
  job.id = $1 AND job.status = 'Running' AND job.lease_token = $2 AND job.lease_expires_at > NOW();

-- name: CompleteJob :execrows
UPDATE jobs job
SET 
  status = 'Completed',
  lease_expires_at = NULL,
  lease_token = NULL
WHERE job.id = $1 AND job.status = 'Running' AND job.lease_token = $2 AND job.lease_expires_at > NOW();

-- name: FailJob :execrows
UPDATE jobs job
SET 
  status = 'Failed',
  lease_expires_at = NULL,
  lease_token = NULL
WHERE job.id = $1 AND job.status = 'Running' AND job.lease_token = $2 AND job.lease_expires_at > NOW();
