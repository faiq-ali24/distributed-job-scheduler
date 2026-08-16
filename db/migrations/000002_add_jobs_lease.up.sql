ALTER TABLE jobs
ADD COLUMN lease_token UUID;

ALTER TABLE jobs
ADD COLUMN lease_expires_at TIMESTAMPTZ;

ALTER TABLE jobs
ADD CONSTRAINT jobs_lease_state_check
CHECK (
  (
    status = 'Running'
    AND lease_token IS NOT NULL
    AND lease_expires_at IS NOT NULL
  )
  OR
  (
    status <> 'Running'
    AND lease_token IS NULL
    AND lease_expires_at IS NULL 
  )
);

CREATE INDEX idx_jobs_running_lease_expires_at_id
ON jobs(lease_expires_at, id)
WHERE status = 'Running' AND lease_expires_at IS NOT NULL;
