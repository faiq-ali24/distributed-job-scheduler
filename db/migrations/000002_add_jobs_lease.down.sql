DROP INDEX idx_jobs_running_lease_expires_at_id;

ALTER TABLE jobs
DROP CONSTRAINT jobs_lease_state_check;

ALTER TABLE jobs
DROP COLUMN lease_token;

ALTER TABLE jobs
DROP COLUMN lease_expires_at;
