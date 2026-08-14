CREATE TABLE jobs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

  type TEXT NOT NULL,

  payload JSONB NOT NULL,

  status TEXT NOT NULL DEFAULT 'Pending'
    CHECK (status IN ('Pending', 'Running', 'Completed', 'Failed')),

  run_at TIMESTAMPTZ NOT NULL,

  attempts INTEGER NOT NULL DEFAULT 0
    CHECK (attempts >= 0),

  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_jobs_run_at_id ON jobs(run_at, id) WHERE status = 'Pending';
