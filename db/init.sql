CREATE TYPE job_status AS ENUM ('queued','running','completed','failed');
CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY,
  job_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  status job_status NOT NULL DEFAULT 'queued',
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  idempotency_key TEXT UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS job_events (
  id SERIAL PRIMARY KEY,
  job_id UUID NOT NULL,
  event TEXT NOT NULL,
  at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  meta JSONB
);
CREATE INDEX IF NOT EXISTS idx_job_events_job_id ON job_events(job_id);
