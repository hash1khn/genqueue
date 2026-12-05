-- +goose Up

-- Everything lives in its own schema so the same migrations work locally and on
-- Supabase, where `public` is exposed through the Data API.
CREATE SCHEMA IF NOT EXISTS genqueue;

CREATE TYPE genqueue.gen_status AS ENUM
  ('queued', 'running', 'retry_scheduled', 'succeeded', 'failed', 'cancelled');

CREATE TYPE genqueue.tenant_tier AS ENUM ('free', 'pro');

CREATE TABLE genqueue.tenants (
  id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name               text NOT NULL UNIQUE,
  tier               genqueue.tenant_tier NOT NULL DEFAULT 'free',
  api_key_hash       bytea NOT NULL UNIQUE,          -- sha256(api key); never store raw keys
  rate_limit_per_min int NOT NULL DEFAULT 60 CHECK (rate_limit_per_min > 0),
  max_in_flight      int NOT NULL DEFAULT 5  CHECK (max_in_flight > 0),  -- queued + retry_scheduled + running
  webhook_url        text,
  webhook_secret     text,
  created_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE genqueue.generations (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id        uuid NOT NULL REFERENCES genqueue.tenants(id),
  idempotency_key  text NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
  request_hash     bytea NOT NULL,                    -- sha256 of canonical request body
  model            text NOT NULL,
  prompt           text NOT NULL,
  params           jsonb NOT NULL DEFAULT '{}',
  lane             text NOT NULL CHECK (lane IN ('high', 'low')),
  status           genqueue.gen_status NOT NULL DEFAULT 'queued',
  attempts         int NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts     int NOT NULL DEFAULT 4 CHECK (max_attempts > 0),
  cancel_requested boolean NOT NULL DEFAULT false,
  lease_owner      text,                              -- worker id
  lease_expires_at timestamptz,
  output_key       text,                              -- S3 object key
  last_error       text,
  gpu_ms_total     bigint NOT NULL DEFAULT 0,         -- all attempts, including failed ones
  created_at       timestamptz NOT NULL DEFAULT now(),
  queued_at        timestamptz NOT NULL DEFAULT now(), -- last time the job entered 'queued'
  started_at       timestamptz,
  finished_at      timestamptz,
  UNIQUE (tenant_id, idempotency_key)
);

-- Reconciler: queued jobs older than a threshold.
CREATE INDEX generations_status_queued_at_idx ON genqueue.generations (status, queued_at);
-- Listing a tenant's jobs, newest first.
CREATE INDEX generations_tenant_created_idx ON genqueue.generations (tenant_id, created_at DESC);
-- Reconciler: running jobs with expired leases. Partial, so it only covers the few running rows.
CREATE INDEX generations_running_lease_idx ON genqueue.generations (lease_expires_at)
  WHERE status = 'running';

CREATE TABLE genqueue.generation_attempts (
  generation_id    uuid NOT NULL REFERENCES genqueue.generations(id),
  attempt          int  NOT NULL CHECK (attempt > 0),
  worker_id        text NOT NULL,
  started_at       timestamptz NOT NULL,
  finished_at      timestamptz,
  outcome          text CHECK (outcome IN
                     ('succeeded', 'transient_error', 'permanent_error', 'timeout', 'cancelled', 'lease_lost')),
                   -- NULL while the attempt is running
  error            text,
  gpu_ms           bigint NOT NULL DEFAULT 0 CHECK (gpu_ms >= 0),
  gpu_ms_estimated boolean NOT NULL DEFAULT false,  -- measured only up to the last heartbeat (crashed worker)
  PRIMARY KEY (generation_id, attempt)
);

CREATE TABLE genqueue.outbox (
  id            bigserial PRIMARY KEY,
  generation_id uuid NOT NULL REFERENCES genqueue.generations(id),
  lane          text NOT NULL CHECK (lane IN ('high', 'low')),
  traceparent   text,                                 -- W3C trace context, carried into the stream message
  available_at  timestamptz NOT NULL DEFAULT now(),   -- future = delayed retry
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- Relay: due rows in order.
CREATE INDEX outbox_available_at_idx ON genqueue.outbox (available_at);
-- Reconciler's "has no outbox row" lookup.
CREATE INDEX outbox_generation_id_idx ON genqueue.outbox (generation_id);

-- +goose Down

DROP TABLE genqueue.outbox;
DROP TABLE genqueue.generation_attempts;
DROP TABLE genqueue.generations;
DROP TABLE genqueue.tenants;
DROP TYPE genqueue.tenant_tier;
DROP TYPE genqueue.gen_status;
DROP SCHEMA genqueue;   -- not CASCADE: fails loudly if anything unexpected is left behind
