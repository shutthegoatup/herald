-- When the endpoint's current run of failures began, null while its last attempt
-- succeeded, and when it last failed: a run ends when it goes quiet for longer than any
-- wait between retries.
-- revision counts the endpoint's changes, so an attempt's outcome can count against it
-- only if it is still the endpoint the attempt was made to.
ALTER TABLE /* TEMPLATE: schema */endpoint
    ADD COLUMN failing_since timestamptz,
    ADD COLUMN last_failed_at timestamptz,
    ADD COLUMN revision bigint NOT NULL DEFAULT 0;

-- A message is kept whoever it reached, so it can be sent again within retention.
CREATE TABLE /* TEMPLATE: schema */message (
    id text PRIMARY KEY,
    tenant text NOT NULL,
    event_type text NOT NULL,
    body bytea NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE INDEX message_tenant_created ON /* TEMPLATE: schema */message (tenant, created_at);
CREATE INDEX message_created ON /* TEMPLATE: schema */message (created_at);

CREATE TYPE /* TEMPLATE: schema */delivery_status AS ENUM ('queued', 'delivered', 'failed');

CREATE TYPE /* TEMPLATE: schema */delivery_failure AS ENUM (
    'exhausted',
    'refused',
    'gone',
    'endpoint_disabled',
    -- drover gave up on its job: attempts that never reported back, or herald's own errors.
    'abandoned'
);

CREATE TABLE /* TEMPLATE: schema */delivery (
    id uuid PRIMARY KEY,
    message_id text NOT NULL REFERENCES /* TEMPLATE: schema */message (id) ON DELETE CASCADE,
    endpoint_id uuid NOT NULL REFERENCES /* TEMPLATE: schema */endpoint (id) ON DELETE CASCADE,
    status /* TEMPLATE: schema */delivery_status NOT NULL,
    failure /* TEMPLATE: schema */delivery_failure,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- herald's schedule, which a job run early (after a lost lease) waits for.
    next_attempt_at timestamptz NOT NULL,
    delivered_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    CHECK ((status = 'failed') = (failure IS NOT NULL)),
    CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);

CREATE UNIQUE INDEX delivery_message_endpoint ON /* TEMPLATE: schema */delivery (message_id, endpoint_id);
CREATE INDEX delivery_endpoint_status ON /* TEMPLATE: schema */delivery (endpoint_id, status);

CREATE TYPE /* TEMPLATE: schema */attempt_outcome AS ENUM (
    'delivered',
    'failed',
    'throttled',
    'gone',
    'refused'
);

CREATE TABLE /* TEMPLATE: schema */attempt (
    delivery_id uuid NOT NULL REFERENCES /* TEMPLATE: schema */delivery (id) ON DELETE CASCADE,
    n integer NOT NULL CHECK (n > 0),
    started_at timestamptz NOT NULL,
    duration interval NOT NULL,
    outcome /* TEMPLATE: schema */attempt_outcome NOT NULL,
    -- The answer's HTTP status; 0 when there was none.
    http_status integer NOT NULL,
    error text NOT NULL,
    PRIMARY KEY (delivery_id, n)
);
