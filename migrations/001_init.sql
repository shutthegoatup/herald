-- herald decides an endpoint's state; only enabled endpoints are sent anything.
CREATE TYPE /* TEMPLATE: schema */endpoint_state AS ENUM ('enabled', 'disabled', 'gone', 'failed');

CREATE TABLE /* TEMPLATE: schema */endpoint (
    id uuid PRIMARY KEY,
    tenant text NOT NULL CHECK (tenant <> ''),
    url text NOT NULL,
    description text NOT NULL,
    event_types text[] NOT NULL CHECK (cardinality(event_types) > 0),
    state /* TEMPLATE: schema */endpoint_state NOT NULL,
    state_changed_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE INDEX endpoint_tenant_id ON /* TEMPLATE: schema */endpoint (tenant, id);

-- A secret with no expiry is the endpoint's current one. Rotation gives the one it replaces
-- an expiry, so receivers have the overlap to switch; until then both sign.
CREATE TABLE /* TEMPLATE: schema */endpoint_secret (
    id uuid PRIMARY KEY,
    endpoint_id uuid NOT NULL REFERENCES /* TEMPLATE: schema */endpoint (id) ON DELETE CASCADE,
    sealed text NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz CHECK (expires_at >= created_at)
);

CREATE UNIQUE INDEX endpoint_secret_current ON /* TEMPLATE: schema */endpoint_secret (endpoint_id)
    WHERE expires_at IS NULL;

CREATE INDEX endpoint_secret_endpoint ON /* TEMPLATE: schema */endpoint_secret (endpoint_id, created_at);
