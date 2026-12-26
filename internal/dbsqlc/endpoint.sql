-- name: CreateEndpoint :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */endpoint (
    id, tenant, url, description, event_types, state, state_changed_at, created_at, updated_at
)
SELECT @id, @tenant, @url, @description, @event_types::text[], 'enabled', c.now, c.now, c.now
FROM clock AS c
RETURNING *;

-- name: GetEndpoint :one
SELECT * FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant;

-- name: ListEndpoints :many
SELECT * FROM /* TEMPLATE: schema */endpoint
WHERE tenant = @tenant AND id > @after
ORDER BY id
LIMIT @max;

-- name: UpdateEndpoint :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
-- A new URL is a new receiver: its failures start afresh.
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    failing_since = CASE WHEN e.url = @url THEN e.failing_since END,
    last_failed_at = CASE WHEN e.url = @url THEN e.last_failed_at END,
    held_until = CASE WHEN e.url = @url THEN e.held_until END,
    holds = CASE WHEN e.url = @url THEN e.holds ELSE 0 END,
    url = @url,
    description = @description,
    event_types = @event_types::text[],
    revision = e.revision + 1,
    updated_at = c.now
FROM clock AS c
WHERE e.id = @id AND e.tenant = @tenant
RETURNING e.*;

-- name: DisableEndpoint :one
-- Only an enabled endpoint changes: one herald disabled keeps the reason it was.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    state = CASE WHEN e.state = 'enabled' THEN 'disabled' ELSE e.state END,
    revision = CASE WHEN e.state = 'enabled' THEN e.revision + 1 ELSE e.revision END,
    state_changed_at = CASE WHEN e.state = 'enabled' THEN c.now ELSE e.state_changed_at END,
    updated_at = CASE WHEN e.state = 'enabled' THEN c.now ELSE e.updated_at END
FROM clock AS c
WHERE e.id = @id AND e.tenant = @tenant
RETURNING e.*;

-- name: EnableEndpoint :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    state = 'enabled',
    failing_since = CASE WHEN e.state = 'enabled' THEN e.failing_since END,
    held_until = CASE WHEN e.state = 'enabled' THEN e.held_until END,
    holds = CASE WHEN e.state = 'enabled' THEN e.holds ELSE 0 END,
    revision = CASE WHEN e.state = 'enabled' THEN e.revision ELSE e.revision + 1 END,
    state_changed_at = CASE WHEN e.state = 'enabled' THEN e.state_changed_at ELSE c.now END,
    updated_at = CASE WHEN e.state = 'enabled' THEN e.updated_at ELSE c.now END
FROM clock AS c
WHERE e.id = @id AND e.tenant = @tenant
RETURNING e.*;

-- name: LockEndpointDeliveries :exec
-- Locks the endpoint's deliveries before the endpoint, the order an attempt's record takes
-- them in, so deleting an endpoint can't deadlock with a record.
SELECT d.id FROM /* TEMPLATE: schema */delivery AS d
WHERE d.endpoint_id = @id
    AND EXISTS (SELECT FROM /* TEMPLATE: schema */endpoint AS e WHERE e.id = @id AND e.tenant = @tenant)
ORDER BY d.id
FOR UPDATE OF d;

-- name: LockEndpointRetries :many
-- Up to @max of the endpoint's deliveries that failed at the URL it had until @moved and are
-- still to be retried, skipping any an attempt is being recorded for.
SELECT d.id FROM /* TEMPLATE: schema */delivery AS d
WHERE d.endpoint_id = @id AND d.status = 'queued' AND d.attempts > d.round_base AND d.updated_at <= @moved
ORDER BY d.id
LIMIT @max
FOR UPDATE OF d SKIP LOCKED;

-- name: EndpointURL :one
SELECT url FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant FOR NO KEY UPDATE;

-- name: DeleteEndpoint :execrows
DELETE FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant;

-- name: LockEndpoint :one
SELECT id FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant FOR NO KEY UPDATE;
