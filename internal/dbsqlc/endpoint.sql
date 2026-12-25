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
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    url = @url,
    description = @description,
    event_types = @event_types::text[],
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
    state_changed_at = CASE WHEN e.state = 'enabled' THEN e.state_changed_at ELSE c.now END,
    updated_at = CASE WHEN e.state = 'enabled' THEN e.updated_at ELSE c.now END
FROM clock AS c
WHERE e.id = @id AND e.tenant = @tenant
RETURNING e.*;

-- name: DeleteEndpoint :execrows
DELETE FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant;

-- name: LockEndpoint :one
SELECT id FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant FOR UPDATE;
