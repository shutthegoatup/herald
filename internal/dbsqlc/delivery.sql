-- name: SubscribedEndpoints :many
-- Every endpoint of the tenant subscribed to the type, whatever its state, with the time
-- to publish at.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT e.id, e.state, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */endpoint AS e, clock AS c
WHERE e.tenant = @tenant AND e.event_types && ARRAY[sqlc.arg('event_type')::text, '*']
ORDER BY e.id;

-- name: InsertMessage :exec
INSERT INTO /* TEMPLATE: schema */message (id, tenant, event_type, body, created_at)
VALUES (@id, @tenant, @event_type, @body, @created_at);

-- name: InsertDeliveries :exec
INSERT INTO /* TEMPLATE: schema */delivery (
    id, message_id, endpoint_id, status, next_attempt_at, created_at, updated_at
)
SELECT unnest(@ids::uuid[]), @message_id, unnest(@endpoint_ids::uuid[]), 'queued', @created_at, @created_at, @created_at;

-- name: DeliveryToAttempt :one
-- What an attempt needs, read without locks: the POST happens outside any transaction.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT
    d.status, d.attempts, d.next_attempt_at,
    e.id AS endpoint_id, e.tenant, e.url, e.state AS endpoint_state,
    m.id AS message_id, m.body,
    c.now::timestamptz AS now
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
CROSS JOIN clock AS c
WHERE d.id = @id;

-- name: LockQueuedDelivery :one
-- Locks the delivery if it is still queued with the attempts the caller saw, so a re-run
-- after a lost lease can't record an attempt twice. Lock order: delivery, then endpoint.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT d.endpoint_id, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */delivery AS d, clock AS c
WHERE d.id = @id AND d.status = 'queued' AND d.attempts = @attempts
FOR UPDATE OF d;

-- name: InsertAttempt :exec
INSERT INTO /* TEMPLATE: schema */attempt (delivery_id, n, started_at, duration, outcome, http_status, error)
VALUES (@delivery_id, @n, @started_at, @duration, @outcome, @http_status, @error);

-- name: DeliveryDelivered :exec
UPDATE /* TEMPLATE: schema */delivery SET
    status = 'delivered', attempts = @attempts, delivered_at = @now, updated_at = @now
WHERE id = @id;

-- name: DeliveryRetrying :exec
UPDATE /* TEMPLATE: schema */delivery SET
    attempts = @attempts, next_attempt_at = @next_attempt_at, updated_at = @now
WHERE id = @id;

-- name: DeliveryFailed :exec
UPDATE /* TEMPLATE: schema */delivery SET
    status = 'failed', failure = @failure, attempts = @attempts, updated_at = @now
WHERE id = @id;

-- name: EndpointSucceeded :exec
UPDATE /* TEMPLATE: schema */endpoint SET failing_since = NULL
WHERE id = @id AND failing_since IS NOT NULL;

-- name: EndpointFailing :one
-- Starts the endpoint's failure clock if it isn't running, and says whether it has run for
-- disable_after; a null disable_after never disables.
UPDATE /* TEMPLATE: schema */endpoint AS e
SET failing_since = coalesce(e.failing_since, sqlc.arg('now')::timestamptz)
WHERE e.id = sqlc.arg('id')
RETURNING coalesce(
    e.failing_since <= sqlc.arg('now')::timestamptz - sqlc.narg('disable_after')::interval, false
)::boolean AS overdue;

-- name: DisableEndpointFor :one
-- herald's own disabling, of an endpoint still enabled; null if it wasn't.
UPDATE /* TEMPLATE: schema */endpoint SET
    state = @state, state_changed_at = @now, updated_at = @now
WHERE id = @id AND state = 'enabled'
RETURNING *;
