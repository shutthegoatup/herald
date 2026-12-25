-- name: SubscribedEndpoints :many
-- Every endpoint of the tenant subscribed to the type, whatever its state, with the time
-- to publish at. The key-share lock keeps each from being deleted before the deliveries
-- to it are inserted; one deleted already isn't returned.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT e.id, e.state, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */endpoint AS e, clock AS c
WHERE e.tenant = @tenant AND e.event_types && ARRAY[sqlc.arg('event_type')::text, '*']
ORDER BY e.id
FOR KEY SHARE OF e;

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
    e.id AS endpoint_id, e.tenant, e.url, e.state AS endpoint_state, e.revision AS endpoint_revision,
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

-- name: LockEndpointState :one
-- Holds the endpoint for the rest of a record, so its state can't change under it. The
-- lock doesn't conflict with Publish's key-share lock.
SELECT state FROM /* TEMPLATE: schema */endpoint WHERE id = @id FOR NO KEY UPDATE;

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

-- An attempt's outcome counts against its endpoint only if the endpoint hasn't changed
-- since the attempt read it (revision = seen): a new URL starts afresh.

-- name: EndpointSucceeded :exec
UPDATE /* TEMPLATE: schema */endpoint SET failing_since = NULL
WHERE id = @id AND revision = @seen AND failing_since IS NOT NULL;

-- name: EndpointFailing :one
-- Starts the endpoint's failure clock, or restarts it if the endpoint went quiet for
-- longer than quiet since it last failed, and says whether it has run for disable_after;
-- a null disable_after never disables.
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    failing_since = CASE
        WHEN e.failing_since IS NULL OR e.last_failed_at < sqlc.arg('now')::timestamptz - sqlc.arg('quiet')::interval
        THEN sqlc.arg('now')::timestamptz
        ELSE e.failing_since
    END,
    last_failed_at = sqlc.arg('now')::timestamptz
WHERE e.id = sqlc.arg('id') AND e.revision = sqlc.arg('seen')
RETURNING coalesce(
    e.failing_since <= sqlc.arg('now')::timestamptz - sqlc.narg('disable_after')::interval, false
)::boolean AS overdue;

-- name: DisableEndpointFor :one
-- herald's own disabling, of an endpoint still enabled and unchanged; no row otherwise.
UPDATE /* TEMPLATE: schema */endpoint SET
    state = @state, state_changed_at = @now, updated_at = @now, revision = revision + 1
WHERE id = @id AND revision = @seen AND state = 'enabled'
RETURNING *;

-- name: AbandonDeliveries :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */delivery AS d SET status = 'failed', failure = 'abandoned', updated_at = c.now
FROM clock AS c
WHERE d.id = ANY(@ids::uuid[]) AND d.status = 'queued';
