-- name: ListDeliveries :many
-- Up to max of the tenant's endpoint's deliveries before the message given, newest first,
-- of the status given or of any.
SELECT d.id, d.message_id, d.endpoint_id, d.status, d.failure, d.attempts, d.next_attempt_at,
    d.delivered_at, d.created_at, m.event_type, m.body, m.test
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
WHERE d.endpoint_id = sqlc.arg('endpoint_id') AND e.tenant = sqlc.arg('tenant')
    AND (sqlc.arg('before')::text = '' OR d.message_id < sqlc.arg('before')::text)
    AND (sqlc.narg('status')::/* TEMPLATE: schema */delivery_status IS NULL
        OR d.status = sqlc.narg('status')::/* TEMPLATE: schema */delivery_status)
ORDER BY d.message_id DESC
LIMIT sqlc.arg('max');

-- name: GetDelivery :one
SELECT d.id, d.message_id, d.endpoint_id, d.status, d.failure, d.attempts, d.next_attempt_at,
    d.delivered_at, d.created_at, m.event_type, m.body, m.test
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
WHERE d.endpoint_id = @endpoint_id AND d.message_id = @message_id AND e.tenant = @tenant;

-- name: LastAttempts :many
-- Each delivery's latest attempt, of those that have one.
SELECT DISTINCT ON (delivery_id) delivery_id, n, started_at, duration, outcome, http_status, error, body
FROM /* TEMPLATE: schema */attempt
WHERE delivery_id = ANY(@delivery_ids::uuid[])
ORDER BY delivery_id, n DESC;

-- name: ListAttempts :many
-- Up to max of the delivery's attempts before the one numbered before, newest first; 0
-- for the latest.
SELECT a.n, a.started_at, a.duration, a.outcome, a.http_status, a.error, a.body
FROM /* TEMPLATE: schema */attempt AS a
WHERE a.delivery_id = @delivery_id AND (@before::int = 0 OR a.n < @before::int)
ORDER BY a.n DESC
LIMIT @max;
