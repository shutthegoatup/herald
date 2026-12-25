-- name: ListDeliveries :many
-- Up to max of the tenant's endpoint's deliveries before the message given, newest first,
-- each with its latest attempt.
-- The page is picked from the endpoint's deliveries before joining their messages, so a page
-- deep in the history reads no newer messages.
SELECT p.id, p.message_id, p.endpoint_id, p.status, p.failure, p.attempts, p.next_attempt_at,
    p.delivered_at, p.created_at, m.event_type, m.body, m.test,
    -- No attempt yet reads as attempt 0: attempts are numbered from 1.
    coalesce(a.n, 0)::int AS last_n, coalesce(a.started_at, 'epoch')::timestamptz AS last_started_at,
    coalesce(a.duration, '0')::interval AS last_duration,
    coalesce(a.outcome, 'failed')::/* TEMPLATE: schema */attempt_outcome AS last_outcome,
    coalesce(a.http_status, 0)::int AS last_http_status, coalesce(a.error, '')::text AS last_error,
    coalesce(a.body, '')::bytea AS last_body
FROM (
    SELECT d.id, d.message_id, d.endpoint_id, d.status, d.failure, d.attempts, d.next_attempt_at, d.delivered_at, d.created_at
    FROM /* TEMPLATE: schema */delivery AS d
    WHERE d.endpoint_id = @endpoint_id
        AND (@before::text = '' OR d.message_id < @before::text)
        AND EXISTS (SELECT FROM /* TEMPLATE: schema */endpoint AS e WHERE e.id = @endpoint_id AND e.tenant = @tenant)
    ORDER BY d.message_id DESC
    LIMIT @max
) AS p
JOIN /* TEMPLATE: schema */message AS m ON m.id = p.message_id
LEFT JOIN LATERAL (
    SELECT x.n, x.started_at, x.duration, x.outcome, x.http_status, x.error, x.body
    FROM /* TEMPLATE: schema */attempt AS x
    WHERE x.delivery_id = p.id
    ORDER BY x.n DESC
    LIMIT 1
) AS a ON true
ORDER BY p.message_id DESC;

-- name: ListDeliveriesOf :many
-- ListDeliveries, of one status.
-- The page is picked from the endpoint's deliveries before joining their messages, so a page
-- deep in the history reads no newer messages.
SELECT p.id, p.message_id, p.endpoint_id, p.status, p.failure, p.attempts, p.next_attempt_at,
    p.delivered_at, p.created_at, m.event_type, m.body, m.test,
    -- No attempt yet reads as attempt 0: attempts are numbered from 1.
    coalesce(a.n, 0)::int AS last_n, coalesce(a.started_at, 'epoch')::timestamptz AS last_started_at,
    coalesce(a.duration, '0')::interval AS last_duration,
    coalesce(a.outcome, 'failed')::/* TEMPLATE: schema */attempt_outcome AS last_outcome,
    coalesce(a.http_status, 0)::int AS last_http_status, coalesce(a.error, '')::text AS last_error,
    coalesce(a.body, '')::bytea AS last_body
FROM (
    SELECT d.id, d.message_id, d.endpoint_id, d.status, d.failure, d.attempts, d.next_attempt_at, d.delivered_at, d.created_at
    FROM /* TEMPLATE: schema */delivery AS d
    WHERE d.endpoint_id = @endpoint_id
        AND d.status = @status
        AND (@before::text = '' OR d.message_id < @before::text)
        AND EXISTS (SELECT FROM /* TEMPLATE: schema */endpoint AS e WHERE e.id = @endpoint_id AND e.tenant = @tenant)
    ORDER BY d.message_id DESC
    LIMIT @max
) AS p
JOIN /* TEMPLATE: schema */message AS m ON m.id = p.message_id
LEFT JOIN LATERAL (
    SELECT x.n, x.started_at, x.duration, x.outcome, x.http_status, x.error, x.body
    FROM /* TEMPLATE: schema */attempt AS x
    WHERE x.delivery_id = p.id
    ORDER BY x.n DESC
    LIMIT 1
) AS a ON true
ORDER BY p.message_id DESC;

-- name: GetDelivery :one
SELECT p.id, p.message_id, p.endpoint_id, p.status, p.failure, p.attempts, p.next_attempt_at,
    p.delivered_at, p.created_at, m.event_type, m.body, m.test,
    -- No attempt yet reads as attempt 0: attempts are numbered from 1.
    coalesce(a.n, 0)::int AS last_n, coalesce(a.started_at, 'epoch')::timestamptz AS last_started_at,
    coalesce(a.duration, '0')::interval AS last_duration,
    coalesce(a.outcome, 'failed')::/* TEMPLATE: schema */attempt_outcome AS last_outcome,
    coalesce(a.http_status, 0)::int AS last_http_status, coalesce(a.error, '')::text AS last_error,
    coalesce(a.body, '')::bytea AS last_body
FROM (
    SELECT d.id, d.message_id, d.endpoint_id, d.status, d.failure, d.attempts, d.next_attempt_at, d.delivered_at, d.created_at
    FROM /* TEMPLATE: schema */delivery AS d
    JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
    WHERE d.endpoint_id = @endpoint_id AND d.message_id = @message_id AND e.tenant = @tenant
) AS p
JOIN /* TEMPLATE: schema */message AS m ON m.id = p.message_id
LEFT JOIN LATERAL (
    SELECT x.n, x.started_at, x.duration, x.outcome, x.http_status, x.error, x.body
    FROM /* TEMPLATE: schema */attempt AS x
    WHERE x.delivery_id = p.id
    ORDER BY x.n DESC
    LIMIT 1
) AS a ON true;

-- name: DeliveryOfTenant :one
SELECT d.id
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
WHERE d.endpoint_id = @endpoint_id AND d.message_id = @message_id AND e.tenant = @tenant;

-- name: EndpointOfTenant :one
SELECT EXISTS (SELECT FROM /* TEMPLATE: schema */endpoint WHERE id = @id AND tenant = @tenant);

-- name: ListAttempts :many
-- Up to max of the delivery's attempts before the one numbered before, newest first; 0
-- for the latest.
SELECT a.n, a.started_at, a.duration, a.outcome, a.http_status, a.error, a.body
FROM /* TEMPLATE: schema */attempt AS a
WHERE a.delivery_id = @delivery_id AND (@before::int = 0 OR a.n < @before::int)
ORDER BY a.n DESC
LIMIT @max;
