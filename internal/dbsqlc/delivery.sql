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
INSERT INTO /* TEMPLATE: schema */message (id, tenant, event_type, body, created_at, test)
VALUES (@id, @tenant, @event_type, @body, @created_at, @test);

-- name: InsertDeliveries :exec
INSERT INTO /* TEMPLATE: schema */delivery (
    id, run_id, message_id, endpoint_id, status, next_attempt_at, created_at, updated_at
)
SELECT unnest(@ids::uuid[]), unnest(@run_ids::uuid[]), @message_id, unnest(@endpoint_ids::uuid[]),
    'queued', @created_at, @created_at, @created_at;

-- name: DeliveryToAttempt :one
-- What an attempt needs, read without locks: the POST happens outside any transaction.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT
    d.id, d.status, d.attempts, d.round_base, d.next_attempt_at, d.posted_at, d.unrecorded, d.faulting_since,
    e.id AS endpoint_id, e.tenant, e.url, e.state AS endpoint_state, e.revision AS endpoint_revision, e.held_until,
    m.id AS message_id, m.event_type, m.body, m.test,
    c.now::timestamptz AS now
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = d.endpoint_id
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
CROSS JOIN clock AS c
WHERE d.run_id = @run_id;

-- name: LockQueuedDelivery :one
-- Locks the run's delivery if it is still queued with the attempts the caller saw, so a
-- re-run after a lost lease can't record an attempt twice. Lock order: delivery, then
-- endpoint.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT d.id, d.endpoint_id, d.round_base, m.test, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
CROSS JOIN clock AS c
WHERE d.run_id = @run_id AND d.status = 'queued' AND d.attempts = @attempts
FOR UPDATE OF d;

-- name: LockEndpointState :one
-- Holds the endpoint for the rest of a record, so its state can't change under it. The
-- lock doesn't conflict with Publish's key-share lock.
SELECT state FROM /* TEMPLATE: schema */endpoint WHERE id = @id FOR NO KEY UPDATE;

-- name: InsertAttempt :exec
INSERT INTO /* TEMPLATE: schema */attempt (delivery_id, n, started_at, duration, outcome, http_status, error, body)
VALUES (@delivery_id, @n, @started_at, @duration, @outcome, @http_status, @error, @body);

-- name: DeliveryDelivered :exec
UPDATE /* TEMPLATE: schema */delivery SET
    status = 'delivered', attempts = @attempts, delivered_at = @now, updated_at = @now,
    posted_at = NULL, unrecorded = 0, faulting_since = NULL
WHERE id = @id;

-- name: DeliveryRetrying :exec
UPDATE /* TEMPLATE: schema */delivery SET
    attempts = @attempts, next_attempt_at = @next_attempt_at, updated_at = @now,
    posted_at = NULL, unrecorded = 0, faulting_since = NULL
WHERE id = @id;

-- name: DeliveryFailed :one
UPDATE /* TEMPLATE: schema */delivery AS d SET
    status = 'failed', failure = @failure, attempts = @attempts, updated_at = @now,
    posted_at = NULL, unrecorded = 0, faulting_since = NULL
FROM /* TEMPLATE: schema */message AS m
WHERE d.id = @id AND m.id = d.message_id
RETURNING d.message_id, d.endpoint_id, m.tenant, m.event_type, m.test;

-- An attempt's outcome counts against its endpoint only if the endpoint hasn't changed
-- since the attempt read it (revision = seen): a new URL starts afresh.

-- name: EndpointSucceeded :many
-- Stops the endpoint's failure clock; the endpoint if it was running.
UPDATE /* TEMPLATE: schema */endpoint SET failing_since = NULL
WHERE id = @id AND revision = @seen AND failing_since IS NOT NULL
RETURNING *;

-- name: EndpointFailing :one
-- Starts the endpoint's failure clock, or restarts it if the endpoint went quiet for
-- longer than quiet since it last failed, and says whether it has run for disable_after,
-- and whether this started it; a null disable_after never disables.
-- before is the row as it was, locked so that two statements failing it at once can't
-- both start the clock; herald's callers hold the lock already, through LockEndpointState.
WITH before AS (
    SELECT b.failing_since, b.last_failed_at FROM /* TEMPLATE: schema */endpoint AS b
    WHERE b.id = sqlc.arg('id') AND b.revision = sqlc.arg('seen')
    FOR NO KEY UPDATE
)
UPDATE /* TEMPLATE: schema */endpoint AS e SET
    failing_since = CASE
        WHEN e.failing_since IS NULL OR e.last_failed_at < sqlc.arg('now')::timestamptz - sqlc.arg('quiet')::interval
        THEN sqlc.arg('now')::timestamptz
        ELSE e.failing_since
    END,
    last_failed_at = sqlc.arg('now')::timestamptz
FROM before AS o
WHERE e.id = sqlc.arg('id') AND e.revision = sqlc.arg('seen')
RETURNING coalesce(
    e.failing_since <= sqlc.arg('now')::timestamptz - sqlc.narg('disable_after')::interval, false
)::boolean AS overdue,
coalesce(o.failing_since IS NULL OR o.last_failed_at < sqlc.arg('now')::timestamptz - sqlc.arg('quiet')::interval, false)::boolean AS started;

-- name: HoldEndpoint :exec
-- Holds the endpoint for as long as was asked, or else for base, doubled for each hold
-- since it last accepted a delivery, to at most most; or longer, if it is held so already.
UPDATE /* TEMPLATE: schema */endpoint SET
    held_until = greatest(held_until, sqlc.arg('now')::timestamptz + coalesce(
        sqlc.narg('asked')::interval,
        least(sqlc.arg('base')::interval * power(2, least(holds, 30)), sqlc.arg('most')::interval)
    )),
    holds = holds + 1
WHERE id = sqlc.arg('id') AND revision = sqlc.arg('seen');

-- name: EndpointAccepted :exec
-- Its holds start again from the shortest.
UPDATE /* TEMPLATE: schema */endpoint SET holds = 0
WHERE id = @id AND revision = @seen AND holds > 0;

-- name: DisableEndpointFor :one
-- herald's own disabling, of an endpoint still enabled and unchanged; no row otherwise.
UPDATE /* TEMPLATE: schema */endpoint SET
    state = @state, state_changed_at = @now, updated_at = @now, revision = revision + 1
WHERE id = @id AND revision = @seen AND state = 'enabled'
RETURNING *;

-- name: AbandonDelivery :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */delivery AS d SET
    status = 'failed', failure = 'abandoned', updated_at = c.now, posted_at = NULL, unrecorded = 0, faulting_since = NULL
FROM clock AS c, /* TEMPLATE: schema */message AS m
WHERE d.run_id = @run_id AND d.status = 'queued' AND m.id = d.message_id
RETURNING d.message_id, d.endpoint_id, m.tenant, m.event_type, m.test;

-- Sending a delivery again: lock order delivery, then endpoint, as a record takes them.

-- name: LockDeliveryOfTenant :one
SELECT d.id, d.status, m.test
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
WHERE d.message_id = @message_id AND d.endpoint_id = @endpoint_id AND m.tenant = @tenant
FOR UPDATE OF d;

-- name: LockFailedDeliveries :many
-- Up to max of the endpoint's failed deliveries of messages published since the time
-- given, after the message given, in message order; test messages aside.
SELECT d.id, d.message_id
FROM /* TEMPLATE: schema */delivery AS d
JOIN /* TEMPLATE: schema */message AS m ON m.id = d.message_id
WHERE d.endpoint_id = @endpoint_id AND d.status = 'failed' AND d.message_id > @after
    AND m.created_at >= @since AND NOT m.test
    AND EXISTS (SELECT FROM /* TEMPLATE: schema */endpoint AS e WHERE e.id = @endpoint_id AND e.tenant = @tenant)
ORDER BY d.message_id
LIMIT @max
FOR UPDATE OF d;

-- name: EndpointStateShared :one
-- The endpoint's state, held from deletion for the rest of the transaction, and the time.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT e.state, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */endpoint AS e, clock AS c
WHERE e.id = @id AND e.tenant = @tenant
FOR KEY SHARE OF e;

-- name: RequeueDeliveries :many
-- Starts a new run of each delivery, with a fresh schedule: due after @after, and up to
-- @spread later, so a backlog doesn't all come at once. What the old run had sent and never
-- recorded, and its faults, are its own.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */delivery AS d SET
    status = 'queued', failure = NULL, delivered_at = NULL,
    run_id = r.run_id, round_base = d.attempts,
    posted_at = NULL, unrecorded = 0, faulting_since = NULL,
    next_attempt_at = c.now + (sqlc.arg('after')::interval + random() * sqlc.arg('spread')::interval), updated_at = c.now
FROM (SELECT unnest(@ids::uuid[]) AS id, unnest(@run_ids::uuid[]) AS run_id) AS r, clock AS c
WHERE d.id = r.id
RETURNING d.run_id, d.next_attempt_at;

-- name: MissingMessages :many
-- Up to max of the tenant's messages published since the time given, after the message
-- given, in order, of a type the endpoint subscribes to, that it has no delivery of; test
-- messages aside. Each is held from deletion until the deliveries are in.
SELECT m.id
FROM /* TEMPLATE: schema */message AS m
JOIN /* TEMPLATE: schema */endpoint AS e ON e.id = @endpoint_id AND e.tenant = m.tenant
WHERE m.tenant = @tenant AND m.id > @after AND m.created_at >= @since AND NOT m.test
    AND e.event_types && ARRAY[m.event_type, '*']
    AND NOT EXISTS (
        SELECT FROM /* TEMPLATE: schema */delivery AS d WHERE d.message_id = m.id AND d.endpoint_id = e.id
    )
ORDER BY m.id
LIMIT @max
FOR KEY SHARE OF m;

-- name: InsertMissingDeliveries :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */delivery (
    id, run_id, message_id, endpoint_id, status, next_attempt_at, created_at, updated_at
)
SELECT r.id, r.run_id, r.message_id, @endpoint_id, 'queued', c.now, c.now, c.now
FROM (
    SELECT unnest(@ids::uuid[]) AS id, unnest(@run_ids::uuid[]) AS run_id, unnest(@message_ids::text[]) AS message_id
) AS r, clock AS c
ON CONFLICT (message_id, endpoint_id) DO NOTHING
RETURNING run_id;

-- name: TicketKey :one
SELECT key FROM /* TEMPLATE: schema */ticket_key;

-- name: MarkFaulting :exec
-- Starts the delivery's fault clock, if it hasn't started: from an attempt that was sent
-- and never recorded, if there is one.
UPDATE /* TEMPLATE: schema */delivery SET faulting_since = coalesce(faulting_since, posted_at, @now)
WHERE run_id = @run_id AND status = 'queued' AND attempts = @attempts;

-- name: HoldFaultClock :exec
-- Starts the delivery's fault clock again when it is released from its endpoint's hold,
-- which is no fault of herald's, if it is running: as for an attempt sent and never
-- recorded.
UPDATE /* TEMPLATE: schema */delivery SET
    faulting_since = greatest(coalesce(faulting_since, posted_at), @released::timestamptz)
WHERE run_id = @run_id AND status = 'queued' AND attempts = @attempts
    AND coalesce(faulting_since, posted_at) IS NOT NULL;

-- name: MarkPosting :execrows
-- Marks the delivery as sent before it is: if the attempt is never recorded, the next run
-- knows. An earlier attempt never recorded starts the fault clock, and counts.
UPDATE /* TEMPLATE: schema */delivery SET
    faulting_since = coalesce(faulting_since, posted_at),
    unrecorded = unrecorded + (posted_at IS NOT NULL)::integer,
    posted_at = @now
WHERE run_id = @run_id AND status = 'queued' AND attempts = @attempts;

-- name: QueuedRuns :many
SELECT run_id FROM /* TEMPLATE: schema */delivery WHERE run_id = ANY(@run_ids::uuid[]) AND status = 'queued';

-- name: EndpointByID :one
SELECT * FROM /* TEMPLATE: schema */endpoint WHERE id = @id;
