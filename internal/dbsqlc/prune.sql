-- name: PruneCandidates :many
-- Up to max of the messages published longer than retention ago, oldest first, with no
-- delivery still queued.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT m.id
FROM /* TEMPLATE: schema */message AS m, clock AS c
WHERE m.created_at < c.now - sqlc.arg('retention')::interval
    AND NOT EXISTS (
        SELECT FROM /* TEMPLATE: schema */delivery AS d WHERE d.message_id = m.id AND d.status = 'queued'
    )
ORDER BY m.created_at, m.id
LIMIT sqlc.arg('max');

-- name: LockDeliveriesOfMessages :many
-- The messages' deliveries that no one else holds, such as a resend or a record. Lock
-- order: delivery, then message.
SELECT id FROM /* TEMPLATE: schema */delivery
WHERE message_id = ANY(@message_ids::text[])
FOR UPDATE SKIP LOCKED;

-- name: LockMessages :many
-- The messages no one else holds, such as a replay inserting a delivery of one. Held, they
-- take no new deliveries: an insert's foreign key check waits for them.
SELECT id FROM /* TEMPLATE: schema */message
WHERE id = ANY(@ids::text[])
FOR UPDATE SKIP LOCKED;

-- name: DeleteMessages :execrows
-- Deletes the messages, with their deliveries and attempts, of those whose every delivery
-- is among the locked and none is queued. A delivery not among them, held by another or
-- inserted since it was read, keeps its message.
DELETE FROM /* TEMPLATE: schema */message AS m
WHERE m.id = ANY(@ids::text[])
    AND NOT EXISTS (
        SELECT FROM /* TEMPLATE: schema */delivery AS d
        WHERE d.message_id = m.id AND (d.status = 'queued' OR NOT d.id = ANY(@locked::uuid[]))
    );
