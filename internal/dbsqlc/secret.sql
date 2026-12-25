-- name: InsertSecret :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */endpoint_secret (id, endpoint_id, sealed, created_at)
SELECT @id, @endpoint_id, @sealed, c.now
FROM clock AS c;

-- name: RetireCurrentSecret :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */endpoint_secret AS s SET expires_at = c.now + @overlap::interval
FROM clock AS c
WHERE s.endpoint_id = @endpoint_id AND s.expires_at IS NULL;

-- name: PruneSecrets :exec
-- Drops expired secrets, and beyond keep the live ones that would expire first, so frequent
-- rotation can't grow the signature header without bound. Ranking by expiry, not creation,
-- keeps the current secret even if a clock stepped back between rotations.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
kept AS (
    SELECT s.id FROM /* TEMPLATE: schema */endpoint_secret AS s, clock AS c
    WHERE s.endpoint_id = @endpoint_id AND (s.expires_at IS NULL OR s.expires_at > c.now)
    ORDER BY s.expires_at DESC NULLS FIRST, s.id DESC
    LIMIT @keep
)
DELETE FROM /* TEMPLATE: schema */endpoint_secret AS s
WHERE s.endpoint_id = @endpoint_id AND s.id NOT IN (SELECT id FROM kept);

-- name: LiveSecrets :many
-- The current secret first, then by when each stops signing.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT s.sealed FROM /* TEMPLATE: schema */endpoint_secret AS s, clock AS c
WHERE s.endpoint_id = @endpoint_id AND (s.expires_at IS NULL OR s.expires_at > c.now)
ORDER BY s.expires_at DESC NULLS FIRST, s.id DESC;
