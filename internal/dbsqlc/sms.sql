-- name: InsertSMS :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */sms (
    id, tenant, recipient, body, state, run_id, next_attempt_at, not_after, created_at, updated_at
)
SELECT @id, @tenant, @recipient, @body, 'queued', @run_id, c.now, sqlc.narg('not_after'), c.now, c.now
FROM clock AS c;

-- name: LockSMSToSend :one
-- The run's text, if it is still queued on this run, with whether its recipient is
-- suppressed and when the provider is held until, read and not locked.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT
    m.id, m.tenant, m.recipient, m.body, m.attempts, m.next_attempt_at, m.sending_at, m.answer,
    m.not_after,
    p.held_until,
    EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */sms_suppression AS s WHERE s.number = m.recipient
    ) AS suppressed,
    c.now::timestamptz AS now
FROM /* TEMPLATE: schema */sms AS m
CROSS JOIN /* TEMPLATE: schema */sms_provider AS p
CROSS JOIN clock AS c
WHERE m.run_id = @run_id AND m.state = 'queued'
FOR UPDATE OF m;

-- name: MarkSMSSending :exec
UPDATE /* TEMPLATE: schema */sms SET sending_at = @now, updated_at = @now WHERE id = @id;

-- name: StoreSMSAnswer :exec
UPDATE /* TEMPLATE: schema */sms SET answer = @answer WHERE id = @id AND sending_at = @sending_at;

-- name: LockSMSSent :one
-- The text whose send was marked at sending_at, if no other run has settled it since but
-- as unknown: a late answer is the better one.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT m.id, m.tenant, m.recipient, m.attempts, m.state, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */sms AS m
CROSS JOIN clock AS c
WHERE m.id = @id AND m.sending_at = @sending_at AND m.state IN ('queued', 'unknown')
FOR UPDATE OF m;

-- name: SettleSMS :exec
-- Records a send's outcome. sending_at is kept for an unknown one, whose mark says a send
-- may have been accepted.
UPDATE /* TEMPLATE: schema */sms SET
    state = @state::/* TEMPLATE: schema */sms_state,
    failure = sqlc.narg('failure'),
    attempts = @attempts,
    next_attempt_at = @next_attempt_at,
    sending_at = CASE WHEN @state::/* TEMPLATE: schema */sms_state = 'unknown' THEN sending_at END,
    answer = NULL,
    provider_id = coalesce(sqlc.narg('provider_id'), provider_id),
    status = sqlc.narg('status'),
    code = sqlc.narg('code'),
    error = sqlc.narg('error'),
    accepted_at = CASE WHEN @state::/* TEMPLATE: schema */sms_state = 'accepted' THEN @now::timestamptz END,
    lookups = 0,
    lookup_failures = 0,
    lookup_at = sqlc.narg('lookup_at'),
    updated_at = @now
WHERE id = @id;

-- name: ClearSMSSending :exec
-- Forgets a send that sent nothing, as one cancelled or held at the provider, so the text is
-- sent again.
UPDATE /* TEMPLATE: schema */sms SET
    sending_at = NULL,
    answer = NULL,
    next_attempt_at = greatest(next_attempt_at, @next_attempt_at),
    status = sqlc.narg('status'),
    code = sqlc.narg('code'),
    error = sqlc.narg('error'),
    updated_at = @now
WHERE id = @id;

-- name: SuppressSMSNumber :execrows
-- Suppresses the number for the reason, unless it already is for that reason.
INSERT INTO /* TEMPLATE: schema */sms_suppression (number, reason, sms_id, detail, created_at)
VALUES (@number, @reason, sqlc.narg('sms_id'), @detail, coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()))
ON CONFLICT (number, reason) DO NOTHING;

-- name: HoldSMSProvider :one
-- Holds the provider, unless it is held already: for base, doubled for each hold since it
-- last accepted a text, to at most most. Returns when it is held until, and whether this
-- hold began a spell.
WITH old AS (
    SELECT held_until, held_since FROM /* TEMPLATE: schema */sms_provider WHERE id FOR UPDATE
)
UPDATE /* TEMPLATE: schema */sms_provider AS r SET
    held_until = CASE WHEN old.held_until IS NULL OR old.held_until <= sqlc.arg('now')::timestamptz
        THEN sqlc.arg('now')::timestamptz + least(sqlc.arg('base')::interval * power(2, least(r.holds, 30)), sqlc.arg('most')::interval)
        ELSE old.held_until END,
    holds = r.holds + (old.held_until IS NULL OR old.held_until <= sqlc.arg('now')::timestamptz)::integer,
    held_since = coalesce(old.held_since, sqlc.arg('now')::timestamptz),
    last_error = @last_error
FROM old
WHERE r.id
RETURNING r.held_until::timestamptz AS held_until, (old.held_since IS NULL)::boolean AS began;

-- name: SMSProviderAccepted :many
-- The provider accepted a text: a spell, if there was one, ends and is returned as it was.
WITH old AS (
    SELECT held_until, held_since, holds, last_error FROM /* TEMPLATE: schema */sms_provider
    WHERE id AND held_since IS NOT NULL
    FOR UPDATE
)
UPDATE /* TEMPLATE: schema */sms_provider AS r SET holds = 0, held_until = NULL, held_since = NULL, last_error = ''
FROM old
WHERE r.id
RETURNING old.held_until, old.held_since, old.holds, old.last_error;

-- name: SMSProviderState :one
SELECT held_until, holds, held_since, last_error FROM /* TEMPLATE: schema */sms_provider WHERE id;

-- name: GetSMS :one
SELECT id, tenant, recipient, state, failure, undelivered, attempts, next_attempt_at, sending_at,
    not_after, provider_id, status, code, error, created_at, updated_at, accepted_at
FROM /* TEMPLATE: schema */sms
WHERE tenant = @tenant AND id = @id;

-- name: QueuedSMSRuns :many
SELECT run_id FROM /* TEMPLATE: schema */sms
WHERE run_id = ANY(@run_ids::uuid[]) AND state = 'queued';

-- name: AbandonSMS :one
-- Settles a text its queue gave up on: unknown if a send was marked; else failed as
-- abandoned.
UPDATE /* TEMPLATE: schema */sms SET
    state = CASE WHEN sending_at IS NULL THEN 'failed' ELSE 'unknown' END::/* TEMPLATE: schema */sms_state,
    failure = CASE WHEN sending_at IS NULL THEN 'abandoned' END::/* TEMPLATE: schema */sms_failure,
    error = coalesce(error, @error),
    lookup_at = CASE WHEN sending_at IS NOT NULL
        THEN coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) + @lookup_after::interval END,
    updated_at = coalesce(sqlc.narg('now')::timestamptz, statement_timestamp())
WHERE run_id = @run_id AND state = 'queued'
RETURNING id, tenant, recipient, state;
