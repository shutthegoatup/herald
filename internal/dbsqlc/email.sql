-- name: InsertEmail :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */email (
    id, tenant, recipient, from_address, to_address, reply_to, subject, text_body, html_body,
    headers, unsubscribe, state, run_id, next_attempt_at, not_after, created_at, updated_at
)
SELECT @id, @tenant, @recipient, @from_address, @to_address, @reply_to, @subject, @text_body,
    @html_body, @headers, @unsubscribe, 'queued', @run_id, c.now, sqlc.narg('not_after'), c.now, c.now
FROM clock AS c
RETURNING created_at;

-- name: LockEmailToSend :one
-- The run's email, if it is still queued on this run, with whether its recipient is
-- suppressed and when the relay is held until. The relay row is read, not locked: a hold
-- set meanwhile only means one more send to a failing relay.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT
    m.id, m.tenant, m.recipient, m.from_address, m.to_address, m.reply_to, m.subject,
    m.text_body, m.html_body, m.headers, m.unsubscribe, m.attempts, m.next_attempt_at,
    m.sending_at, m.answer, m.not_after,
    r.held_until,
    EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */email_suppression AS s WHERE s.address = m.recipient
    ) AS suppressed,
    c.now::timestamptz AS now
FROM /* TEMPLATE: schema */email AS m
CROSS JOIN /* TEMPLATE: schema */email_relay AS r
CROSS JOIN clock AS c
WHERE m.run_id = @run_id AND m.state = 'queued'
FOR UPDATE OF m;

-- name: MarkEmailSending :exec
UPDATE /* TEMPLATE: schema */email SET sending_at = @now, updated_at = @now WHERE id = @id;

-- name: StoreEmailAnswer :exec
UPDATE /* TEMPLATE: schema */email SET answer = @answer WHERE id = @id AND sending_at = @sending_at;

-- name: LockEmailSent :one
-- The email whose send was marked at sending_at, if no other run has settled it since but
-- as unknown: a late answer is the better one.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT m.id, m.tenant, m.recipient, m.attempts, m.state, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */email AS m
CROSS JOIN clock AS c
WHERE m.id = @id AND m.sending_at = @sending_at AND m.state IN ('queued', 'unknown')
FOR UPDATE OF m;

-- name: SettleEmail :exec
-- Records a send's outcome. sending_at is cleared but for an unknown one, whose mark says a
-- send may have been accepted.
UPDATE /* TEMPLATE: schema */email SET
    state = @state::/* TEMPLATE: schema */email_state,
    failure = sqlc.narg('failure'),
    attempts = @attempts,
    next_attempt_at = @next_attempt_at,
    sending_at = CASE WHEN @state::/* TEMPLATE: schema */email_state = 'unknown' THEN sending_at END,
    answer = NULL,
    code = sqlc.narg('code'),
    status = sqlc.narg('status'),
    step = sqlc.narg('step'),
    response = sqlc.narg('response'),
    error = sqlc.narg('error'),
    accepted_at = CASE WHEN @state::/* TEMPLATE: schema */email_state = 'accepted' THEN @now::timestamptz END,
    updated_at = @now
WHERE id = @id;

-- name: ClearEmailSending :exec
-- Forgets a send that sent nothing, as one cancelled or held at the relay, so the email is
-- sent again.
UPDATE /* TEMPLATE: schema */email SET
    sending_at = NULL,
    answer = NULL,
    next_attempt_at = greatest(next_attempt_at, @next_attempt_at),
    code = sqlc.narg('code'),
    status = sqlc.narg('status'),
    step = sqlc.narg('step'),
    error = sqlc.narg('error'),
    updated_at = @now
WHERE id = @id;

-- name: SuppressEmailAddress :execrows
INSERT INTO /* TEMPLATE: schema */email_suppression (address, reason, email_id, detail, created_at)
VALUES (@address, @reason, sqlc.narg('email_id'), @detail, coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()))
ON CONFLICT (address) DO NOTHING;

-- name: UnsuppressEmailAddress :execrows
DELETE FROM /* TEMPLATE: schema */email_suppression WHERE address = @address;

-- name: EmailSuppression :one
SELECT address, reason, email_id, detail, created_at
FROM /* TEMPLATE: schema */email_suppression
WHERE address = @address;

-- name: HoldRelay :one
-- Holds the relay, unless it is held already: for base, doubled for each hold since it last
-- accepted an email, to at most most. Failures while it is held, as of sends made together,
-- don't lengthen it. Returns when it is held until, and whether this hold began a spell.
WITH old AS (
    SELECT held_until, held_since FROM /* TEMPLATE: schema */email_relay WHERE id FOR UPDATE
)
UPDATE /* TEMPLATE: schema */email_relay AS r SET
    held_until = CASE WHEN old.held_until IS NULL OR old.held_until <= sqlc.arg('now')::timestamptz
        THEN sqlc.arg('now')::timestamptz + least(sqlc.arg('base')::interval * power(2, least(r.holds, 30)), sqlc.arg('most')::interval)
        ELSE old.held_until END,
    holds = r.holds + (old.held_until IS NULL OR old.held_until <= sqlc.arg('now')::timestamptz)::integer,
    held_since = coalesce(old.held_since, sqlc.arg('now')::timestamptz),
    last_error = @last_error
FROM old
WHERE r.id
RETURNING r.held_until::timestamptz AS held_until, (old.held_since IS NULL)::boolean AS began;

-- name: RelayAccepted :execrows
-- The relay accepted an email: a spell, if there was one, ends, and its holds start again
-- from the shortest. A relay that isn't held isn't written, so accepted emails don't queue
-- on its row.
UPDATE /* TEMPLATE: schema */email_relay SET holds = 0, held_until = NULL, held_since = NULL, last_error = ''
WHERE id AND held_since IS NOT NULL;

-- name: EmailRelay :one
SELECT held_until, holds, held_since, last_error FROM /* TEMPLATE: schema */email_relay WHERE id;

-- name: GetEmail :one
SELECT id, tenant, recipient, subject, state, failure, attempts, next_attempt_at, sending_at,
    not_after, code, status, step, response, error, created_at, updated_at, accepted_at
FROM /* TEMPLATE: schema */email
WHERE tenant = @tenant AND id = @id;

-- name: QueuedEmailRuns :many
SELECT run_id FROM /* TEMPLATE: schema */email
WHERE run_id = ANY(@run_ids::uuid[]) AND state = 'queued';

-- name: AbandonEmail :one
-- Settles an email its queue gave up on: unknown if a send was marked, which may have been
-- accepted; else failed as abandoned.
UPDATE /* TEMPLATE: schema */email SET
    state = CASE WHEN sending_at IS NULL THEN 'failed' ELSE 'unknown' END::/* TEMPLATE: schema */email_state,
    failure = CASE WHEN sending_at IS NULL THEN 'abandoned' END::/* TEMPLATE: schema */email_failure,
    error = coalesce(error, @error),
    updated_at = coalesce(sqlc.narg('now')::timestamptz, statement_timestamp())
WHERE run_id = @run_id AND state = 'queued'
RETURNING id, tenant, recipient, state;

-- name: PruneEmails :execrows
DELETE FROM /* TEMPLATE: schema */email AS d
WHERE d.id IN (
    SELECT o.id FROM /* TEMPLATE: schema */email AS o
    WHERE o.created_at < coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) - sqlc.arg('retention')::interval
        AND o.state <> 'queued'
    ORDER BY o.created_at
    LIMIT @max
);
