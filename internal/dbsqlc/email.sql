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
    -- An email settled accepted or unknown starts its lookups again.
    lookups = 0,
    lookup_failures = 0,
    lookup_at = sqlc.narg('lookup_at'),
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
-- Suppresses the address for the reason, unless it already is for that reason.
INSERT INTO /* TEMPLATE: schema */email_suppression (address, reason, email_id, detail, created_at)
VALUES (@address, @reason, sqlc.narg('email_id'), @detail, coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()))
ON CONFLICT (address, reason) DO NOTHING;

-- name: UnsuppressEmailAddress :one
-- Clears the address's suppressions, unless one is for a complaint: then none is cleared.
WITH s AS (
    SELECT o.reason FROM /* TEMPLATE: schema */email_suppression AS o WHERE o.address = @address
), d AS (
    DELETE FROM /* TEMPLATE: schema */email_suppression AS x
    WHERE x.address = @address AND NOT EXISTS (SELECT 1 FROM s WHERE s.reason = 'complaint')
    RETURNING x.reason
)
SELECT
    EXISTS (SELECT 1 FROM s WHERE s.reason = 'complaint') AS complained,
    EXISTS (SELECT 1 FROM d) AS cleared;

-- name: ClearEmailComplaint :execrows
DELETE FROM /* TEMPLATE: schema */email_suppression WHERE address = @address AND reason = 'complaint';

-- name: ClearSoftBounceSuppression :exec
DELETE FROM /* TEMPLATE: schema */email_suppression WHERE address = @address AND reason = 'soft_bounces';

-- name: EmailSuppressions :many
SELECT address, reason, email_id, detail, created_at
FROM /* TEMPLATE: schema */email_suppression
WHERE address = @address
ORDER BY created_at, reason;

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

-- name: RelayAccepted :many
-- The relay accepted an email: a spell, if there was one, ends, and its holds start again
-- from the shortest. It returns the spell as it was. A relay that isn't held isn't written,
-- so accepted emails don't queue on its row.
WITH old AS (
    SELECT held_until, held_since, holds, last_error FROM /* TEMPLATE: schema */email_relay
    WHERE id AND held_since IS NOT NULL
    FOR UPDATE
)
UPDATE /* TEMPLATE: schema */email_relay AS r SET holds = 0, held_until = NULL, held_since = NULL, last_error = ''
FROM old
WHERE r.id
RETURNING old.held_until, old.held_since, old.holds, old.last_error;

-- name: EmailRelay :one
SELECT held_until, holds, held_since, last_error FROM /* TEMPLATE: schema */email_relay WHERE id;

-- name: GetEmail :one
SELECT id, tenant, recipient, subject, state, failure, bounce, attempts, next_attempt_at, sending_at,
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
    -- An unknown one is looked up after @lookup_after, as any other is.
    lookup_at = CASE WHEN sending_at IS NOT NULL
        THEN coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) + @lookup_after::interval END,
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

-- name: InsertEmailEvent :one
-- Stores the event, unless the provider sent it before. Returns whether it is new.
WITH i AS (
    INSERT INTO /* TEMPLATE: schema */email_event
        (id, provider, key, kind, email_id, recipient, status, detail, occurred_at, payload, run_id, received_at, provider_suppressed)
    VALUES (@id, @provider, @key, @kind, sqlc.narg('email_id'), @recipient, sqlc.narg('status'), @detail,
        sqlc.narg('occurred_at'), @payload, @run_id, coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()), @provider_suppressed)
    ON CONFLICT (provider, key) DO NOTHING
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM i)::boolean AS stored;

-- name: LockEmailEvent :one
SELECT id, provider, kind, email_id, recipient, status, detail, occurred_at, received_at, provider_suppressed,
    coalesce(sqlc.narg('now')::timestamptz, statement_timestamp())::timestamptz AS now
FROM /* TEMPLATE: schema */email_event
WHERE run_id = @run_id AND applied_at IS NULL
FOR UPDATE;

-- name: LockEmailForEvent :one
SELECT id, tenant, recipient, state, bounce, sending_at, accepted_at
FROM /* TEMPLATE: schema */email
WHERE id = @id
FOR UPDATE;

-- name: SettleEmailByEvent :exec
UPDATE /* TEMPLATE: schema */email SET
    state = @state::/* TEMPLATE: schema */email_state,
    bounce = sqlc.narg('bounce'),
    failure = sqlc.narg('failure'),
    sending_at = NULL,
    answer = NULL,
    -- An unknown email the relay has news of was accepted.
    accepted_at = coalesce(accepted_at, @now),
    -- An outcome ends the lookups.
    lookup_at = NULL,
    updated_at = @now
WHERE id = @id;

-- name: ApplyEmailEvent :exec
-- Records what applying the event did, and its kind as applied: a hard bounce of a full
-- mailbox is applied, and counted, as soft.
UPDATE /* TEMPLATE: schema */email_event
SET kind = @kind, counts = @counts, applied_at = @now::timestamptz, result = @result::/* TEMPLATE: schema */email_event_result
WHERE id = @id;

-- name: SoftBouncedEmails :one
-- How many emails to the address, other than this one, soft-bounced in the window, since
-- it last had one delivered.
SELECT count(DISTINCT e.email_id)::integer
FROM /* TEMPLATE: schema */email_event AS e
WHERE e.recipient = @recipient AND e.kind = 'soft_bounce' AND e.counts AND e.email_id <> @email_id
    AND e.received_at > @since
    AND e.received_at > coalesce((
        SELECT max(l.received_at) FROM /* TEMPLATE: schema */email_event AS l
        WHERE l.recipient = @recipient AND l.kind = 'delivered' AND l.result = 'applied'
    ), '-infinity');

-- name: QueuedEmailEventRuns :many
SELECT run_id FROM /* TEMPLATE: schema */email_event
WHERE run_id = ANY(@runs::uuid[]) AND applied_at IS NULL;

-- name: AbandonEmailEvent :exec
UPDATE /* TEMPLATE: schema */email_event
SET applied_at = coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()), result = 'abandoned'
WHERE run_id = @run_id AND applied_at IS NULL;

-- name: GetEmailEvent :one
SELECT id, provider, key, kind, email_id, recipient, status, detail, occurred_at, payload,
    received_at, applied_at, result
FROM /* TEMPLATE: schema */email_event
WHERE id = @id;

-- name: PruneEmailEvents :execrows
DELETE FROM /* TEMPLATE: schema */email_event AS d
WHERE d.id IN (
    SELECT o.id FROM /* TEMPLATE: schema */email_event AS o
    WHERE o.received_at < coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) - sqlc.arg('retention')::interval
        AND o.applied_at IS NOT NULL
    ORDER BY o.received_at
    LIMIT @max
);

-- name: LockEmailAddress :exec
-- Holds the address for the transaction, so the events of its emails count and suppress
-- it one at a time.
SELECT pg_advisory_xact_lock(hashtextextended('herald.email_address:' || @address::text, 0));

-- name: ListEmailEvents :many
-- The tenant's email's events, in the order they came.
SELECT v.id, v.provider, v.kind, v.recipient, v.status, v.detail, v.occurred_at, v.payload,
    v.received_at, v.applied_at, v.result, v.provider_suppressed
FROM /* TEMPLATE: schema */email_event AS v
JOIN /* TEMPLATE: schema */email AS e ON e.id = v.email_id
WHERE e.tenant = @tenant AND e.id = @id
ORDER BY v.received_at, v.id;

-- name: ClearProviderSuppression :execrows
DELETE FROM /* TEMPLATE: schema */email_suppression WHERE address = @address AND reason = 'provider';

-- name: NewerReactivation :one
-- Whether the provider reactivated the address since it stopped sending to it. Its
-- webhooks come out of order, and its own clock orders them.
SELECT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */email_event AS v
    WHERE v.recipient = @recipient AND v.provider = @provider AND v.result = 'applied'
        AND v.kind = 'reactivated' AND v.occurred_at > @occurred_at
)::boolean AS newer;

-- name: NewerProviderSuppression :one
-- Whether the provider stopped sending to the address since it reactivated it.
SELECT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */email_event AS v
    WHERE v.recipient = @recipient AND v.provider = @provider AND v.result = 'applied'
        AND v.provider_suppressed AND v.occurred_at > @occurred_at
)::boolean AS newer;

-- name: ClaimEmailLookup :one
-- Claims the email whose lookup is longest due, moving its lookup_at to lease_until so
-- another Sweep passes it by while this one asks. The claim is the pair of lookups and
-- lookup_at it returns: whatever ends it checks both are unchanged.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
), due AS (
    SELECT m.id FROM /* TEMPLATE: schema */email AS m, clock AS c
    WHERE m.lookup_at <= c.now
    ORDER BY m.lookup_at
    LIMIT 1
    FOR UPDATE OF m SKIP LOCKED
)
UPDATE /* TEMPLATE: schema */email AS e SET
    lookup_at = c.now + @lease::interval
FROM due, clock AS c
WHERE e.id = due.id
RETURNING e.id, e.recipient, e.state, e.lookups, e.lookup_failures, e.lookup_at::timestamptz AS leased_until,
    coalesce(e.accepted_at, e.sending_at, e.updated_at)::timestamptz AS sent_at, c.now::timestamptz AS now;

-- name: EndEmailLookup :exec
-- Ends a claimed lookup: counts it if counted, and sets when the email is next looked up,
-- or that it isn't, unless an outcome came or another Sweep took it meanwhile.
UPDATE /* TEMPLATE: schema */email SET
    lookups = lookups + CASE WHEN @counted::boolean THEN 1 ELSE 0 END,
    lookup_failures = @failures,
    lookup_at = sqlc.narg('lookup_at')
WHERE id = @id AND state IN ('accepted', 'unknown')
    AND lookups = @lookups AND lookup_at = sqlc.arg('leased_until')::timestamptz;

-- name: AcceptUnknownEmail :execrows
-- Settles an unknown email the provider has as accepted.
UPDATE /* TEMPLATE: schema */email SET
    state = 'accepted', sending_at = NULL, answer = NULL,
    accepted_at = coalesce(accepted_at, @now), updated_at = @now
WHERE id = @id AND state = 'unknown';
