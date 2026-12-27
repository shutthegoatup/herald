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
-- may have been accepted. A provider's id another text holds, as one a lookup took for
-- its own, isn't taken: the outcome is recorded without it.
UPDATE /* TEMPLATE: schema */sms AS s SET
    state = @state::/* TEMPLATE: schema */sms_state,
    failure = sqlc.narg('failure'),
    attempts = @attempts,
    next_attempt_at = @next_attempt_at,
    sending_at = CASE WHEN @state::/* TEMPLATE: schema */sms_state = 'unknown' THEN sending_at END,
    answer = NULL,
    provider_id = CASE WHEN EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */sms AS o WHERE o.provider_id = sqlc.narg('provider_id') AND o.id <> s.id
    ) THEN s.provider_id ELSE coalesce(sqlc.narg('provider_id'), s.provider_id) END,
    status = sqlc.narg('status'),
    code = sqlc.narg('code'),
    error = sqlc.narg('error'),
    accepted_at = CASE WHEN @state::/* TEMPLATE: schema */sms_state = 'accepted' THEN @now::timestamptz END,
    lookups = 0,
    lookup_failures = 0,
    lookup_at = sqlc.narg('lookup_at'),
    updated_at = @now
WHERE s.id = @id;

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

-- name: UnsuppressSMSNumber :one
-- Clears the number's suppressions, unless one is its opt-out: then none is cleared.
WITH s AS (
    SELECT o.reason FROM /* TEMPLATE: schema */sms_suppression AS o WHERE o.number = @number
), d AS (
    DELETE FROM /* TEMPLATE: schema */sms_suppression AS x
    WHERE x.number = @number AND NOT EXISTS (SELECT 1 FROM s WHERE s.reason = 'opted_out')
    RETURNING x.reason
)
SELECT
    EXISTS (SELECT 1 FROM s WHERE s.reason = 'opted_out') AS opted_out,
    EXISTS (SELECT 1 FROM d) AS cleared;

-- name: ClearSMSSuppression :execrows
DELETE FROM /* TEMPLATE: schema */sms_suppression WHERE number = @number AND reason = @reason;

-- name: SMSSuppressions :many
SELECT number, reason, sms_id, detail, created_at
FROM /* TEMPLATE: schema */sms_suppression
WHERE number = @number
ORDER BY created_at, reason;

-- name: InsertSMSEvent :one
-- Stores the event, unless the provider sent it before. Returns whether it is new.
WITH i AS (
    INSERT INTO /* TEMPLATE: schema */sms_event
        (id, provider, key, kind, sms_id, recipient, provider_id, status, code, detail, occurred_at, payload, run_id, received_at)
    VALUES (@id, @provider, @key, @kind, sqlc.narg('sms_id'), @recipient, sqlc.narg('provider_id'), @status,
        sqlc.narg('code'), @detail, sqlc.narg('occurred_at'), @payload, @run_id,
        coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()))
    ON CONFLICT (provider, key) DO NOTHING
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM i)::boolean AS stored;

-- name: LockSMSEvent :one
SELECT id, provider, kind, sms_id, recipient, provider_id, status, code, detail, received_at,
    coalesce(sqlc.narg('now')::timestamptz, statement_timestamp())::timestamptz AS now
FROM /* TEMPLATE: schema */sms_event
WHERE run_id = @run_id AND applied_at IS NULL
FOR UPDATE;

-- name: LockSMSForEvent :one
SELECT id, tenant, recipient, state, sending_at, accepted_at, provider_id
FROM /* TEMPLATE: schema */sms
WHERE id = @id
FOR UPDATE;

-- name: LockSMSByProviderID :one
SELECT id, tenant, recipient, state, sending_at, accepted_at, provider_id
FROM /* TEMPLATE: schema */sms
WHERE provider_id = @provider_id
FOR UPDATE;

-- name: SettleSMSByEvent :exec
UPDATE /* TEMPLATE: schema */sms SET
    state = @state::/* TEMPLATE: schema */sms_state,
    undelivered = sqlc.narg('undelivered'),
    -- An unknown text the provider has news of was accepted, under the id it names.
    provider_id = coalesce(provider_id, sqlc.narg('provider_id')),
    sending_at = NULL,
    answer = NULL,
    accepted_at = coalesce(accepted_at, @now),
    -- A final word ends the lookups; one that isn't keeps them.
    lookup_at = CASE WHEN @state::/* TEMPLATE: schema */sms_state IN ('delivered', 'undelivered') THEN NULL
        ELSE lookup_at END,
    updated_at = @now
WHERE id = @id;

-- name: ApplySMSEvent :exec
UPDATE /* TEMPLATE: schema */sms_event
SET sms_id = coalesce(sms_id, sqlc.narg('sms_id')), counts = @counts, applied_at = @now::timestamptz,
    result = @result::/* TEMPLATE: schema */sms_event_result
WHERE id = @id;

-- name: SuspectSMSNumbers :one
-- How many texts to the number, other than this one, were suspect in the window, since it
-- last had one delivered.
SELECT count(DISTINCT e.sms_id)::integer
FROM /* TEMPLATE: schema */sms_event AS e
WHERE e.recipient = @recipient AND e.kind = 'suspect_number' AND e.counts AND e.sms_id <> @sms_id
    AND e.received_at > @since
    AND e.received_at > coalesce((
        SELECT max(l.received_at) FROM /* TEMPLATE: schema */sms_event AS l
        WHERE l.recipient = @recipient AND l.kind = 'delivered' AND l.result = 'applied'
    ), '-infinity');

-- name: NewerSMSOpt :one
-- Whether the number opted the other way after this event came: opt-outs and opt-ins carry
-- no time of their own, so the order they came in stands.
SELECT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */sms_event AS v
    WHERE v.recipient = @recipient AND v.result = 'applied' AND v.kind = @kind
        AND v.received_at > @received_at
)::boolean AS newer;

-- name: QueuedSMSEventRuns :many
SELECT run_id FROM /* TEMPLATE: schema */sms_event
WHERE run_id = ANY(@runs::uuid[]) AND applied_at IS NULL;

-- name: AbandonSMSEvent :exec
UPDATE /* TEMPLATE: schema */sms_event
SET applied_at = coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()), result = 'abandoned'
WHERE run_id = @run_id AND applied_at IS NULL;

-- name: LockSMSNumber :exec
-- Holds the number for the transaction, so the events of its texts count and suppress it
-- one at a time.
SELECT pg_advisory_xact_lock(hashtextextended('herald.sms_number:' || @number::text, 0));

-- name: ListSMSEvents :many
-- The tenant's text's events, in the order they came.
SELECT v.id, v.provider, v.kind, v.recipient, v.provider_id, v.status, v.code, v.detail, v.occurred_at,
    v.payload, v.received_at, v.applied_at, v.result
FROM /* TEMPLATE: schema */sms_event AS v
JOIN /* TEMPLATE: schema */sms AS s ON s.id = v.sms_id
WHERE s.tenant = @tenant AND s.id = @id
ORDER BY v.received_at, v.id;

-- name: SMSProviderIDTaken :one
-- Whether another text holds the provider's id.
SELECT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */sms WHERE provider_id = @provider_id AND id <> @id
)::boolean AS taken;

-- name: ClaimSMSLookup :one
-- Claims the text whose lookup is longest due, moving its lookup_at to lease_until so
-- another Sweep passes it by while this one asks. The claim is the pair of lookups and
-- lookup_at it returns: whatever ends it checks both are unchanged.
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
), due AS (
    SELECT m.id FROM /* TEMPLATE: schema */sms AS m, clock AS c
    WHERE m.lookup_at <= c.now
    ORDER BY m.lookup_at
    LIMIT 1
    FOR UPDATE OF m SKIP LOCKED
)
UPDATE /* TEMPLATE: schema */sms AS s SET
    lookup_at = c.now + @lease::interval
FROM due, clock AS c
WHERE s.id = due.id
RETURNING s.id, s.recipient, s.body, s.state, s.provider_id, s.lookups, s.lookup_failures,
    s.lookup_at::timestamptz AS leased_until,
    -- An unknown text herald can't tell from another it may have sent the number within a
    -- day: a lookup's match could be the other's.
    (s.state = 'unknown' AND EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */sms AS t
        WHERE t.recipient = s.recipient AND t.body = s.body AND t.id <> s.id
            AND t.created_at BETWEEN s.created_at - interval '1 day' AND s.created_at + interval '1 day'
            AND (t.state NOT IN ('queued', 'failed') OR t.sending_at IS NOT NULL)
    ))::boolean AS ambiguous,
    coalesce(s.accepted_at, s.sending_at, s.updated_at)::timestamptz AS sent_at, c.now::timestamptz AS now;

-- name: EndSMSLookup :exec
-- Ends a claimed lookup: counts it if counted, and sets when the text is next looked up,
-- or that it isn't, unless a final word came or another Sweep took it meanwhile.
UPDATE /* TEMPLATE: schema */sms SET
    lookups = lookups + CASE WHEN @counted::boolean THEN 1 ELSE 0 END,
    lookup_failures = @failures,
    lookup_at = sqlc.narg('lookup_at')
WHERE id = @id AND state IN ('accepted', 'sent', 'unknown')
    AND lookups = @lookups AND lookup_at = sqlc.arg('leased_until')::timestamptz;

-- name: AcceptUnknownSMS :execrows
-- Settles an unknown text the provider has as accepted, under its id unless another text
-- holds that.
UPDATE /* TEMPLATE: schema */sms AS s SET
    state = 'accepted', sending_at = NULL, answer = NULL,
    provider_id = CASE WHEN NOT EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */sms AS o WHERE o.provider_id = sqlc.narg('provider_id') AND o.id <> s.id
    ) THEN sqlc.narg('provider_id') END,
    accepted_at = coalesce(accepted_at, @now), updated_at = @now
WHERE s.id = @id AND s.state = 'unknown';

-- name: PruneSMS :execrows
DELETE FROM /* TEMPLATE: schema */sms AS d
WHERE d.id IN (
    SELECT o.id FROM /* TEMPLATE: schema */sms AS o
    WHERE o.created_at < coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) - sqlc.arg('retention')::interval
        AND o.state <> 'queued'
    ORDER BY o.created_at
    LIMIT @max
);

-- name: PruneSMSEvents :execrows
DELETE FROM /* TEMPLATE: schema */sms_event AS d
WHERE d.id IN (
    SELECT o.id FROM /* TEMPLATE: schema */sms_event AS o
    WHERE o.received_at < coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) - sqlc.arg('retention')::interval
        AND o.applied_at IS NOT NULL
    ORDER BY o.received_at
    LIMIT @max
);
