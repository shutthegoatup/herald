-- Texts, as emails are kept, with what email learned in 008 to 016 from the start.
-- sent and delivered come from the provider's status callbacks after it accepted the text;
-- undelivered is one the carrier couldn't deliver. unknown is a text sent whose answer was
-- lost: the provider may have accepted it.
CREATE TYPE /* TEMPLATE: schema */sms_state AS ENUM (
    'queued', 'accepted', 'sent', 'delivered', 'undelivered', 'failed', 'unknown'
);

CREATE TYPE /* TEMPLATE: schema */sms_failure AS ENUM (
    'refused', 'rejected', 'suppressed', 'expired', 'exhausted', 'invalid', 'abandoned'
);

-- What a provider said came of a text, or of a number, as a recipient's STOP. other is an
-- event herald keeps and doesn't act on.
CREATE TYPE /* TEMPLATE: schema */sms_event_kind AS ENUM (
    'sent', 'delivered', 'undeliverable', 'unreachable', 'suspect_number', 'filtered',
    'opted_out', 'opted_in', 'failed', 'other'
);

CREATE TABLE /* TEMPLATE: schema */sms (
    id uuid PRIMARY KEY,
    tenant text NOT NULL CHECK (tenant <> ''),
    -- The recipient's number in E.164 form, as suppression keys it.
    recipient text NOT NULL,
    body text NOT NULL,
    state /* TEMPLATE: schema */sms_state NOT NULL,
    failure /* TEMPLATE: schema */sms_failure CHECK ((state = 'failed') = (failure IS NOT NULL)),
    -- Why the carrier couldn't deliver an undelivered text.
    undelivered /* TEMPLATE: schema */sms_event_kind
        CHECK ((state = 'undelivered') = (undelivered IS NOT NULL))
        CHECK (undelivered NOT IN ('sent', 'delivered', 'opted_in')),
    run_id uuid NOT NULL,
    -- Sends the provider answered about this text, counting towards its retries.
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    -- Set, and committed, before each send, and cleared when its outcome is recorded.
    sending_at timestamptz,
    -- The marked send's answer, kept when recording it failed.
    answer jsonb,
    not_after timestamptz,
    -- The provider's id of the text, as Twilio's SID, once it accepted it.
    provider_id text,
    -- The provider's HTTP status and its own error code.
    status integer,
    code integer,
    error text,
    lookups integer NOT NULL DEFAULT 0,
    lookup_failures integer NOT NULL DEFAULT 0,
    lookup_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    accepted_at timestamptz
);

CREATE INDEX sms_run ON /* TEMPLATE: schema */sms (run_id) WHERE state = 'queued';
CREATE INDEX sms_created ON /* TEMPLATE: schema */sms (created_at);
CREATE INDEX sms_lookup ON /* TEMPLATE: schema */sms (lookup_at) WHERE lookup_at IS NOT NULL;
-- A provider's id names one text, however a lookup matched it.
CREATE UNIQUE INDEX sms_provider_id ON /* TEMPLATE: schema */sms (provider_id) WHERE provider_id IS NOT NULL;
-- A tenant's texts, newest first.
CREATE INDEX sms_tenant_created ON /* TEMPLATE: schema */sms (tenant, created_at, id);

-- opted_out is the recipient's STOP, which only their opt-in clears: no provider lets a
-- sender lift it.
CREATE TYPE /* TEMPLATE: schema */sms_suppression_reason AS ENUM (
    'opted_out', 'undeliverable', 'suspect_number', 'manual'
);

-- Suppression is by number across every tenant, once for each reason.
CREATE TABLE /* TEMPLATE: schema */sms_suppression (
    number text NOT NULL,
    reason /* TEMPLATE: schema */sms_suppression_reason NOT NULL,
    sms_id uuid,
    detail text NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (number, reason)
);

-- The provider every text goes through, held when it can't take any: until held_until no
-- text is sent, and none is counted.
CREATE TABLE /* TEMPLATE: schema */sms_provider (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    held_until timestamptz,
    holds integer NOT NULL DEFAULT 0,
    held_since timestamptz,
    last_error text NOT NULL DEFAULT ''
);

INSERT INTO /* TEMPLATE: schema */sms_provider DEFAULT VALUES;

CREATE TYPE /* TEMPLATE: schema */sms_event_result AS ENUM (
    'applied', 'unmatched', 'mismatched', 'unsent', 'ignored', 'abandoned'
);

CREATE TABLE /* TEMPLATE: schema */sms_event (
    id uuid PRIMARY KEY,
    provider text NOT NULL CHECK (provider <> ''),
    key text NOT NULL CHECK (key <> ''),
    kind /* TEMPLATE: schema */sms_event_kind NOT NULL,
    -- The text the provider named, if herald sent it; not a foreign key, as texts are pruned.
    sms_id uuid,
    -- The number the event is of: the recipient of a status, the sender of an inbound text.
    recipient text NOT NULL,
    -- The provider's id of the text, which settles an unknown one, and its own word for the
    -- status, as Twilio's undelivered or failed.
    provider_id text,
    status text NOT NULL,
    code integer,
    detail text NOT NULL,
    -- When the provider says it happened, if it says; Twilio's callbacks don't.
    occurred_at timestamptz,
    payload bytea NOT NULL,
    run_id uuid NOT NULL,
    received_at timestamptz NOT NULL,
    applied_at timestamptz,
    result /* TEMPLATE: schema */sms_event_result,
    -- A suspect number applied that counts towards suppressing it.
    counts boolean NOT NULL DEFAULT false,
    CHECK ((applied_at IS NULL) = (result IS NULL)),
    UNIQUE (provider, key)
);

CREATE INDEX sms_event_run ON /* TEMPLATE: schema */sms_event (run_id) WHERE applied_at IS NULL;
CREATE INDEX sms_event_recipient ON /* TEMPLATE: schema */sms_event (recipient, kind, received_at)
    WHERE counts OR (kind = 'delivered' AND result = 'applied');
CREATE INDEX sms_event_received ON /* TEMPLATE: schema */sms_event (received_at);
-- A number's opt-outs and opt-ins in order, so one applied late doesn't undo a newer one.
CREATE INDEX sms_event_opt ON /* TEMPLATE: schema */sms_event (recipient, received_at)
    WHERE result = 'applied' AND kind IN ('opted_out', 'opted_in');
CREATE INDEX sms_event_sms ON /* TEMPLATE: schema */sms_event (sms_id, received_at) WHERE sms_id IS NOT NULL;
