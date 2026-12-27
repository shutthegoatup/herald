-- delivered, bounced and complained come from the relay's events, after it accepted the
-- email. unknown is an email sent whose answer was lost: it may have been accepted.
CREATE TYPE /* TEMPLATE: schema */email_state AS ENUM (
    'queued', 'accepted', 'delivered', 'bounced', 'complained', 'failed', 'unknown'
);

CREATE TYPE /* TEMPLATE: schema */email_failure AS ENUM (
    'refused', 'rejected', 'suppressed', 'expired', 'exhausted', 'invalid', 'abandoned'
);

CREATE TABLE /* TEMPLATE: schema */email (
    id uuid PRIMARY KEY,
    tenant text NOT NULL CHECK (tenant <> ''),
    -- The one recipient's address, lower-cased, as suppression keys it.
    recipient text NOT NULL,
    from_address text NOT NULL,
    to_address text NOT NULL,
    reply_to text NOT NULL,
    subject text NOT NULL,
    text_body text NOT NULL,
    html_body text NOT NULL,
    headers jsonb NOT NULL,
    unsubscribe text NOT NULL,
    state /* TEMPLATE: schema */email_state NOT NULL,
    failure /* TEMPLATE: schema */email_failure CHECK ((state = 'failed') = (failure IS NOT NULL)),
    run_id uuid NOT NULL,
    -- Sends the relay answered about this email, counting towards its retries.
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    -- Set, and committed, before each send, and cleared when its outcome is recorded: a run
    -- that finds it set with no outcome knows a send may have been accepted.
    sending_at timestamptz,
    -- The marked send's answer, kept when recording it failed, as on a hook's error: the
    -- next run records it again rather than taking the send for lost.
    answer jsonb,
    not_after timestamptz,
    code integer,
    status text,
    step text,
    response text,
    error text,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    accepted_at timestamptz
);

CREATE INDEX email_run ON /* TEMPLATE: schema */email (run_id) WHERE state = 'queued';
CREATE INDEX email_created ON /* TEMPLATE: schema */email (created_at);

CREATE TYPE /* TEMPLATE: schema */email_suppression_reason AS ENUM (
    'hard_bounce', 'complaint', 'soft_bounces', 'rejected', 'manual'
);

-- Suppression is by address across every tenant: a mailbox that is gone, or whose owner
-- complained, is so whoever sends to it.
CREATE TABLE /* TEMPLATE: schema */email_suppression (
    address text PRIMARY KEY,
    reason /* TEMPLATE: schema */email_suppression_reason NOT NULL,
    email_id uuid,
    detail text NOT NULL,
    created_at timestamptz NOT NULL
);

-- The relay every email goes through, held when it can't be reached, secured or logged
-- in to: until held_until no email is sent, and none is counted. held_since is when the
-- spell began, cleared when the relay next accepts an email.
CREATE TABLE /* TEMPLATE: schema */email_relay (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    held_until timestamptz,
    holds integer NOT NULL DEFAULT 0,
    held_since timestamptz,
    last_error text NOT NULL DEFAULT ''
);

INSERT INTO /* TEMPLATE: schema */email_relay DEFAULT VALUES;
