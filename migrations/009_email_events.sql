-- A bounced email's bounce: hard, or soft, which a later delivery replaces.
CREATE TYPE /* TEMPLATE: schema */email_bounce AS ENUM ('soft', 'hard');

-- Validated apart, so the scan of existing emails doesn't hold up their sends.
ALTER TABLE /* TEMPLATE: schema */email
    ADD COLUMN bounce /* TEMPLATE: schema */email_bounce,
    ADD CONSTRAINT email_bounce_state CHECK ((state = 'bounced') = (bounce IS NOT NULL)) NOT VALID;
ALTER TABLE /* TEMPLATE: schema */email VALIDATE CONSTRAINT email_bounce_state;

-- What a provider said came of an email after accepting it. other is an event herald keeps
-- and doesn't act on, as one of a type it doesn't know.
CREATE TYPE /* TEMPLATE: schema */email_event_kind AS ENUM (
    'delivered', 'hard_bounce', 'soft_bounce', 'complaint', 'rejected', 'unsubscribed', 'other'
);

-- What applying an event did. applied changed or confirmed the email; the rest left it.
CREATE TYPE /* TEMPLATE: schema */email_event_result AS ENUM (
    'applied', 'unmatched', 'mismatched', 'unsent', 'ignored', 'abandoned'
);

-- Events as each provider sent them, stored before they are answered and applied after on
-- their own queue.
CREATE TABLE /* TEMPLATE: schema */email_event (
    id uuid PRIMARY KEY,
    provider text NOT NULL CHECK (provider <> ''),
    -- Identifies the event within the provider, so one sent again is stored once.
    key text NOT NULL CHECK (key <> ''),
    kind /* TEMPLATE: schema */email_event_kind NOT NULL,
    -- The email the provider named, if herald sent it: not a foreign key, as emails are
    -- pruned and another environment's events name emails this one never had.
    email_id uuid,
    -- The address the provider named, lower-cased.
    recipient text NOT NULL,
    status text,
    detail text NOT NULL,
    occurred_at timestamptz,
    payload bytea NOT NULL,
    run_id uuid NOT NULL,
    received_at timestamptz NOT NULL,
    applied_at timestamptz,
    result /* TEMPLATE: schema */email_event_result,
    -- A soft bounce applied that counts towards suppressing its address: not one for the
    -- sender's reputation.
    counts boolean NOT NULL DEFAULT false,
    CHECK ((applied_at IS NULL) = (result IS NULL)),
    UNIQUE (provider, key)
);

CREATE INDEX email_event_run ON /* TEMPLATE: schema */email_event (run_id) WHERE applied_at IS NULL;
-- Soft bounces are counted per address since its last delivery.
CREATE INDEX email_event_recipient ON /* TEMPLATE: schema */email_event (recipient, kind, received_at)
    WHERE counts OR (kind = 'delivered' AND result = 'applied');
CREATE INDEX email_event_received ON /* TEMPLATE: schema */email_event (received_at);
