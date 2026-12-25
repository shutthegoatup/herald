-- The key that authenticates the tickets Prepare hands a worker, so Record trusts only
-- those. One row, shared by every client on the schema, made from the server's own
-- randomness: two version 4 UUIDs, 244 random bits.
CREATE TABLE /* TEMPLATE: schema */ticket_key (
    one boolean PRIMARY KEY DEFAULT true CHECK (one),
    key bytea NOT NULL CHECK (length(key) = 32)
);

INSERT INTO /* TEMPLATE: schema */ticket_key (key)
SELECT decode(replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', ''), 'hex');

-- The application's Hooks.StillWanted said the message was no longer wanted. Migrate runs
-- every pending migration in one transaction, where a new enum value can't be used yet, so
-- no later migration may use it.
ALTER TYPE /* TEMPLATE: schema */delivery_failure ADD VALUE 'unwanted';
