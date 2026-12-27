-- Until when the endpoint asked, or was throttled, to be sent nothing, and how many times
-- it has been held since it last accepted a delivery: see Endpoint.HeldUntil.
ALTER TABLE /* TEMPLATE: schema */endpoint
    ADD COLUMN held_until timestamptz,
    ADD COLUMN holds integer NOT NULL DEFAULT 0;
