-- Until when the endpoint asked, or was throttled, to be sent nothing: see Endpoint.HeldUntil.
ALTER TABLE /* TEMPLATE: schema */endpoint ADD COLUMN held_until timestamptz;
