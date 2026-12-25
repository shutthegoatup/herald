-- run_id names the delivery's current run in its queue. Sending a delivery again gives it
-- a new one, so a run left over from before (re-run after a lost lease, or given up on
-- late) finds nothing to act on.
-- round_base is the attempts made before the current run of retries began: a delivery
-- sent again starts the schedule afresh, its attempts numbered on.
ALTER TABLE /* TEMPLATE: schema */delivery
    ADD COLUMN run_id uuid,
    ADD COLUMN round_base integer NOT NULL DEFAULT 0 CHECK (round_base >= 0);

UPDATE /* TEMPLATE: schema */delivery SET run_id = id;

ALTER TABLE /* TEMPLATE: schema */delivery
    ALTER COLUMN run_id SET NOT NULL,
    ADD CHECK (round_base <= attempts);

CREATE UNIQUE INDEX delivery_run ON /* TEMPLATE: schema */delivery (run_id);

-- An endpoint's failed deliveries in message order, for recovering them in batches.
CREATE INDEX delivery_endpoint_failed ON /* TEMPLATE: schema */delivery (endpoint_id, message_id)
    WHERE status = 'failed';

-- A test message goes to one endpoint, whatever its state or subscriptions, once: it
-- never retries, counts against the endpoint, or is recovered or replayed.
ALTER TABLE /* TEMPLATE: schema */message ADD COLUMN test boolean NOT NULL DEFAULT false;

-- A tenant's messages in id order, which is the order they were published in, for
-- replaying them in batches.
CREATE INDEX message_tenant_id ON /* TEMPLATE: schema */message (tenant, id);
