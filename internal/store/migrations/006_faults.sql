-- When the latest attempt was sent, until it is recorded, how many before it went
-- unrecorded, and when herald's own faults began holding the delivery up, until an attempt
-- is recorded: see Config.FaultLimit.
ALTER TABLE /* TEMPLATE: schema */delivery
    ADD COLUMN posted_at timestamptz,
    ADD COLUMN unrecorded integer NOT NULL DEFAULT 0,
    ADD COLUMN faulting_since timestamptz;
