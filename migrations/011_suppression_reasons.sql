-- An address is suppressed once for each reason, so clearing one, as a complaint, leaves
-- the others in place.
ALTER TABLE /* TEMPLATE: schema */email_suppression
    DROP CONSTRAINT email_suppression_pkey,
    ADD PRIMARY KEY (address, reason);
