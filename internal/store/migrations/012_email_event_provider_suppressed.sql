-- Whether the provider stopped sending to the recipient on this event, as Postmark says of
-- a bounce whose address it deactivated.
ALTER TABLE /* TEMPLATE: schema */email_event ADD COLUMN provider_suppressed boolean NOT NULL DEFAULT false;
