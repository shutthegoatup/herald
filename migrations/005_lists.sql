-- The start of the endpoint's answer, as much as the Sender keeps: see webhooks.Options.KeepBody.
ALTER TABLE /* TEMPLATE: schema */attempt ADD COLUMN body bytea NOT NULL DEFAULT '';

-- An endpoint's deliveries newest first, for listing them.
CREATE INDEX delivery_endpoint_message ON /* TEMPLATE: schema */delivery (endpoint_id, message_id);
