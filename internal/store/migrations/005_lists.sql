-- The start of the endpoint's answer, as much as the Sender keeps: see webhooks.Options.KeepBody.
ALTER TABLE /* TEMPLATE: schema */attempt ADD COLUMN body bytea NOT NULL DEFAULT '';

-- An endpoint's deliveries newest first, for listing them, and of one status, for listing
-- those and recovering the failed. It covers the two indexes it replaces.
CREATE INDEX delivery_endpoint_message ON /* TEMPLATE: schema */delivery (endpoint_id, message_id);
CREATE INDEX delivery_endpoint_status_message ON /* TEMPLATE: schema */delivery (endpoint_id, status, message_id);
DROP INDEX /* TEMPLATE: schema */delivery_endpoint_status;
DROP INDEX /* TEMPLATE: schema */delivery_endpoint_failed;
