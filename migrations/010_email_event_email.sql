-- An email's events, as Mailer.EmailEvents lists them.
CREATE INDEX email_event_email ON /* TEMPLATE: schema */email_event (email_id, received_at) WHERE email_id IS NOT NULL;
