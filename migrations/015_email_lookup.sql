-- When Sweep next asks the provider what came of an email accepted or unknown with no
-- outcome yet, and how often it has asked.
ALTER TABLE /* TEMPLATE: schema */email
    ADD COLUMN lookups integer NOT NULL DEFAULT 0,
    ADD COLUMN lookup_at timestamptz;
CREATE INDEX email_lookup ON /* TEMPLATE: schema */email (lookup_at) WHERE lookup_at IS NOT NULL;
