-- When Sweep next asks the provider what came of an email accepted or unknown with no
-- outcome yet, how often it has asked, and how many asks in a row have failed.
ALTER TABLE /* TEMPLATE: schema */email
    ADD COLUMN lookups integer NOT NULL DEFAULT 0,
    ADD COLUMN lookup_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN lookup_at timestamptz;
