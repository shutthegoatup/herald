-- Apart from 015, so building it holds the lock that only stops writes, not reads.
CREATE INDEX email_lookup ON /* TEMPLATE: schema */email (lookup_at) WHERE lookup_at IS NOT NULL;
