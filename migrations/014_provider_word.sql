-- The provider's say of an address, as NewerProviderWord reads it.
CREATE INDEX email_event_provider_word ON /* TEMPLATE: schema */email_event (recipient, occurred_at)
    WHERE result = 'applied' AND (provider_suppressed OR kind = 'reactivated');
