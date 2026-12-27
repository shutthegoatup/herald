-- An address suppressed on the provider's word alone, which the provider's reactivation
-- clears, and the event that tells of one.
ALTER TYPE /* TEMPLATE: schema */email_suppression_reason ADD VALUE 'provider';
ALTER TYPE /* TEMPLATE: schema */email_event_kind ADD VALUE 'reactivated';
