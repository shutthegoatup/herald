package herald

import "errors"

var (
	// ErrNotFound is what was asked for, an endpoint, a message or its delivery, an email,
	// its events or an address's suppression, that doesn't exist, or belongs to another
	// tenant.
	ErrNotFound = errors.New("herald: not found")

	// ErrSchemaVersion reports a database schema newer than this version of herald.
	ErrSchemaVersion = errors.New("herald: the schema is newer than this version of herald")

	// ErrInvalidID is text that isn't an id.
	ErrInvalidID = errors.New("herald: invalid id")

	ErrInvalidTenant      = errors.New("herald: the tenant must be 1 to 255 bytes of UTF-8, without NUL")
	ErrInvalidURL         = errors.New("herald: the endpoint URL is not allowed")
	ErrInvalidDescription = errors.New("herald: the description must be at most 1024 bytes of UTF-8, without NUL")
	ErrInvalidEventTypes  = errors.New(`herald: event types must be 1 to 100 names of [A-Za-z0-9._:-], or "*" alone`)
	ErrInvalidLimit       = errors.New("herald: the limit must be between 0 and 500")
	ErrInvalidEventType   = errors.New("herald: a message's event type must be a name of [A-Za-z0-9._:-]")

	// ErrDeliveryQueued is a delivery that can't be sent again: it hasn't ended.
	ErrDeliveryQueued = errors.New("herald: the delivery is still queued")

	// ErrEndpointNotEnabled is an endpoint that must be enabled first.
	ErrEndpointNotEnabled = errors.New("herald: the endpoint is not enabled")
)
