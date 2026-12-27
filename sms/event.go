package sms

// EventKind is what a provider's event says came of a message, or of a number.
type EventKind string

const (
	// EventSent is a message the provider handed to the carrier. Some carriers send no
	// receipt, so it may be the last word on a message that was delivered.
	EventSent EventKind = "sent"
	// EventDelivered is a message the carrier says reached the handset.
	EventDelivered EventKind = "delivered"
	// EventUndeliverable is a message to a number that can't take texts: one that isn't
	// valid, or isn't a mobile. The number is suppressed.
	EventUndeliverable EventKind = "undeliverable"
	// EventUnreachable is a message the handset couldn't be reached for, as when it is off
	// or out of coverage, and which the carrier gave up on: the number may take the next.
	EventUnreachable EventKind = "unreachable"
	// EventSuspectNumber is a message whose number may not take texts: the carrier didn't
	// know it, or couldn't be reached, as for a landline, which may be passing or the
	// sender's. Three to the number within a week, with none delivered since, suppress it.
	EventSuspectNumber EventKind = "suspect_number"
	// EventFiltered is a message the carrier blocked as spam or for the sender's
	// registration: the sender's problem, not the number's.
	EventFiltered EventKind = "filtered"
	// EventOptedOut is a recipient who texted STOP, or the like: the number is suppressed
	// until EventOptedIn.
	EventOptedOut EventKind = "opted_out"
	// EventOptedIn is a recipient who texted START, or the like, after opting out.
	EventOptedIn EventKind = "opted_in"
	// EventFailed is a message that failed for any other reason.
	EventFailed EventKind = "failed"
	// EventOther is anything else the provider sent, kept and acted on by nothing.
	EventOther EventKind = "other"
)
