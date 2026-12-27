package sms

import (
	"fmt"
	"time"
)

// Outcome is what a provider's answer to a send means for the message.
type Outcome int

const (
	// Accepted is a send the provider took: whether it reaches the handset comes later, in
	// its events.
	Accepted Outcome = iota + 1
	// Deferred is a send refused for now, or one that certainly never reached the
	// provider: nothing was taken, so send it again later.
	Deferred
	// Refused is a permanent refusal of the message, such as for its sender or the
	// destination's country: sending it again won't help, and it says nothing about the
	// recipient.
	Refused
	// Rejected is a permanent refusal for the recipient's number: Cause says why.
	Rejected
	// Unknown is a send whose request may have reached the provider and whose answer
	// never came, or came as an error that doesn't say nothing was taken: it may have been,
	// and sending it again risks a duplicate.
	Unknown
	// Cancelled is a send the caller's context ended before the request was written:
	// nothing was taken, and nothing is said about the recipient or the provider. A
	// deadline that ends it so is Deferred: the provider didn't answer in time.
	Cancelled
	// Invalid is a message that can't be sent as it is: its Err wraps ErrMessage.
	Invalid
)

func (o Outcome) String() string {
	switch o {
	case Accepted:
		return "accepted"
	case Deferred:
		return "deferred"
	case Refused:
		return "refused"
	case Rejected:
		return "rejected"
	case Unknown:
		return "unknown"
	case Cancelled:
		return "cancelled"
	case Invalid:
		return "invalid"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// Cause is why a number was rejected, by a send or a later event.
type Cause int

const (
	// CauseUnknown says nothing about the number.
	CauseUnknown Cause = iota
	// CauseOptedOut is a recipient who texted STOP, or the like, to the sender: they get
	// nothing more until they text START.
	CauseOptedOut
	// CauseNumber is a number that can't take texts: one that doesn't exist, isn't in
	// service, or is a landline.
	CauseNumber
)

func (c Cause) String() string {
	switch c {
	case CauseUnknown:
		return "unknown"
	case CauseOptedOut:
		return "opted_out"
	case CauseNumber:
		return "number"
	}
	return fmt.Sprintf("Cause(%d)", int(c))
}

// Result is what came of one send.
type Result struct {
	Outcome Outcome
	// Provider says the failure is the provider's or the account's, the same for every
	// message, rather than this one's: the provider couldn't be reached, refused the
	// account's credentials or sender, or is limiting the account's rate. Send nothing
	// until it is over, counting nothing against the messages held up.
	Provider bool
	// Cause is why a Rejected number was.
	Cause Cause
	// ID is the provider's id for an accepted message, such as Twilio's SID.
	ID string
	// Status is the provider's HTTP status, 0 when none came.
	Status int
	// Code is the provider's error code, 0 when it gave none.
	Code int
	// Duration is how long the send took.
	Duration time.Duration
	// Err says why the message wasn't accepted; nil when it was.
	Err error
}
