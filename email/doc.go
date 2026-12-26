// Package email sends one email at a time over SMTP, through a relay such as smtp2go or
// Postmark, and says what the relay's answer means: accepted, refused for now or for good,
// the recipient refused, or unknown, when the connection was lost after the message was
// sent and before the relay said whether it took it.
//
// An unknown outcome is the one to be careful with. The relay may have accepted the
// message, and a person can't drop a duplicate as a webhook consumer does, so sending it
// again risks a second email. [Outcome] tells the cases apart, by the SMTP reply code and
// the step that failed (RFC 5321 §4.2, §6.1), rather than by whether an error looks
// temporary.
//
// [ParseStatus] reads an RFC 3463 enhanced status code, and [Status.Cause] says what it
// means for the address: a mailbox that doesn't exist, one that is full, a block for the
// sender's reputation or authentication, or a fault in the message itself.
//
// The package keeps no state. Storing messages, outcomes and suppressions is the caller's.
package email
