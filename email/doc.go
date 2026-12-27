// Package email sends email, one recipient each, through an SMTP relay such as smtp2go or
// Postmark. A [Sender] sends one and keeps no state; a [Mailer] stores emails on Postgres and
// sends them on the application's queue workers.
//
// # Sending
//
// [Sender.Send] says what the relay's answer means: accepted, refused for now or for good,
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
// # Storing
//
// A [Mailer] stores emails in herald's schema and sends them on a queue of its own. Each
// send is marked, and the mark committed, before the relay is asked, so an email is sent at
// most once whatever crashes: one whose answer was lost is unknown, and never sent again
// by herald. An address the relay refuses for good is suppressed, for every tenant. A
// relay that can't be reached, secured or logged in to is held, and every email waits for
// it, uncounted; the application hears once through MailerHooks.OnProviderHeld. A worker
// told to stop lets a send under way finish, for MailerConfig.ShutdownGrace, and records
// it; a send not yet begun waits for the next worker.
//
// What the relay says after accepting an email comes as an [Event], read from its callback
// by a provider's package, [github.com/shutthegoatup/herald/smtp2go] or
// [github.com/shutthegoatup/herald/postmark]. [Mailer.RecordEvent] stores each once, and the
// workers of MailerConfig.EventQueue apply it, through [Mailer.EventApplier]: the email moves
// only towards its worst outcome, the address is suppressed as the event says, and
// MailerHooks.OnEventApplied is told. An address is suppressed once for each reason, and is
// sent to again only when each is cleared.
//
// A callback can be lost. [Mailer.Sweep], called every few minutes, asks the provider
// through MailerConfig.Lookup what came of each email accepted or unknown with no outcome,
// on a schedule that ends after a few days, and records what it holds as its callbacks
// would have.
package email
