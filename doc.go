// Package herald stores and delivers webhooks and email on Postgres: endpoints with their
// secrets and subscriptions, and the messages published to them; and emails, one recipient
// each, sent through an SMTP relay.
//
// A [Client] keeps its tables in one schema, which [Client.Migrate] creates. Every by-id
// call names the tenant too, and finds nothing of another tenant's, so an id taken from a
// request can't reach across tenants. Authorization stays with the application.
//
// [Client.Publish] stores a message and queues a delivery of it to each subscribed
// endpoint, in the caller's transaction when bound with [Client.With]. Attempts run on
// the application's queue workers, through a [Queue]:
// [github.com/shutthegoatup/herald/heralddrover] or
// [github.com/shutthegoatup/herald/heraldriver]. Each is signed as it is made,
// posted outside any transaction, and recorded with its outcome. A failed attempt is made
// again on the schedule of Config.Retry. An endpoint that throttles, with 429, 502 or 504,
// or answers with a Retry-After, is held: its other deliveries wait too, uncounted, as
// Endpoint.HeldUntil says. One that answers 410 Gone, or fails every attempt for
// Config.DisableAfter, is disabled, as Svix does, and the application hears through
// Hooks.OnEndpointDisabled. Enabling it again sends nothing by itself: [Client.Resend],
// [Client.RecoverFailed] and [Client.ReplayMissing] send what it should have had, and
// [Client.SendTest] sends it a test message.
//
// A worker with no database or secrets can make attempts too. [Client.Prepare] signs an
// attempt and [Client.Record] records its result, in a process that has them; the worker
// reaches the two through a [Remote], such as an internal API, and posts in between with
// [Via]. Everything that crosses has a JSON form.
//
// A [Mailer] stores emails in the same schema and sends them on a queue of its own. Each
// send is marked, and the mark committed, before the relay is asked, so an email is sent at
// most once whatever crashes: one whose answer was lost is unknown, and never sent again
// by herald. An address the relay refuses for good is suppressed, for every tenant. A
// relay that can't be reached, secured or logged in to is held, and every email waits for
// it, uncounted; the application hears once through MailerHooks.OnProviderHeld. A worker
// told to stop lets a send under way finish, for MailerConfig.ShutdownGrace, and records
// it; a send not yet begun waits for the next worker.
//
// What the relay says after accepting an email comes as an [EmailEvent], read from its
// callback by a provider's package, [github.com/shutthegoatup/herald/smtp2go] or
// [github.com/shutthegoatup/herald/postmark].
// [Mailer.RecordEvent] stores each once, and the workers of MailerConfig.EventQueue apply
// it, through [Mailer.EventApplier]: the email moves only towards its worst outcome, the
// address is suppressed as the event says, and MailerHooks.OnEventApplied is told. An
// address is suppressed once for each reason, and is sent to again only when each is
// cleared.
//
// A callback can be lost. [Mailer.Sweep], called every few minutes, asks the provider
// through MailerConfig.Lookup what came of each email accepted or unknown with no outcome,
// on a schedule that ends after a few days, and records what it holds as its callbacks
// would have.
//
// herald handles no signals itself: the application ends its workers' context on one, as
// with [os/signal.NotifyContext], and every call honours its context. Records of what was
// already sent outlive it.
//
// The protocol itself is [github.com/shutthegoatup/herald/webhooks], which signs and sends
// Standard Webhooks and keeps no state, and
// [github.com/shutthegoatup/herald/email] sends one email to a relay.
package herald
