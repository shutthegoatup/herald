// Package herald stores and delivers webhooks on Postgres: endpoints with their secrets
// and subscriptions, and the messages published to them.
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
// Config.DisableAfter, is disabled, as Svix does, and the application hears
// through Hooks.OnDisabled. Enabling it again sends nothing by itself: [Client.Resend],
// [Client.RecoverFailed] and [Client.ReplayMissing] send what it should have had, and
// [Client.SendTest] sends it a test message.
//
// A worker with no database or secrets can make attempts too. [Client.Prepare] signs an
// attempt and [Client.Record] records its result, in a process that has them; the worker
// reaches the two through a [Remote], such as an internal API, and posts in between with
// [Via]. Everything that crosses has a JSON form.
//
// The protocol itself is [github.com/shutthegoatup/herald/webhooks], which signs and sends
// Standard Webhooks and keeps no state.
package herald
