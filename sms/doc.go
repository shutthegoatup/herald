// Package sms sends texts, one recipient each, through a provider's [Sender], such as
// [github.com/shutthegoatup/herald/twilio]'s, and has what providers have in common: the
// message, what a provider's answer to a send means, and what its later events say came of it.
//
// As with email, an unknown outcome is the one to be careful with. A send whose request may
// have reached the provider, and whose answer never came, may have been taken: a person
// can't drop a duplicate as a webhook consumer does, so sending it again risks a second
// text. [Outcome] keeps it apart from a send that certainly reached nothing.
//
// A [Texter] stores texts on Postgres, in herald's schema, and sends them on the
// application's queue workers, at most once each: one whose answer was lost is unknown, and
// never sent again. A number that opted out or can't take texts is suppressed, and a provider
// that can't take any text is held, and every text waits for it, uncounted. The provider's
// callbacks come to [Texter.RecordEvent] as [Event]s, which the workers of
// TexterConfig.EventQueue apply through [Texter.EventApplier], and [Texter.Sweep] asks the
// provider about texts whose callbacks never came.
package sms
