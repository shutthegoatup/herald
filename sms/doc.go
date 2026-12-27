// Package sms is what herald's SMS providers have in common: the message, what a provider's
// answer to a send means, and what its later events say came of it.
//
// As with email, an unknown outcome is the one to be careful with. A send whose request may
// have reached the provider, and whose answer never came, may have been taken: a person
// can't drop a duplicate as a webhook consumer does, so sending it again risks a second
// text. [Outcome] keeps it apart from a send that certainly reached nothing.
//
// The package keeps no state, and sends nothing: a provider's package, such as
// [github.com/shutthegoatup/herald/twilio], does.
package sms
