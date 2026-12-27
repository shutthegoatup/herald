// Package twilio sends texts through Twilio's Messages API, and reads its callbacks: a
// message's status, and a recipient's STOP or START.
//
// A send is one request, made with net/http rather than twilio-go, whose requests can't be
// cancelled and whose errors can't say whether the request was written. That is what tells
// a send that reached nothing, sent again safely, from one that may have been taken:
// Twilio's Messages API takes no idempotency key, so the second is [sms.Unknown], never
// sent again by herald.
//
// Callbacks are checked with twilio-go's validator, against the public URL they were sent
// to as configured, never as the request says: a proxy in front changes the host, scheme
// and port.
//
// StatusHandler and InboundHandler store the callbacks as a Texter's events: mount the
// first at Config.StatusCallback and the second at the sending number's messaging webhook.
//
// Twilio's status callbacks carry no time, and Twilio sends each once, or again only on a
// connection failure: a callback that is lost is lost, and only asking Twilio for the
// message says what it would have. API does that, as a Texter's Lookup, for Texter.Sweep.
package twilio
