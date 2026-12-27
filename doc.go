// Package herald is what the channels of the module share with each other and with the queues
// that run them: the database handle, the tenant, a [Queue]'s [Run]s, what a [Deliverer]
// says comes [Next], and the errors every channel returns. It sends and stores nothing
// itself.
//
// Each channel is a package:
//
//   - [github.com/shutthegoatup/herald/publisher] stores endpoints and the messages published
//     to them, and delivers those as webhooks;
//   - [github.com/shutthegoatup/herald/email] stores emails and sends them through a relay;
//   - [github.com/shutthegoatup/herald/sms] stores texts and sends them through a provider.
//
// A channel keeps its tables in herald's schema, which the Migrate of any of them creates for
// all, and queues its runs in the caller's transaction on a Queue of its own.
// [github.com/shutthegoatup/herald/heralddrover] and
// [github.com/shutthegoatup/herald/heraldriver] are Queues on drover and River.
//
// The providers' packages read their callbacks into a channel's events:
// [github.com/shutthegoatup/herald/postmark] and [github.com/shutthegoatup/herald/smtp2go]
// for email, and [github.com/shutthegoatup/herald/twilio], which sends too, for texts. The
// webhook protocol, with no database, is [github.com/shutthegoatup/herald/webhooks].
//
// Every by-id call names the tenant too, and finds nothing of another tenant's, so an id
// taken from a request can't reach across tenants. Authorization stays with the application.
//
// herald handles no signals itself: the application ends its workers' context on one, as
// with [os/signal.NotifyContext], and every call honours its context. Records of what was
// already sent outlive it.
package herald
