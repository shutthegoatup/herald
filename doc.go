// Package herald stores and delivers webhooks on Postgres: endpoints with their secrets
// and subscriptions now, and the messages sent to them as they follow.
//
// A [Client] keeps its tables in one schema, which [Client.Migrate] creates. Every by-id
// call names the tenant too, and finds nothing of another tenant's, so an id taken from a
// request can't reach across tenants. Authorization stays with the application.
//
// The protocol itself is [github.com/shutthegoatup/herald/webhooks], which signs and sends
// Standard Webhooks and keeps no state.
package herald
