# herald

Webhooks, email and texts for Go applications, on Postgres.

Status: v0.x. The API may change in a minor release until v1.

## Packages

- `herald` is what the rest share: the database handle, the tenant, the `Queue` that runs
  attempts and what each run says comes next, and the common errors.
- `publisher` stores and delivers webhooks on Postgres, in herald's schema. Endpoints keep
  their URLs, subscriptions and state, and signing secrets sealed by the application and
  rotated with an overlap. Messages are published in the caller's transaction and attempted
  on the application's queue workers, retried on the spec's schedule; an endpoint that
  throttles, or asks with Retry-After, is sent nothing for a while, and one that answers
  410 or keeps failing is disabled. Deliveries can be resent, an endpoint's
  failures recovered and what it missed replayed, and test messages sent. Deliveries and
  their attempts are listed, with the start of each answer. Every call is
  scoped to a tenant. It imports no
  queue: a `herald.Queue` runs its attempts. A worker without the database posts attempts that
  `Prepare` signed and `Record` records, where the database and the secrets are.
- `heralddrover` runs herald's attempts on [drover](https://github.com/shutthegoatup/drover),
  and `heraldriver` on [River](https://riverqueue.com). Both pass the same conformance suite,
  `internal/heraldtest`.
- `webhooks` signs and sends webhooks as [Standard Webhooks](https://www.standardwebhooks.com/)
  describes: signed with the official library's symmetric (v1) scheme, posted only to public
  addresses, with the spec's status handling and retry schedule.

- `email`'s `Sender` sends one email at a time to an SMTP relay, such as smtp2go or Postmark, with
  [go-mail](https://github.com/wneessen/go-mail), and says what the relay's answer means:
  accepted, deferred, refused, the recipient rejected, or unknown when the connection was
  lost after the message was sent, so a caller doesn't send a duplicate. It reads RFC 3463
  status codes and what they say about the address.
- `email.Mailer` stores emails and sends them on the application's queue workers, at most
  once each: a send is marked before the relay is asked, so one whose answer was lost is
  unknown, not sent again. Addresses the relay refuses for good are suppressed; a relay
  that can't be reached or logged in to holds every email, uncounted, and the application
  hears once. A worker shutting down lets a send under way finish and records it.
- The relay's events settle each email, on a queue of their own: delivered, bounced or
  complained of, the worst outcome standing. A hard bounce or a complaint suppresses the
  address, as do soft bounces of three emails in a week with none delivered since; a block
  for the sender's reputation suppresses nothing. An address is suppressed once for each
  reason, so clearing one leaves the rest: a complaint is cleared only on purpose, and
  clearing it leaves a bounce in place.
  `smtp2go` reads smtp2go's webhooks into those events. It follows smtp2go's
  documentation, which gives no example webhook, and is not yet proven against smtp2go's
  own; each event is kept as it came. With `smtp2go.API` herald's `Unsuppress` clears
  smtp2go's bounce, unsubscribe and manual suppressions with its own. `postmark` reads Postmark's, matched to each
  email by metadata its `Sender` sets, as Postmark replaces the Message-ID; an address
  Postmark stops sending to is suppressed in herald too, until Postmark reactivates it,
  and with `postmark.API` herald's `Unsuppress` clears Postmark's with its own. It is
  built from Postmark's documented examples, not yet its live webhooks.
- `email.Mailer.Sweep`, with a provider's lookup, `postmark.API` or `smtp2go.API`, asks the provider what
  came of an email whose callbacks were lost, an hour after it was accepted or left
  unknown and less often for four days: an unknown one the provider has is accepted, never
  sent again, and each settles by the events the provider holds.

- `sms` has what SMS providers have in common: the message, what an answer to a send means,
  and what a provider's events say came of it. `twilio` sends through Twilio's
  Messages API, telling a request that reached nothing, sent again safely, from one that
  may have been taken, which is unknown: Twilio takes no idempotency key. It checks
  callbacks against their configured public URL and reads message statuses and STOP and
  START texts; `StatusHandler` and `InboundHandler` store them as a `Texter`'s events. It is
  built from Twilio's documentation, not yet its live callbacks.
- `sms.Texter` stores texts and sends them on the application's queue workers, at most
  once each, as `email.Mailer` does emails, through the same engine: a lost answer is unknown and
  never sent again, a number rejected for an opt-out or for being unable to take texts is
  suppressed, and a provider fault of the account's holds every text, uncounted. Its events
  move a text on and never back, settle an unknown one under the provider's id, and suppress
  a number that opted out, can't take texts, or was suspect three times in a week; an
  opt-out is cleared only by the recipient's opt-in, as no provider API lifts one. It runs on
  drover and River, as `heralddrover.NewText` and `heraldriver.NewText`, each with its
  events' queue; both pass the same conformance suite. `Texter.Sweep` asks an `sms.Lookup`
  about texts whose callbacks never came, accepting an unknown one the provider has, and
  stops on `herald.ErrProviderBusy`; `Texter.Prune` deletes old texts and events. `twilio.API`
  is that lookup for Twilio: by the message's SID, or for an unknown text by the one
  message to its number with its body made within minutes of it.

herald handles no signals: end the workers' context on one, as the examples do with
`signal.NotifyContext`.

In-app notifications are planned, and not here yet.

## Install

```sh
go get github.com/shutthegoatup/herald
```

Go 1.27 or later.

## Development

```sh
gofmt -l .
go vet ./...
golangci-lint run
go mod tidy -diff
HERALD_TEST_DATABASE_URL=postgres://… go test -race -shuffle=on ./...
go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1 generate -f internal/dbsqlc/sqlc.yaml
```

Tests that need Postgres skip without `HERALD_TEST_DATABASE_URL`. Each makes, migrates and
drops a schema of its own, so any database you can create schemas in will do. Queries are
written in `internal/dbsqlc/*.sql`; regenerate after changing them or a migration
in `internal/store/migrations`.

See [CONTRIBUTING.md](CONTRIBUTING.md) before sending a change.
