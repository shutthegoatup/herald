# Changelog

From v0.2.0, every merge to main is released and the changes are in each
[release's notes](https://github.com/shutthegoatup/herald/releases), which open with any
breaking changes and say when the schema changed.

## v0.2.0 (2026-12-26)

Breaking: `MaxFaults` is removed. Run `Client.Migrate`: migrations 006 and 007 add columns.

- `herald`: an endpoint that throttles, answering 429, 502 or 504, or that answers with a
  `Retry-After`, is held: its other deliveries wait, uncounted, until then, and come back
  over as long again so a backlog doesn't return at once. A hold lasts as long as
  `Retry-After` asks, to an hour; without one, 30 seconds, doubling with each hold until
  the endpoint accepts a delivery, to an hour. `Endpoint.HeldUntil` says until when.
  Before, only the delivery that was answered waited. A 429 no longer counts towards
  disabling the endpoint, so one that answers 429 for ever is never disabled: its
  deliveries still exhaust their schedule, and its backlog is looked at about once an
  hour. Test messages neither hold nor wait, a disabled endpoint's deliveries fail
  without waiting out its hold, and a new URL or enabling it again ends a hold. A
  delivery whose attempt was never recorded is still abandoned past `FaultLimit`, held or
  not. Migration 007 adds the columns.
- `herald`: herald's own faults, such as its Sealer, `StillWanted` or database failing,
  are waited out for `Config.FaultLimit` (24 hours), counted from the first until an
  attempt is recorded, so an outage shorter than that delivers late rather than never.
  Past it the delivery is abandoned. Before, about an hour of faults abandoned every
  delivery due in it, counted over the delivery's whole life. `MaxFaults` is gone: queues
  wait `FaultWait` between faulted runs for as long as they last, and count only runs that
  never reported back. River counts a timeout as a fault, so its jobs give up only on
  workers that keep dying.
- `herald`: an attempt sent and never recorded, as when recording it keeps failing, is a
  fault too. It is sent again further apart each time, from `FaultWait` doubling to an
  hour, rather than every `FaultWait` for ever, and abandoned past `FaultLimit`. A fault
  that is the run's own deadline, such as a hung Sealer, still counts, and what herald
  writes for it outlives the run; a run stopped, cancelled without a deadline, is no fault.
  A `Remote` should pass on the worker's deadline rather than cancel. Migration 006 adds the three columns this keeps.
- `herald`: an endpoint's failure clock restarts only after it goes without failing for as
  long again as `FaultLimit`, so herald holding its deliveries up doesn't restart it.
- `herald`: three hooks, each told in the transaction that makes the change, so an
  application can tell an endpoint's owner before herald disables it:
  - `Hooks.OnFailed` of each delivery that fails for good, a test message's among them,
    with its `DeliveryFailure` and the error behind it. `FailureAbandoned` is one whose
    faults outlasted `FaultLimit`, or whose queue gave up on a worker that kept dying.
  - `Hooks.OnFailing` of an endpoint that begins failing: once a spell, at its first
    failure or its first since its failure clock restarted.
  - `Hooks.OnRecovered` of a failing endpoint that accepts a delivery.

  An error from any of them rolls the change back, to be made again later. One from
  `OnFailed` that always fails keeps its delivery queued; one from `OnFailing` or
  `OnRecovered`, as from `OnDisabled`, keeps the attempt from being recorded, so it is
  sent again and abandoned after `FaultLimit`. A spell also ends untold when the
  application changes the endpoint's URL or enables it. `Abandon` abandons each run in its own
  transaction, so one whose hook fails holds up none of the others.
- `heralddrover`: `Declare` pins the queue settings herald relies on: no time limit, a
  minute's lease, `FaultWait` between lost runs, and no limit on what runs. Taken from an
  application's drover queue defaults, a time limit cut slow endpoints short as herald's
  fault, never counted against them; a long lease or retry delay left a dead worker's
  deliveries for as long. The abandon queue still takes a default `DeadLetter`.
- `herald`: requests are signed at the database's time, as their envelopes are, moved on by
  the time `Prepare` spent, so a host whose clock is off doesn't get refused by receivers
  and counted against them.
- `herald`: `ReplayMissing` says it sees only committed messages, so a publish in flight as an
  endpoint is enabled needs a second run to be found.
- `webhooks`: a name is refused as a private address only if every address it resolves to
  is. One with a public address that failed to answer is that failure, and is retried,
  where it failed the delivery for good.
- `heraldriver`: `Config.RescueAfter` is what to set River's `RescueStuckJobsAfter` to. River
  rescues a run whose worker died after an hour by default, leaving its delivery that long.
- The conformance suite proves both queues against a worker that dies mid-attempt, rescued
  by the queue itself, and the database going away after an endpoint answers: the message
  is posted again with the same `webhook-id`, and neither counts against the endpoint.

## v0.1.0 (2026-12-25)

- `herald`: endpoints on Postgres. `New` and `Migrate` (or `Migrations`, for hosts with their
  own tooling) keep herald's tables in one schema. Endpoints are created, listed, updated,
  disabled, enabled and deleted per tenant, with an explicit state (`enabled`, `disabled`,
  `gone`, `failed`). Signing secrets are sealed by the application's `Sealer`, told which
  endpoint each is for so it can bind the sealed text to it, and
  `RotateSecret` keeps the old one signing for an overlap, at most three at once. `With`
  runs any of it in the caller's transaction.
- `herald`: delivery through a `Queue`. `Publish` stores a message in the spec's envelope
  and queues a delivery to each enabled subscriber in the caller's transaction, building
  the payload only when someone subscribes. The queue's workers make the attempts through
  `Attempt`, told what to do next (`Done`, `Retry` or `Wait`), and hand a delivery they give
  up on to `Abandon`. Attempts are signed when made, posted outside any transaction, and recorded once
  each, even if a lease is lost or the worker shuts down as the endpoint answers. Failed
  attempts follow `Config.Retry`; 410 Gone disables the endpoint, and so does failing every
  attempt for `Config.DisableAfter` (5 days; the clock restarts after a quiet spell longer
  than any retry wait), with `Hooks.OnDisabled` told. An outcome counts against an endpoint
  only if the endpoint hasn't changed since the attempt read it. Enabling an endpoint, or
  giving it a new URL, clears its failures. A delivery whose run the queue gives up on
  fails as `abandoned`.
- `heralddrover`: herald's attempts on drover. `Declare` sizes drover's retries to catch
  only lost runs, herald keeping the schedule; `Register` has a drover worker run them.
  What drover gives up on goes through a dead-letter queue to `Abandon`.
- `heraldriver`: herald's attempts on River. Retries are snoozes, so River counts only
  herald's own faults and lost runs. A run that fails its last attempt abandons its
  delivery, and `SweepJob` abandons what River's rescuer discarded or someone cancelled. Jobs go to River's `herald` queue; every River client on the database must register
  herald's workers and `SweepJob`, as River's leader runs the rescuer and periodic jobs.
- `herald`: recovery, as Svix offers it. `Resend` sends a message to an endpoint again once
  its delivery there has ended, with the retry schedule afresh; `RecoverFailed` does so for
  an endpoint's failed deliveries of messages since a time, and `ReplayMissing` sends it
  the messages it subscribes to and was never sent, both in batches paged by message. `SendTest` sends a test message to
  one endpoint, whatever its state or subscriptions, once and uncounted. Each run of a
  delivery has its own `RunID`, which queues carry, so a run left over from before a
  resend acts on nothing.
- `herald`: attempts in two processes. `Prepare` signs a run's attempt, or settles a run
  with nothing to post; `Record` records the result its `Ticket` names. `Via` makes attempts
  with the two either side of a POST, for a worker that reaches them through a `Remote`, and
  `Attempt` is the same in one process. A ticket is authenticated with a key in herald's
  schema, so `Record` refuses one `Prepare` didn't make. A prepared `Request` expires after
  `RequestLifetime`, carried as the time it has left so the two hosts' clocks never meet,
  and is never posted late. `Via` records outliving the run's context, and tries again. `Prepared`, `Request`, `Ticket`, `Next` and
  `webhooks.Result` have JSON forms. The drivers' `Register` takes a `Deliverer`: a `Client`
  or what `Via` returns.
- `herald`: `Hooks.StillWanted` is asked before each attempt whether the message is still
  wanted; one that isn't fails its delivery as `unwanted`, unposted and uncounted.
- `herald`: `ListDeliveries` lists an endpoint's deliveries newest first, of one status or
  any, each with its latest attempt; `GetDelivery` returns one; `ListAttempts` lists a
  delivery's attempts newest first. Each attempt keeps the start of the endpoint's answer,
  1 KiB with the default Sender.
- `webhooks`: `Options.KeepBody` keeps the start of an answer's body in `Result.Body`,
  which crosses in its JSON form too.
- `webhooks`: `Sender.ParseURL` reports whether the sender would post to a URL.
- `webhooks`: sign, send and retry Standard Webhooks. `Sign` signs with the official library,
  once per secret for rotation; `Sender` posts only to public addresses, follows no redirect,
  and reads the answer by the spec's status table, `Retry-After` included, telling the
  caller's own cancellation apart from an endpoint's failure; `Retry` follows the spec's
  three-day schedule with jitter.
- `herald`: `Prune` deletes, in batches, messages older than `Config.Retention` (90 days;
  negative keeps them) with their deliveries and attempts, keeping any with a delivery still
  queued. A message being resent or replayed as it runs is kept for a later call.
