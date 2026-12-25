# Changelog

## Unreleased

- `herald`: endpoints on Postgres. `New` and `Migrate` (or `Migrations`, for hosts with their
  own tooling) keep herald's tables in one schema. Endpoints are created, listed, updated,
  disabled, enabled and deleted per tenant, with an explicit state (`enabled`, `disabled`,
  `gone`, `failed`). Signing secrets are sealed by the application's `Sealer`, told which
  endpoint each is for so it can bind the sealed text to it, and
  `RotateSecret` keeps the old one signing for an overlap, at most three at once. `With`
  runs any of it in the caller's transaction.
- `herald`: delivery through drover. `Publish` stores a message in the spec's envelope and
  queues a delivery to each enabled subscriber in the caller's transaction, building the
  payload only when someone subscribes. `Register` has the application's drover worker
  make the attempts: signed when made, posted outside any transaction, and recorded once
  each, even if a lease is lost or the worker shuts down as the endpoint answers. Failed
  attempts follow `Config.Retry`; 410 Gone disables the endpoint, and so does failing every
  attempt for `Config.DisableAfter` (5 days; the clock restarts after a quiet spell longer
  than any retry wait), with `Hooks.OnDisabled` told. An outcome counts against an endpoint
  only if the endpoint hasn't changed since the attempt read it. Enabling an endpoint, or
  giving it a new URL, clears its failures. A delivery whose job drover gives up on fails as `abandoned`,
  through a dead-letter queue.
- `webhooks`: `Sender.ParseURL` reports whether the sender would post to a URL.
- `webhooks`: sign, send and retry Standard Webhooks. `Sign` signs with the official library,
  once per secret for rotation; `Sender` posts only to public addresses, follows no redirect,
  and reads the answer by the spec's status table, `Retry-After` included, telling the
  caller's own cancellation apart from an endpoint's failure; `Retry` follows the spec's
  three-day schedule with jitter.
