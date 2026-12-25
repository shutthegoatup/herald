# Changelog

## Unreleased

- `herald`: endpoints on Postgres. `New` and `Migrate` (or `Migrations`, for hosts with their
  own tooling) keep herald's tables in one schema. Endpoints are created, listed, updated,
  disabled, enabled and deleted per tenant, with an explicit state (`enabled`, `disabled`,
  `gone`, `failed`). Signing secrets are sealed by the application's `Sealer`, told which
  endpoint each is for so it can bind the sealed text to it, and
  `RotateSecret` keeps the old one signing for an overlap, at most three at once. `With`
  runs any of it in the caller's transaction.
- `webhooks`: `Sender.ParseURL` reports whether the sender would post to a URL.
- `webhooks`: sign, send and retry Standard Webhooks. `Sign` signs with the official library,
  once per secret for rotation; `Sender` posts only to public addresses, follows no redirect,
  and reads the answer by the spec's status table, `Retry-After` included, telling the
  caller's own cancellation apart from an endpoint's failure; `Retry` follows the spec's
  three-day schedule with jitter.
