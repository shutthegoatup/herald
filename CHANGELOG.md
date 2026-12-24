# Changelog

## Unreleased

- `webhooks`: sign, send and retry Standard Webhooks. `Sign` signs with the official library,
  once per secret for rotation; `Sender` posts only to public addresses, follows no redirect,
  and reads the answer by the spec's status table, `Retry-After` included, telling the
  caller's own cancellation apart from an endpoint's failure; `Retry` follows the spec's
  three-day schedule with jitter.
