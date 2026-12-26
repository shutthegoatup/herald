# herald

Webhooks for Go applications, on Postgres.

Status: v0.x. The API may change in a minor release until v1.

## Packages

- `herald` stores and delivers webhooks on Postgres, in a schema of its own. Endpoints keep
  their URLs, subscriptions and state, and signing secrets sealed by the application and
  rotated with an overlap. Messages are published in the caller's transaction and attempted
  on the application's queue workers, retried on the spec's schedule; an endpoint that
  throttles, or asks with Retry-After, is sent nothing for a while, and one that answers
  410 or keeps failing is disabled. Deliveries can be resent, an endpoint's
  failures recovered and what it missed replayed, and test messages sent. Deliveries and
  their attempts are listed, with the start of each answer. Every call is
  scoped to a tenant. It imports no
  queue: a `Queue` runs its attempts. A worker without the database posts attempts that
  `Prepare` signed and `Record` records, where the database and the secrets are.
- `heralddrover` runs herald's attempts on [drover](https://github.com/shutthegoatup/drover),
  and `heraldriver` on [River](https://riverqueue.com). Both pass the same conformance suite,
  `internal/heraldtest`.
- `webhooks` signs and sends webhooks as [Standard Webhooks](https://www.standardwebhooks.com/)
  describes: signed with the official library's symmetric (v1) scheme, posted only to public
  addresses, with the spec's status handling and retry schedule.

Email and in-app notifications are planned, and not here yet.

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
written in `internal/dbsqlc/*.sql`; regenerate after changing them or a migration.

See [CONTRIBUTING.md](CONTRIBUTING.md) before sending a change.
