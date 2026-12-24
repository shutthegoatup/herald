# herald

Webhooks, email and in-app notifications for Go applications, on Postgres.

Status: in development, before v0.1.0. Nothing here is stable yet.

## Packages

- `webhooks` signs and sends webhooks as [Standard Webhooks](https://www.standardwebhooks.com/)
  describes: signed with the official library's symmetric (v1) scheme, posted only to public addresses, with the
  spec's status handling and retry schedule.

Delivery state on Postgres, email and in-app notifications follow.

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
go test -race -shuffle=on ./...
```

See [CONTRIBUTING.md](CONTRIBUTING.md) before sending a change.
