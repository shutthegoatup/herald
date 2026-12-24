# Contributing

Issues and pull requests are welcome. For anything larger than a fix, open an issue first so
the design can be agreed before the code is written. Report vulnerabilities privately: see
[SECURITY.md](SECURITY.md).

## Before you send a change

CI runs the commands in the README's [Development](README.md#development) section, and a
change must pass them.

- Add a test that fails without your change.
- Where a standard says how something works, follow it and test against it: the Standard
  Webhooks spec and its library for `webhooks`.
- Add a line to [CHANGELOG.md](CHANGELOG.md) under Unreleased for anything a user would
  notice. Until v1 a breaking change is allowed in a minor version, but say so there.

## Releasing

Move the changelog's Unreleased entries under the new version, merge, then tag:

```sh
git tag v0.x.y && git push origin v0.x.y
```

The tag publishes a GitHub release and asks the Go module proxy to index the version.
