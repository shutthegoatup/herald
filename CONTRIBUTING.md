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
- Title the pull request as a [Conventional Commits](https://www.conventionalcommits.org/)
  header, such as `fix(webhooks): …`. The title is the release note, so write it for a user.
  Mark a breaking change with `!`, as in `feat!: …`, and start a paragraph of the
  description with `BREAKING CHANGE:` saying what users must change; the release quotes it.
  CI fails a change to the exported API that is not marked. Until v1 a breaking change is
  allowed in a minor version.

## Releasing

Every merge to main is released once CI passes on it. The version comes from the titles of
the pull requests merged since the last release, which must be Conventional Commits headers:
`feat` makes a minor version, `!` a minor one before v1, and anything else a patch; from v1
a breaking change needs a new module path. gorelease's suggestion wins when it is higher, so
a title can't understate an API change. A breaking change says what users must change in a
paragraph of its description that starts `BREAKING CHANGE:`. The release's notes list those
pull requests and say when the schema changed. To publish a prerelease, push its tag by
hand, such as `v0.3.0-rc.1`.
