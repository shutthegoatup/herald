# Security

## Reporting a vulnerability

Please report a vulnerability privately, through
[GitHub's security advisories](https://github.com/shutthegoatup/herald/security/advisories/new),
not in a public issue. Say what you found, how to reproduce it and which version you used.

You should have an answer within a week. A fix is released as a new version, with an
advisory that credits you unless you ask otherwise.

## Supported versions

Until v1, only the latest release gets fixes.

## What herald trusts

- Webhook endpoint URLs are untrusted. `webhooks` connects only to public addresses, checked
  as each connection is made, and follows no redirect, unless the caller allows private
  addresses.
- Signing secrets are the caller's to store and protect; herald never logs them.
