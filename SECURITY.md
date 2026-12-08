# Security Policy

Thanks for helping keep JobLatch and the people who use it safe.

## Reporting a vulnerability

Please report suspected vulnerabilities through **GitHub's private vulnerability
reporting**: the [*Report a vulnerability*][advisory-new] button on the repository's
Security tab. This sends the report privately to the maintainers without creating a
public issue or pull request.

Please **do not**:

- open a public issue, pull request or discussion for a suspected vulnerability;
- include exploit payloads, real credentials, or sensitive data (customer records,
  tokens, private keys) in the report.

A minimal useful report includes the affected version(s), a short description of the
issue, the impact, and the smallest reproduction you can share.

## Supported versions

Before 1.0.0, only the latest `0.x` release on Maven Central receives security fixes.
See [docs/release.md](docs/release.md#semantic-versioning) for the versioning policy.

## How the project is designed around security

JobLatch is a library, not a service, so most of the security surface lives in how it is
deployed. [docs/security.md](docs/security.md) covers that in detail:

- least-privilege database roles (`joblatch_owner`, `joblatch_runtime`,
  `joblatch_maintenance`) with the SQL scripts in [`docs/sql/`](docs/sql/);
- fencing-token guarantees against stale workers (see also
  [docs/architecture.md](docs/architecture.md) and
  [docs/failure-recovery.md](docs/failure-recovery.md));
- guidance on keeping job payloads out of logs and error messages.

If your report relates to any of those areas, pointing at the relevant section helps
triage.

[advisory-new]: https://github.com/Math3wsl3vi/JobLatch/security/advisories/new
