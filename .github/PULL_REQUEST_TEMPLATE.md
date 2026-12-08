<!--
Thanks for contributing to JobLatch. Please read CONTRIBUTING.md before opening this PR.
Keep the description focused on WHAT changed and WHY.
-->

## Summary

<!-- One or two sentences. What does this change do, and why? -->

Closes #

## Type of change

<!-- Delete the lines that do not apply. -->

- Bug fix (no public contract change)
- Feature (new behaviour or new public API)
- Documentation only
- Build / CI / tooling
- Breaking change (see Versioning below)

## Public contract impact

<!-- JobLatch's public contract is: Java API in dev.joblatch.core, the stable columns of
     joblatch_jobs and the role model, and the guarantees listed in the README.
     See docs/release.md#semantic-versioning. -->

- [ ] Java API unchanged — or [docs/api.md](../docs/api.md) updated
- [ ] Configuration unchanged — or [docs/configuration.md](../docs/configuration.md) updated
- [ ] Schema unchanged — or a **new** migration added (no edits to released migrations) and
      [docs/schema.md](../docs/schema.md) updated
- [ ] Guarantees / failure behaviour unchanged — or
      [docs/failure-recovery.md](../docs/failure-recovery.md) and the README Guarantees section
      updated
- [ ] No new tables — or the changelog notes that operators must re-run
      `docs/sql/02-grant-privileges.sql`

## Testing

- [ ] `./mvnw verify` passes locally (unit, integration, crash tests)
- [ ] New behaviour has a test that would fail without this change
- [ ] Tests use Testcontainers against real PostgreSQL (no DB mocking)
- [ ] Any handlers / code paths that run under at-least-once delivery are idempotent-safe

## Versioning and changelog

<!-- Before 1.0, MINOR may contain breaking changes, each called out. See docs/release.md. -->

- [ ] `CHANGELOG.md` updated under `## [Unreleased]`
- [ ] If this is a **Breaking** change, it is marked as such in the changelog

## Notes for reviewers

<!-- Anything non-obvious: tradeoffs considered, alternatives rejected, follow-ups deferred,
     operator-visible changes. Leave empty if there's nothing to flag. -->
